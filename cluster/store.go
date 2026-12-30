//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/raft"
	raftbolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"
	googleproto "google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/dynusers"
	"github.com/weaviate/weaviate/cluster/log"
	"github.com/weaviate/weaviate/cluster/namespaces"
	api "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	rbacRaft "github.com/weaviate/weaviate/cluster/rbac"
	"github.com/weaviate/weaviate/cluster/replication"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/resolver"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	entreplication "github.com/weaviate/weaviate/entities/replication"
	entsync "github.com/weaviate/weaviate/entities/sync"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/monitoring"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const (

	// tcpMaxPool controls how many connections we will pool
	tcpMaxPool = 3

	// tcpTimeout is used to apply I/O deadlines. For InstallSnapshot, we multiply
	// the timeout by (SnapshotSize / TimeoutScale).
	tcpTimeout = 10 * time.Second

	raftDBName = "raft.db"

	// logCacheCapacity is the maximum number of logs to cache in-memory.
	// This is used to reduce disk I/O for the recently committed entries.
	logCacheCapacity = 512

	nRetainedSnapShots = 3

	// backupPrincipalMigrationInterval is how often the leader checks for the
	// backup principal migration marker.
	backupPrincipalMigrationInterval = 5 * time.Second
)

// ErrPreRaftSchema stops a node that would otherwise start with an empty schema and hide its collections.
var ErrPreRaftSchema = errors.New("schema.db holds the schema of a release before v1.25 and this node has no RAFT state: " +
	"upgrade to a release from v1.25 to v1.41 first, which migrates it, then to this release " +
	"(from v1.21 or older, upgrade to v1.24 before that). " +
	"If this node already ran v1.25 or later and its RAFT directory was removed on purpose, delete schema.db")

type Config struct {
	// WorkDir is the directory RAFT will use to store config & snapshot
	WorkDir string
	// NodeID is this node id
	NodeID string
	// Host is this node host name
	Host string
	// BindAddr is the address to bind to
	BindAddr string
	// RaftPort is used by internal RAFT communication
	RaftPort int
	// RPCPort is used by weaviate internal gRPC communication
	RPCPort int
	// RaftRPCMessageMaxSize is the maximum message sized allowed on the internal RPC communication
	// TODO: Remove Raft prefix to avoid confusion between RAFT and RPC.
	RaftRPCMessageMaxSize int

	// NodeNameToPortMap maps server names to port numbers
	NodeNameToPortMap map[string]int

	// Raft leader election related settings

	// HeartbeatTimeout specifies the time in follower state without contact
	// from a leader before we attempt an election.
	HeartbeatTimeout time.Duration
	// ElectionTimeout specifies the time in candidate state without contact
	// from a leader before we attempt an election.
	ElectionTimeout time.Duration
	// LeaderLeaseTimeout specifies the time in leader state without contact
	// from a follower before we attempt an election.
	LeaderLeaseTimeout time.Duration
	// TimeoutsMultiplier is the multiplier for the timeout values for
	// raft election, heartbeat, and leader lease
	TimeoutsMultiplier int

	// Raft snapshot related settings

	// SnapshotThreshold controls how many outstanding logs there must be before
	// we perform a snapshot. This is to prevent excessive snapshotting by
	// replaying a small set of logs instead. The value passed here is the initial
	// setting used. This can be tuned during operation using ReloadConfig.
	SnapshotThreshold uint64

	// SnapshotInterval controls how often we check if we should perform a
	// snapshot. We randomly stagger between this value and 2x this value to avoid
	// the entire cluster from performing a snapshot at once. The value passed
	// here is the initial setting used. This can be tuned during operation using
	// ReloadConfig.
	SnapshotInterval time.Duration

	// TrailingLogs controls how many logs we leave after a snapshot. This is used
	// so that we can quickly replay logs on a follower instead of being forced to
	// send an entire snapshot. The value passed here is the initial setting used.
	// This can be tuned during operation using ReloadConfig.
	TrailingLogs uint64

	// Cluster bootstrap related settings

	// BootstrapTimeout is the time a node will notify other node that it is ready to bootstrap a cluster if it can't
	// find a an existing cluster to join
	BootstrapTimeout time.Duration
	// BootstrapExpect is the number of nodes this cluster expect to receive a notify from to start bootstrapping a
	// cluster
	BootstrapExpect int

	// ConsistencyWaitTimeout is the duration we will wait for a schema version to land on that node
	// and the default bound on a follower's task-list query, including its leader lookup.
	ConsistencyWaitTimeout time.Duration
	// NodeSelector is the memberlist interface to RAFT
	NodeSelector cluster.NodeSelector
	Logger       *logrus.Logger
	Voter        bool

	// MetadataOnlyVoters configures the voters to store metadata exclusively, without storing any other data
	MetadataOnlyVoters bool

	// DB is the interface to the weaviate database. It is necessary so that schema changes are reflected to the DB
	DB schema.Indexer
	// Parser parses class field after deserialization
	Parser schema.Parser
	// RetirePreRaftSchema renames schema.db, which RAFT replaced. Without RAFT state it reports unmigrated instead
	// while the file holds classes of a pre-v1.25 release, which this release no longer migrates.
	RetirePreRaftSchema func(hasRaftState bool) (unmigrated bool, err error)
	// IsLocalHost only required when running Weaviate from the console in localhost
	IsLocalHost bool

	// TelemetryEnabled reports whether telemetry is enabled on this node.
	TelemetryEnabled bool

	// EnableOneNodeRecovery enables the actually one node recovery logic to avoid it running all the time when
	// unnecessary
	EnableOneNodeRecovery bool
	// ForceOneNodeRecovery will force the single node recovery routine to run. This is useful if the cluster has
	// committed wrong peer configuration entry that makes it unable to obtain a quorum to start.
	// WARNING: This should be run on *actual* one node cluster only.
	ForceOneNodeRecovery bool

	// RaftAuthSecret authenticates connections on both Raft ports. When it is
	// empty, raft auth is off.
	RaftAuthSecret string
	// RaftAuthEnforce makes this node enforce raft auth while it is true and
	// a secret is set. The guard reads it on every connection, so a change
	// from the runtime overrides file applies without a restart.
	RaftAuthEnforce *runtime.DynamicValue[bool]

	// SelfRecoveryEnabled defers a wiped joiner's DB load to the join barrier so missing shards re-hydrate instead of materialising empty.
	SelfRecoveryEnabled bool

	// WipedJoinerBarrierTimeout bounds the no-progress wait; 0 ⇒ wipedJoinerNoProgressTimeout.
	WipedJoinerBarrierTimeout time.Duration

	AuthNConfig config.Authentication
	RBAC        *rbac.Manager

	DynamicUserController *apikey.DBUser

	NamespacesController *usecasesNamespaces.Controller
	NamespacesEnabled    bool

	// Replication bounds the home-node lists Raft.AddNamespace and
	// Raft.UpdateNamespace propose.
	Replication entreplication.GlobalConfig

	// ReplicaCopier copies shard replicas between nodes
	ReplicaCopier replicationTypes.ReplicaCopier

	// ReplicationEngineMaxWorkers is the maximum number of workers for the replication engine
	ReplicationEngineMaxWorkers int

	DistributedTaskTargetVectorExtractors map[string]distributedtask.TargetVectorExtractor
	// DistributedTaskConflictDetectors and DistributedTaskSchemaMutationDetectors
	// reach the Manager when NewFSM runs, before RAFT replay, like the
	// extractors. See [distributedtask.ManagerParameters].
	DistributedTaskConflictDetectors       map[string]distributedtask.ConflictDetector
	DistributedTaskSchemaMutationDetectors map[string]distributedtask.SchemaMutationDetector

	// DrainSleep is the time the node will wait for the cluster to process any ongoing
	// operations before shutting down.
	DrainSleep time.Duration

	// MaxTenantsPerCollection caps tenants per collection (nil/negative =
	// unlimited), enforced pre-commit on the leader.
	MaxTenantsPerCollection *runtime.DynamicValue[int]

	// MaxCollections caps collections per namespace, or in total on a
	// non-namespaced cluster (nil/negative = unlimited), enforced pre-commit on
	// the leader.
	MaxCollections *runtime.DynamicValue[int]

	// UsageLimitsErrorMessage (USAGE_LIMITS_ERROR_MESSAGE) is rendered into the
	// tenant-cap and collection-cap rejections, matching the handler fast-path.
	UsageLimitsErrorMessage *runtime.DynamicValue[string]

	// Replica-movement cleanup knobs. The sweeper re-reads them every tick, so
	// a change takes effect without a restart.
	ReplicaMovementCleanupEnabled          *runtime.DynamicValue[bool]
	ReplicaMovementCleanupMaxAge           *runtime.DynamicValue[time.Duration]
	ReplicaMovementCleanupInterval         *runtime.DynamicValue[time.Duration]
	ReplicaMovementCleanupIncludeCancelled *runtime.DynamicValue[bool]

	// The rebalance planner plans only when both flags are on. It reads them
	// each time a pass decides whether to plan. A pass starts on a wake, or
	// resyncInterval (wl/rebalance) after the last pass, so a change takes
	// effect without a restart.
	ReplicaMovementEnabled  *runtime.DynamicValue[bool]
	ReplicaRebalanceEnabled *runtime.DynamicValue[bool]

	// NewRebalancePlanner builds the rebalance planner. It is nil on a node
	// that may not run the planner, and such a node completes no planning run.
	NewRebalancePlanner func(RebalancePlannerDeps) (RebalancePlanner, error)

	// DBLoadProgress reports local shard-loading progress (loaded,
	// total) while the DB is being restored on startup.
	DBLoadProgress func() *db.StartupProgressSnapshot
}

// Store is the implementation of RAFT on this local node. It will handle the local schema and RAFT operations (startup,
// bootstrap, snapshot, etc...). It ensures that a raft cluster is setup with remote node on start (either recovering
// from old state, or bootstrap itself based on the provided configuration).
type Store struct {
	cfg Config
	// log is a shorthand to the logger passed in the config to reduce the amount of indirection when logging in the
	// code
	log *logrus.Logger

	// open is set on opening the store
	open atomic.Bool
	// dbLoaded is set when the DB is loaded at startup
	dbLoaded atomic.Bool

	// Wiped-joiner state (SelfRecoveryEnabled only): no local raft state at Open; while held, Apply forces schemaOnly and dbLoaded defers.
	wipedJoinerCandidate atomic.Bool
	// no RAFT log or snapshot at Open; picks the benign empty-fallback bucket
	startedWithoutRaftState atomic.Bool
	// latches once a reload pass is claimed; guards against a double reload.
	wipedJoinerReloadClaim atomic.Bool
	// latched only once the reload COMPLETED, so applies can't mutate the DB mid-reload.
	wipedJoinerReloaded atomic.Bool
	// serializes the watcher's off-FSM-thread reload against FSM mutations.
	wipedJoinerApplyMu sync.RWMutex
	// joined an EXISTING cluster; distinguishes a wiped joiner from a fresh formation.
	wipedJoinerJoined atomic.Bool
	// leader's committed index at join (0 until SetJoinBarrier); the catch-up target.
	joinBarrier atomic.Uint64
	// closed by watchWipedJoiner on exit; Close waits on it so shutdown can't race a reload.
	wipedJoinerDone chan struct{}

	// backupPrincipalMigrationMu is held for a whole migrateBackupPrincipalGrants
	// call, so the loop and a role write cannot both propose.
	backupPrincipalMigrationMu sync.Mutex
	// Close closes backupPrincipalMigrationStop to end the loop Open starts.
	// The loop closes backupPrincipalMigrationDone on exit.
	backupPrincipalMigrationStop chan struct{}
	backupPrincipalMigrationDone chan struct{}

	// raft implementation from external library
	// raft is atomically published: Open assigns it while concurrently-served RPCs (JoinPeer/Leader) read it.
	raft          atomic.Pointer[raft.Raft]
	raftResolver  types.RaftResolver
	raftTransport *raft.NetworkTransport
	// raftShutDown is the current raft instance's signal; nil before the first Open.
	raftShutDown atomic.Pointer[raftShutdownSignal]

	// applyTimeout timeout limit the amount of time raft waits for a command to be applied
	applyTimeout time.Duration

	// fsmCaughtUpTerm is the leader term a barrier has confirmed; see
	// [Store.waitLeaderFSMCaughtUp]. Written under fsmCatchUpMu, which is what
	// keeps the check, the barrier and the stamp one unit; atomic so a future
	// lock-free reader can peek it.
	fsmCatchUpMu    sync.Mutex
	fsmCaughtUpTerm atomic.Uint64
	catchUpRunning  atomic.Bool

	// raft snapshot store
	snapshotStore *raft.FileSnapshotStore

	// raft log store
	logStore *raftbolt.BoltStore

	// raft log cache
	logCache *raft.LogCache

	// cluster bootstrap related attributes
	// candidatesMu guards candidates: concurrent NotifyPeer RPCs mutate it during bootstrap.
	candidatesMu sync.Mutex
	candidates   map[string]string
	// bootstrapped is set once the node has either bootstrapped or recovered from RAFT log entries
	bootstrapped atomic.Bool

	// schemaManager is responsible for applying changes committed by RAFT to the schema representation & querying the
	// schema
	schemaManager *schema.SchemaManager

	// authZManager is responsible for applying/querying changes committed by RAFT to the rbac representation
	authZManager *rbacRaft.Manager

	// authZManager is responsible for applying/querying changes committed by RAFT to the rbac representation
	dynUserManager *dynusers.Manager

	// namespaceManager is responsible for applying/querying changes committed by RAFT to the namespace control-plane state
	namespaceManager *namespaces.Manager

	// replicationManager is responsible for applying/querying the replication FSM used to handle replication operations
	replicationManager *replication.Manager

	// distributedTaskManager is responsible for applying/querying the distributed task FSM used to handle distributed tasks.
	distributedTasksManager *distributedtask.Manager

	// lastAppliedIndexToDB represents the index of the last applied command when the store is opened.
	lastAppliedIndexToDB atomic.Uint64
	// lastAppliedIndex index of latest update to the store
	lastAppliedIndex atomic.Uint64
	// fsmDoneIndex is the highest index whose FSM callback returned; raft answers an entry's future only after that.
	fsmDoneIndex atomic.Uint64

	// tenantAddLocks serializes AddTenants per class on the leader so the
	// pre-commit tenant-cap check cannot race the apply that increments the count.
	tenantAddLocks *evictingKeyRWLocker

	// collectionAddLocks serializes AddClass per namespace on the leader so the
	// pre-commit collection-cap check cannot race the apply that increments the
	// count.
	collectionAddLocks *entsync.KeyLocker

	// homeNodesLocks orders an UPDATE_NAMESPACE on the leader against the class
	// and tenant commands in its namespace that lockHomeNodes lists, so each
	// pre-commit check reads the other's applied outcome.
	homeNodesLocks *evictingKeyRWLocker

	// propertyAddLocks serializes AddProperty per class on the leader so the
	// case-variant check in [schema.SchemaManager.PreApplyFilter] sees every
	// earlier add already applied.
	propertyAddLocks *evictingKeyRWLocker

	taskMovementLocks *evictingKeyRWLocker

	metrics *storeMetrics

	// clusterID is the stable UUID committed once per cluster lifetime via raft.
	clusterID atomic.Pointer[string]

	// authGuard enforces raft auth on both Raft ports. It is never nil; with
	// no secret configured it is disabled.
	authGuard *raftauth.Guard
	// authProbe runs the raft auth handshake against the node whose Raft
	// address is raftAddr, accepting only the node nodeID.
	authProbe func(ctx context.Context, nodeID, raftAddr string) error
}

// storeMetrics exposes RAFT store related prometheus metrics
type storeMetrics struct {
	applyDuration *prometheus.HistogramVec
	applyFailures prometheus.Counter

	// waitForIndex times every wait for a schema version, by outcome.
	waitForIndex *prometheus.HistogramVec

	// waitForIndexGap is how many entries short a wait was when it gave up: a couple points at
	// something other than lag, thousands at a node still catching up.
	waitForIndexGap prometheus.Histogram

	// raftLastAppliedIndex represents current applied index of a raft cluster in local node.
	// This includes every commands including config changes
	raftLastAppliedIndex prometheus.Gauge

	// fsmLastAppliedIndex represents current applied index of cluster store FSM in local node.
	// This includes commands without config changes
	fsmLastAppliedIndex prometheus.Gauge

	// fsmStartupAppliedIndex represents previous applied index of the cluster store FSM in local node
	// that any restart would try to catch up
	fsmStartupAppliedIndex prometheus.Gauge

	// leaderFSMBarriers counts catch-up barriers. Once per leadership change
	// when healthy, so a climbing rate reads as leadership churn.
	leaderFSMBarriers prometheus.Counter
}

// newStoreMetrics cretes and registers the store related metrics on
// given prometheus registry.
func newStoreMetrics(nodeID string, reg prometheus.Registerer) *storeMetrics {
	r := promauto.With(reg)
	return &storeMetrics{
		applyDuration: r.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "weaviate_cluster_store_fsm_apply_duration_seconds",
			Help:        "Time to apply cluster store FSM state in local node, by command type",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
			// The first five bounds are the original ones, kept so history still compares.
			// The rest reach past a second, which the old cap could not.
			Buckets: []float64{0.001, 0.005, 0.025, 0.125, 0.625, 2.5, 10, 30, 60},
		}, []string{"cmd_type"}),
		applyFailures: r.NewCounter(prometheus.CounterOpts{
			Name:        "weaviate_cluster_store_fsm_apply_failures_total",
			Help:        "Total failure count of cluster store FSM state apply in local node",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
		}),
		raftLastAppliedIndex: r.NewGauge(prometheus.GaugeOpts{
			Name:        "weaviate_cluster_store_raft_last_applied_index",
			Help:        "Current applied index of a raft cluster in local node. This includes every commands including config changes",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
		}),
		fsmLastAppliedIndex: r.NewGauge(prometheus.GaugeOpts{
			Name:        "weaviate_cluster_store_fsm_last_applied_index",
			Help:        "Current applied index of cluster store FSM in local node. This includes commands without config changes",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
		}),
		fsmStartupAppliedIndex: r.NewGauge(prometheus.GaugeOpts{
			Name:        "weaviate_cluster_store_fsm_startup_applied_index",
			Help:        "Previous applied index of the cluster store FSM in local node that any restart would try to catch up",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
		}),
		leaderFSMBarriers: r.NewCounter(prometheus.CounterOpts{
			Name:        "weaviate_cluster_store_leader_fsm_barriers_total",
			Help:        "Catch-up barriers issued by this node after winning an election",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
		}),
		waitForIndex: r.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "weaviate_cluster_store_wait_for_index_duration_seconds",
			Help:        "Time spent waiting for the local FSM to reach a schema version, by outcome",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
			Buckets: []float64{
				0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 60,
			},
		}, []string{"outcome"}),
		waitForIndexGap: r.NewHistogram(prometheus.HistogramOpts{
			Name:        "weaviate_cluster_store_wait_for_index_gap_entries",
			Help:        "Entries still missing when a wait for a schema version gave up",
			ConstLabels: prometheus.Labels{"nodeID": nodeID},
			Buckets:     []float64{1, 2, 5, 10, 25, 50, 100, 500, 1000, 5000, 10000, 100000},
		}),
	}
}

func NewFSM(cfg Config, reg prometheus.Registerer) Store {
	schemaManager := schema.NewSchemaManager(cfg.NodeID, cfg.DB, cfg.Parser, cfg.NamespacesController, reg, cfg.Logger)
	schemaManager.SetMetadataOnly(cfg.MetadataOnlyVoters)
	schemaManager.SetMinimumFactor(cfg.Replication.MinimumFactor)
	replicationManager := replication.NewManager(schemaManager.NewSchemaReader(), cfg.NodeSelector, reg)
	replicationManager.SetNamespaces(cfg.NamespacesController)
	schemaManager.SetReplicationFSM(replicationManager.GetReplicationFSM())
	errTemplate := func() string { return "" }
	if t := cfg.UsageLimitsErrorMessage; t != nil {
		errTemplate = t.Get
	}
	if dv := cfg.MaxTenantsPerCollection; dv != nil {
		schemaManager.SetTenantLimit(dv.Get, errTemplate)
	}
	// Guarded: a nil DynamicValue's Get returns 0, which would cap at zero.
	if dv := cfg.MaxCollections; dv != nil {
		schemaManager.SetCollectionLimit(dv.Get, errTemplate)
	}

	// Two-way wiring: mutation-guard (prevents schema↔reindex races) and
	// cascade-delete (weaviate/0-weaviate-issues#231).
	schemaReader := schemaManager.NewSchemaReader()
	distributedTasksManager := distributedtask.NewManager(distributedtask.ManagerParameters{
		Logger:                  cfg.Logger,
		ConflictDetectors:       cfg.DistributedTaskConflictDetectors,
		SchemaMutationDetectors: cfg.DistributedTaskSchemaMutationDetectors,
		ReadOnlyClass: func(collection string) *models.Class {
			return schemaReader.ReadOnlyVersionedClass(collection).Class
		},
	})

	schemaManager.SetMutationGuard(distributedTasksManager)
	schemaManager.SetDistributedTaskManager(distributedTasksManager)

	for namespace, extractor := range cfg.DistributedTaskTargetVectorExtractors {
		distributedTasksManager.RegisterTargetVectorExtractor(namespace, extractor)
	}

	var dynusersLister namespaces.DynusersNamespaceLister
	if cfg.DynamicUserController != nil {
		dynusersLister = cfg.DynamicUserController
	}

	var rbacLister namespaces.RBACNamespaceLister
	if cfg.RBAC != nil {
		rbacLister = cfg.RBAC
	}

	return Store{
		cfg:          cfg,
		log:          cfg.Logger,
		candidates:   make(map[string]string, cfg.BootstrapExpect),
		applyTimeout: time.Second * 20,
		raftResolver: resolver.NewRaft(resolver.RaftConfig{
			ClusterStateReader: cfg.NodeSelector,
			RaftPort:           cfg.RaftPort,
			IsLocalHost:        cfg.IsLocalHost,
			NodeNameToPortMap:  cfg.NodeNameToPortMap,
			LocalName:          cfg.NodeID,
			LocalAddress:       net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.RaftPort)),
		}),
		schemaManager:           schemaManager,
		tenantAddLocks:          newEvictingKeyRWLocker(),
		collectionAddLocks:      entsync.NewKeyLocker(),
		homeNodesLocks:          newEvictingKeyRWLocker(),
		propertyAddLocks:        newEvictingKeyRWLocker(),
		taskMovementLocks:       newEvictingKeyRWLocker(),
		authZManager:            rbacRaft.NewManager(cfg.RBAC, cfg.AuthNConfig, cfg.Logger),
		dynUserManager:          dynusers.NewManager(cfg.DynamicUserController, cfg.NamespacesController, cfg.NamespacesEnabled, cfg.Logger),
		namespaceManager:        namespaces.NewManager(cfg.NamespacesController, NewSchemaNamespaceLister(schemaManager.NewSchemaReader()), dynusersLister, rbacLister, monitoring.GetMetrics(), cfg.Logger),
		replicationManager:      replicationManager,
		distributedTasksManager: distributedTasksManager,
		metrics:                 newStoreMetrics(cfg.NodeID, reg),
		authGuard:               raftauth.NewGuard(cfg.RaftAuthSecret, cfg.RaftAuthEnforce, cfg.NodeID, reg, cfg.Logger),
	}
}

func (st *Store) IsVoter() bool { return st.cfg.Voter }
func (st *Store) ID() string    { return st.cfg.NodeID }

// SetDistributedTaskSchedulerNotifier installs the wake-up notifier on
// the distributed task FSM Manager so it can poke the Scheduler from
// RAFT-apply paths (see [distributedtask.SchedulerNotifier] for the
// rationale). Called once at startup after both Store and Scheduler
// exist, from MakeAppState's wiring.
func (st *Store) SetDistributedTaskSchedulerNotifier(notifier distributedtask.SchedulerNotifier) {
	st.distributedTasksManager.SetSchedulerNotifier(notifier)
}

func (st *Store) LocalDistributedTasks() map[string][]*distributedtask.Task {
	return st.distributedTasksManager.LocalDistributedTasks()
}

// ForceSnapshot backs /debug/raft/snapshot: deterministically drives a wiped rejoin through the SELF_RECOVERY hook.
func (st *Store) ForceSnapshot() error {
	rn := st.raft.Load()
	if rn == nil {
		return fmt.Errorf("raft not initialised")
	}
	return rn.Snapshot().Error()
}

func (st *Store) LocalTaskStatuses(namespace, shard string) []distributedtask.TaskStatusEntry {
	return st.distributedTasksManager.LocalTaskStatuses(namespace, shard)
}

// lastIndex returns the last index in stable storage,
// either from the last log or from the last snapshot.
// this method work as a protection from applying anything was applied to the db
// by checking either raft or max(snapshot, log store) instead the db will catchup
func (st *Store) lastIndex() uint64 {
	if r := st.raft.Load(); r != nil {
		return r.AppliedIndex()
	}

	l, err := st.LastAppliedCommand()
	if err != nil {
		panic(fmt.Sprintf("read log last command: %s", err.Error()))
	}
	return max(lastSnapshotIndex(st.snapshotStore), l)
}

// Open opens this store and marked as such.
// It constructs a new Raft node using the provided configuration.
// If there is any old state, such as snapshots, logs, peers, etc., all of those will be restored.
func (st *Store) Open(ctx context.Context) (err error) {
	if st.open.Load() { // store already opened
		return nil
	}
	defer func() { st.open.Store(err == nil) }()

	if err := st.init(); err != nil {
		return fmt.Errorf("initialize raft store: %w", err)
	}

	li := st.lastIndex()
	if st.cfg.RetirePreRaftSchema != nil {
		unmigrated, err := st.cfg.RetirePreRaftSchema(li > 0)
		if err != nil {
			return fmt.Errorf("check for a pre-v1.25 schema: %w", err)
		}
		if unmigrated {
			return ErrPreRaftSchema
		}
	}
	st.lastAppliedIndexToDB.Store(li)
	st.startedWithoutRaftState.Store(li == 0) // before NewRaft: the Restore reload runs inside it
	st.metrics.fsmStartupAppliedIndex.Set(float64(li))

	// we have to open the DB before constructing new raft in case of restore calls
	st.openDatabase(ctx)

	st.log.WithFields(logrus.Fields{
		"name":                 st.cfg.NodeID,
		"metadata_only_voters": st.cfg.MetadataOnlyVoters,
	}).Info("construct a new raft node")
	st.schemaManager.SetShouldLogSlowApply(st.shouldLogSlowApply)
	rn, err := raft.NewRaft(st.raftConfig(), st, st.logCache, st.logStore, st.snapshotStore, st.raftTransport)
	if err != nil {
		return fmt.Errorf("raft.NewRaft %v %w", st.raftTransport.LocalAddr(), err)
	}
	st.raftShutDown.Store(newRaftShutdownSignal())
	st.raft.Store(rn)

	// Only if node recovery is enabled will we check if we are either forcing it or automating the detection of a one
	// node cluster
	if st.cfg.EnableOneNodeRecovery && (st.cfg.ForceOneNodeRecovery || (st.cfg.BootstrapExpect == 1 && st.candidatesLen() < 2)) {
		if err := st.recoverSingleNode(st.cfg.ForceOneNodeRecovery); err != nil {
			return err
		}
	}

	snapIndex := lastSnapshotIndex(st.snapshotStore)
	if st.lastAppliedIndexToDB.Load() == 0 && snapIndex == 0 {
		// Empty node reports ready immediately; readiness is NOT deferred.
		st.dbLoaded.Store(true)

		if wipedJoinerIsCandidate(st.cfg.SelfRecoveryEnabled, st.cfg.MetadataOnlyVoters, st.lastAppliedIndexToDB.Load(), snapIndex) {
			// Force schema-only catch-up so a joiner doesn't materialise empty shards; spawned after recoverSingleNode so the watcher never sees a concurrent st.raft reassignment.
			st.wipedJoinerCandidate.Store(true)
			st.wipedJoinerDone = make(chan struct{})
			enterrors.GoWrapper(func() {
				defer close(st.wipedJoinerDone)
				st.watchWipedJoiner()
			}, st.log)
		}
	}

	st.lastAppliedIndex.Store(rn.AppliedIndex())

	st.log.WithFields(logrus.Fields{
		"raft_applied_index":                rn.AppliedIndex(),
		"raft_last_index":                   rn.LastIndex(),
		"last_store_applied_index_on_start": st.lastAppliedIndexToDB.Load(),
		"last_snapshot_index":               snapIndex,
	}).Info("raft node constructed")

	st.electIfSoleVoter(st.raft.Load())

	enterrors.GoWrapper(st.onLeaderFound, st.log)
	st.backupPrincipalMigrationStop = make(chan struct{})
	st.backupPrincipalMigrationDone = make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(st.backupPrincipalMigrationDone)
		st.backupPrincipalMigrationLoop(st.backupPrincipalMigrationStop)
	}, st.log)
	return nil
}

func (st *Store) init() error {
	var err error
	if err := os.MkdirAll(st.cfg.WorkDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", st.cfg.WorkDir, err)
	}

	// log store
	st.logStore, err = raftbolt.NewBoltStore(filepath.Join(st.cfg.WorkDir, raftDBName))
	if err != nil {
		return fmt.Errorf("bolt db: %w", err)
	}

	// log cache
	st.logCache, err = raft.NewLogCache(logCacheCapacity, st.logStore)
	if err != nil {
		return fmt.Errorf("log cache: %w", err)
	}

	// file snapshot store
	st.snapshotStore, err = raft.NewFileSnapshotStore(st.cfg.WorkDir, nRetainedSnapShots, st.log.Out)
	if err != nil {
		return fmt.Errorf("file snapshot store: %w", err)
	}

	// tcp transport
	advertiseAddress := net.JoinHostPort(st.cfg.Host, fmt.Sprintf("%d", st.cfg.RaftPort))
	tcpAddr, err := net.ResolveTCPAddr("tcp", advertiseAddress)
	if err != nil {
		return fmt.Errorf("net.resolve tcp address=%v: %w", advertiseAddress, err)
	}

	bindAddress := net.JoinHostPort(st.cfg.BindAddr, fmt.Sprintf("%d", st.cfg.RaftPort))
	// A node with no secret runs raft's own transport, so it runs no raft
	// auth code on this port. That transport fails a TLS dial as an unknown
	// RPC type and closes it, and a dialler holding the secret that does not
	// enforce then redials in plaintext.
	if st.authGuard.Enabled() {
		st.raftTransport, err = raftauth.NewTransport(st.authGuard, bindAddress, tcpAddr, st.raftResolver, tcpMaxPool, tcpTimeout, st.log)
	} else {
		st.raftTransport, err = st.raftResolver.NewTCPTransport(bindAddress, tcpAddr, tcpMaxPool, tcpTimeout, st.log)
	}
	if err != nil {
		return fmt.Errorf("raft transport address=%v tcpAddress=%v maxPool=%v timeOut=%v: %w", bindAddress, tcpAddr, tcpMaxPool, tcpTimeout, err)
	}
	st.log.WithFields(logrus.Fields{
		"action":                 "raft_tcp_transport",
		"raft_bind_address":      bindAddress,
		"raft_advertise_address": advertiseAddress,
		"raft_tcp_max_pool":      tcpMaxPool,
		"raft_tcp_timeout":       tcpTimeout,
	}).Info("TCP transport")

	return err
}

// onLeaderFound execute specific tasks when the leader is detected
func (st *Store) onLeaderFound() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for range t.C {

		if leaderAddr := st.Leader(); leaderAddr != "" {
			st.log.WithFields(logrus.Fields{
				"action":         "leader_found",
				"leader_address": leaderAddr,
			}).Info("current leader")
		} else {
			continue
		}

		if st.IsLeader() {
			st.maybeCommitClusterID()
		}

		return
	}
}

func (st *Store) Close(ctx context.Context) error {
	if !st.open.Load() {
		return nil
	}

	if st.backupPrincipalMigrationStop != nil {
		close(st.backupPrincipalMigrationStop)
	}

	// transfer leadership: it stops accepting client requests, ensures
	// the target server is up to date and initiates the transfer
	if rn := st.raft.Load(); st.IsLeader() && len(rn.GetConfiguration().Configuration().Servers) > 1 {
		st.log.Info("transferring leadership to another server")
		if err := rn.LeadershipTransfer().Error(); err != nil {
			st.log.WithError(err).Error("transferring leadership")
		} else {
			st.log.Info("successfully transferred leadership to another server")
		}
	}

	// Shutdown memberlist after leave to clean up resources and connections
	if err := st.cfg.NodeSelector.Shutdown(); err != nil {
		st.log.WithError(err).Error("shutdown node from cluster")
	}

	// close transport to stop accepting new connections
	// this prevents "transport shutdown" errors during raft shutdown
	st.log.Info("closing raft transport ...")
	if err := st.raftTransport.Close(); err != nil {
		st.log.WithError(err).Warn("failed to close raft transport")
	}

	// shutdown raft after transport is closed to ensure clean termination
	st.log.Info("shutting down raft ...")
	shutDown := st.raftShutDown.Load()
	if err := st.raft.Load().Shutdown().Error(); err != nil {
		st.log.Warnf("raft shutdown failed: %v", err)
	}
	shutDown.close(st.fsmDoneIndex.Load())

	st.open.Store(false)

	// Wait for the watcher before closing the schema manager so shutdown can't race a reload; bounded by ctx.
	if st.wipedJoinerDone != nil {
		select {
		case <-st.wipedJoinerDone:
		case <-ctx.Done():
			st.log.Warnf("wiped-joiner watcher still running at shutdown deadline; proceeding: %v", ctx.Err())
		}
	}
	// This wait comes after raft shutdown. The shutdown makes any execute call the loop is blocked in fail with ErrRaftShutdown.
	if st.backupPrincipalMigrationDone != nil {
		select {
		case <-st.backupPrincipalMigrationDone:
		case <-ctx.Done():
			st.log.Warnf("backup principal migration loop still running at shutdown deadline; proceeding: %v", ctx.Err())
		}
	}

	// close log store after raft shutdown to persist final log entries
	st.log.Info("closing log store ...")
	if err := st.logStore.Close(); err != nil {
		return fmt.Errorf("close log store: %w", err)
	}

	st.log.Info("closing data store ...")
	if err := st.schemaManager.Close(ctx); err != nil {
		return fmt.Errorf(" close database: %w", err)
	}

	return nil
}

func (st *Store) SetDB(db schema.Indexer) { st.schemaManager.SetIndexer(db) }

func (st *Store) Ready() bool {
	return st.open.Load() && st.dbLoaded.Load() && st.Leader() != ""
}

// WaitToLoadDB waits for the DB to be loaded. The DB might be first loaded
// after RAFT is in a healthy state, which is when the leader has been elected and there
// is consensus on the log.
func (st *Store) WaitToRestoreDB(ctx context.Context, period time.Duration, close chan struct{}) error {
	if st.dbLoaded.Load() {
		return nil
	}
	t := time.NewTicker(period)
	defer t.Stop()
	const logInterval = time.Minute
	var lastLog time.Time
	for {
		select {
		case <-close:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if st.dbLoaded.Load() {
				return nil
			}
			if time.Since(lastLog) >= logInterval {
				st.log.Info("waiting for database to be restored")
				lastLog = time.Now()
			}
		}
	}
}

// dbLoadProgressFields recomputes shard-loading progress, which also refreshes
// the startup gauges, and returns it as log fields. It returns nil when no
// progress source is configured or there are no shards to load.
func (st *Store) dbLoadProgressFields() logrus.Fields {
	if st.cfg.DBLoadProgress == nil {
		return nil
	}

	snapshot := st.cfg.DBLoadProgress()
	if snapshot == nil {
		return nil
	}

	if snapshot.Total <= 0 {
		return nil
	}

	return logrus.Fields{
		"shards_loaded": snapshot.Loaded,
		"shards_total":  snapshot.Total,
		"progress":      fmt.Sprintf("%.0f%%", float64(snapshot.Loaded)/float64(snapshot.Total)*100),
	}
}

const (
	// dbLoadProgressInterval is how often shard-loading progress is recomputed
	// and published to the startup gauges while the DB reloads from the schema.
	dbLoadProgressInterval = 5 * time.Second
	// dbLoadProgressLogInterval is how often that progress is written to the log.
	dbLoadProgressLogInterval = time.Minute
)

// trackDBLoadProgress republishes local shard-loading progress every
// dbLoadProgressInterval and logs it every dbLoadProgressLogInterval, until the
// returned stop function is called.
//
// This is the authoritative signal: it covers every path the load takes, while
// WaitToRestoreDB only announces that it is waiting — never on a single node,
// where the bootstrap join is serialised behind the load.
func (st *Store) trackDBLoadProgress() func() {
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		t := time.NewTicker(dbLoadProgressInterval)
		defer t.Stop()
		var lastLog time.Time
		for {
			select {
			case <-done:
				return
			case <-t.C:
				fields := st.dbLoadProgressFields()
				if fields == nil {
					continue
				}
				if time.Since(lastLog) >= dbLoadProgressLogInterval {
					st.log.WithFields(fields).Info("loading local DB from schema")
					lastLog = time.Now()
				}
			}
		}
	}, st.log)
	return func() { close(done) }
}

// Outcomes of a wait for a schema version, as the waitForIndex label.
const (
	waitOutcomeImmediate = "immediate"
	waitOutcomeCaughtUp  = "caught_up"
	waitOutcomeDeadline  = "deadline"
	waitOutcomeCanceled  = "canceled"
	// waitOutcomeWithinApply counts waits refused because they ran inside the apply loop.
	waitOutcomeWithinApply = "within_apply"
)

// WaitForAppliedIndex waits until the update with the given version is propagated to this follower node
func (st *Store) WaitForAppliedIndex(ctx context.Context, period time.Duration, version uint64) error {
	start := time.Now()
	outcome := waitOutcomeDeadline
	defer func() {
		st.metrics.waitForIndex.WithLabelValues(outcome).Observe(time.Since(start).Seconds())
	}()

	idx := st.lastAppliedIndex.Load()
	if idx >= version {
		outcome = waitOutcomeImmediate
		return nil
	}
	if types.IsWithinApply(ctx) {
		outcome = waitOutcomeWithinApply
		st.log.WithFields(logrus.Fields{
			"action": "wait_for_applied_index",
			"got":    idx,
			"want":   version,
		}).Errorf("refused a wait for version %d inside the raft apply loop: it would block the loop until the wait times out", version)
		return fmt.Errorf("%w: version got=%d want=%d", types.ErrWaitWithinApply, idx, version)
	}
	ctx, cancel := context.WithTimeout(ctx, st.cfg.ConsistencyWaitTimeout)
	defer cancel()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// Re-read rather than trust the last tick: the FSM can advance in the gap before the
			// deadline, and reporting that stale value records too large a gap and fails a wait
			// that has in fact caught up.
			if idx = st.lastAppliedIndex.Load(); idx >= version {
				outcome = waitOutcomeCaughtUp
				return nil
			}
			if errors.Is(ctx.Err(), context.Canceled) {
				outcome = waitOutcomeCanceled
				return fmt.Errorf("%w: version got=%d  want=%d", ctx.Err(), idx, version)
			}
			st.metrics.waitForIndexGap.Observe(float64(version - idx))
			return fmt.Errorf("%w: version got=%d  want=%d", types.ErrDeadlineExceeded, idx, version)
		case <-ticker.C:
			if idx = st.lastAppliedIndex.Load(); idx >= version {
				outcome = waitOutcomeCaughtUp
				return nil
			} else {
				st.log.WithFields(logrus.Fields{
					"got":  idx,
					"want": version,
				}).Debug("wait for update version")
			}
		}
	}
}

// IsLeader returns whether this node is the leader of the cluster
func (st *Store) IsLeader() bool {
	r := st.raft.Load()
	return r != nil && r.State() == raft.Leader
}

// CommitIndex: highest committed index (0 before raft is constructed); served to a joiner as its barrier.
func (st *Store) CommitIndex() uint64 {
	rn := st.raft.Load()
	if rn == nil {
		return 0
	}
	return rn.CommitIndex()
}

// wipedJoinerNoProgressTimeout is a no-progress window, not an absolute deadline.
const wipedJoinerNoProgressTimeout = 3 * time.Minute

// Pure predicates for the wiped-joiner decisions, unit-tested without raft/DB wiring.

func wipedJoinerIsCandidate(selfRecoveryEnabled, metadataOnly bool, lastAppliedToDB, snapIndex uint64) bool {
	return selfRecoveryEnabled && !metadataOnly && lastAppliedToDB == 0 && snapIndex == 0
}

// A 0 barrier (older leader / not yet joined) never triggers.
func wipedJoinerBarrierReached(reloaded bool, barrier, appliedIndex uint64) bool {
	return !reloaded && barrier != 0 && appliedIndex >= barrier
}

// Only a LOCAL leader is trivially caught up; a follower's commit view lags mid-stream.
func wipedJoinerSelfLeaderReady(isLeader bool, commit, applied uint64) bool {
	return isLeader && commit > 0 && applied >= commit
}

// A snapshot covers the barrier only at snapIndex ≥ barrier; with none, only a completed join loads at Restore.
func wipedJoinerSnapshotCoversBarrier(joined bool, barrier, snapIndex uint64) bool {
	if barrier > 0 {
		return snapIndex >= barrier
	}
	return joined
}

// SetJoinBarrier: no-op unless an un-reloaded candidate; a 0 index falls back to the watcher timeouts.
func (st *Store) SetJoinBarrier(leaderCommitIndex uint64) {
	if !st.wipedJoinerCandidate.Load() || st.wipedJoinerReloaded.Load() {
		return
	}
	// Self-leader "join" (barrier 0): the watcher's leader path reloads.
	if leaderCommitIndex == 0 && st.IsLeader() {
		return
	}
	// Mark joined even without a barrier so the watcher arms the bounded zero-barrier deadline.
	st.wipedJoinerJoined.Store(true)
	if leaderCommitIndex == 0 {
		return
	}
	st.joinBarrier.Store(leaderCommitIndex)
	st.log.WithField("join_barrier", leaderCommitIndex).
		Info("wiped joiner: catch-up barrier set; deferring DB load until caught up")
}

// NeedsJoinBarrier keeps the bootstrapper joining until a join RPC delivers the barrier.
func (st *Store) NeedsJoinBarrier() bool {
	return st.wipedJoinerCandidate.Load() && !st.wipedJoinerReloaded.Load() &&
		!st.wipedJoinerJoined.Load() && st.joinBarrier.Load() == 0
}

// finishWipedJoinerReload runs the reload exactly once; reloaded latches only AFTER it, so applies stay schemaOnly for its whole duration.
func (st *Store) finishWipedJoinerReload() {
	if !st.claimWipedJoinerReload() {
		return
	}
	st.reloadDBFromSchema()
	st.wipedJoinerReloaded.Store(true)
	st.wipedJoinerCandidate.Store(false)
}

// claimWipedJoinerReload latches the claim for exactly one caller.
func (st *Store) claimWipedJoinerReload() bool {
	return !st.wipedJoinerReloadClaim.Swap(true)
}

// finishWipedJoinerReloadExclusive is the watcher-side reload: excludes FSM mutations for its duration.
func (st *Store) finishWipedJoinerReloadExclusive() {
	st.wipedJoinerApplyMu.Lock()
	defer st.wipedJoinerApplyMu.Unlock()
	st.finishWipedJoinerReload()
}

// wipedJoinerRestoreReload reloads at Restore unless entries in (snapIndex, joinBarrier] remain — reloading early would full-apply them outside the tagged pass and materialize empty shards. Reports whether it ran.
func (st *Store) wipedJoinerRestoreReload(snapIndex uint64) bool {
	if wipedJoinerSnapshotCoversBarrier(st.wipedJoinerJoined.Load(), st.joinBarrier.Load(), snapIndex) {
		st.finishWipedJoinerReload()
		return true
	}
	st.log.WithFields(logrus.Fields{
		"join_barrier":        st.joinBarrier.Load(),
		"last_snapshot_index": snapIndex,
	}).Info("wiped joiner: snapshot precedes catch-up barrier; deferring self-recovery reload until caught up")
	return false
}

const wipedJoinerFSMSettleWindow = 200 * time.Millisecond

// raft.AppliedIndex counts enqueued-not-consumed entries; reloading mid-drain would let queued ADD_CLASS full-apply post-reload (empty shard, no recovery).
func (st *Store) wipedJoinerFSMCaughtUp(barrier uint64) bool {
	if st.lastAppliedIndex.Load() >= barrier {
		return true
	}
	before := st.lastAppliedIndex.Load()
	time.Sleep(wipedJoinerFSMSettleWindow)
	if st.lastAppliedIndex.Load() != before {
		return false
	}
	rn := st.raft.Load()
	if rn == nil {
		return true
	}
	// stable FSM index + empty queue: only config/noop entries remain below the barrier
	pending, err := strconv.ParseUint(rn.Stats()["fsm_pending"], 10, 64)
	return err != nil || pending == 0
}

func (st *Store) wipedJoinerBarrierTimeout() time.Duration {
	if st.cfg.WipedJoinerBarrierTimeout > 0 {
		return st.cfg.WipedJoinerBarrierTimeout
	}
	return wipedJoinerNoProgressTimeout
}

// watchWipedJoiner covers what the Apply barrier can't: local leader, joined with no barrier, no-progress timeout. Exits once reloaded or on Close.
func (st *Store) watchWipedJoiner() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()

	timeout := st.wipedJoinerBarrierTimeout()
	var lastApplied uint64
	var stableSince time.Time
	var zeroBarrierSince time.Time
	// Treat open=false as shutdown only after seeing it true, else an early tick disables the fallbacks.
	opened := false
	for range t.C {
		if st.wipedJoinerReloaded.Load() {
			return
		}
		if st.open.Load() {
			opened = true
		} else if opened {
			return
		}

		var applied, commit uint64
		if rn := st.raft.Load(); rn != nil {
			applied = rn.AppliedIndex()
			commit = rn.CommitIndex()
		}
		hasLeader := st.Leader() != ""
		joined := st.wipedJoinerJoined.Load()
		barrier := st.joinBarrier.Load()

		// Barrier reached but the entry there was a config/noop (no Apply-thread trigger); catch it here.
		if wipedJoinerBarrierReached(st.wipedJoinerReloaded.Load(), barrier, applied) {
			if !st.wipedJoinerFSMCaughtUp(barrier) {
				continue
			}
			st.log.WithField("applied_index", applied).
				Info("wiped joiner: applied up to join barrier (watcher); running self-recovery reload")
			st.finishWipedJoinerReloadExclusive()
			return
		}

		if wipedJoinerSelfLeaderReady(st.IsLeader(), commit, applied) {
			st.log.Info("wiped joiner: this node is the leader (nothing to catch up); loading")
			st.finishWipedJoinerReloadExclusive()
			return
		}

		// Joined a pre-barrier leader: no barrier will ever arrive; bounded wait.
		if joined && barrier == 0 {
			if zeroBarrierSince.IsZero() {
				zeroBarrierSince = time.Now()
			}
			if time.Since(zeroBarrierSince) >= timeout {
				st.log.WithField("applied_index", applied).
					Warn("wiped joiner: leader supplied no catch-up barrier; proceeding with eager load (some shards may start empty and rely on async replication / manual recovery)")
				st.finishWipedJoinerReloadExclusive()
				return
			}
			continue
		}

		// Don't arm no-progress until joined or a leader exists; arming early could eager-load before SetJoinBarrier.
		if !joined && !hasLeader {
			lastApplied = applied
			stableSince = time.Time{}
			continue
		}

		// No-progress fallback: an unreachable barrier eventually loads eagerly (legacy behaviour).
		if applied != lastApplied || stableSince.IsZero() {
			lastApplied = applied
			stableSince = time.Now()
			continue
		}
		if time.Since(stableSince) >= timeout {
			st.log.WithField("applied_index", applied).
				Warn("wiped joiner: catch-up barrier not reached before timeout; proceeding with eager load (some shards may start empty and rely on async replication / manual recovery)")
			st.finishWipedJoinerReloadExclusive()
			return
		}
	}
}

// SchemaReader returns a SchemaReader from the underlying schema manager using a wait function that will make it wait
// for a raft log entry to be applied in the FSM Store before authorizing the read to continue.
func (st *Store) SchemaReader() schema.SchemaReader {
	f := func(ctx context.Context, version uint64) error {
		return st.WaitForAppliedIndex(ctx, time.Millisecond*50, version)
	}
	return st.schemaManager.NewSchemaReaderWithWaitFunc(f)
}

// Stats returns internal statistics from this store, for informational/debugging purposes only.
//
// The statistics directly from raft are nested under the "raft" key. If the raft statistics are
// not yet available, then the "raft" key will not exist.
// See https://pkg.go.dev/github.com/hashicorp/raft#Raft.Stats for the default raft stats.
//
// The values of "leader_address" and "leader_id" are the respective address/ID for the current
// leader of the cluster. They may be empty strings if there is no current leader or the leader is
// unknown.
//
// The value of "ready" indicates whether this store is ready, see Store.Ready.
//
// The value of "is_voter" indicates whether this store is a voter, see Store.IsVoter.
//
// The value of "open" indicates whether this store is open, see Store.open.
//
// The value of "bootstrapped" indicates whether this store has completed bootstrapping,
// see Store.bootstrapped.
//
// The value of "candidates" is a map[string]string of the current candidates IDs/addresses,
// see Store.candidates.
//
// The value of "last_store_log_applied_index" is the index of the last applied command found when
// the store was opened, see Store.lastAppliedIndexToDB.
//
// The value of "last_applied_index" is the index of the latest update to the store,
// see Store.lastAppliedIndex.
//
// The value of "db_loaded" indicates whether the DB has finished loading, see Store.dbLoaded.
//
// Since this is for information/debugging we want to avoid enforcing unnecessary restrictions on
// what can go in these stats, thus we're returning map[string]any. However, any values added to
// this map should be able to be JSON encoded.
func (st *Store) Stats() map[string]any {
	stats := make(map[string]any)

	// Add custom stats for this store
	currentLeaderAddress, currentLeaderID := st.LeaderWithID()
	stats["id"] = st.cfg.NodeID
	stats["leader_address"] = currentLeaderAddress
	stats["leader_id"] = currentLeaderID
	stats["ready"] = st.Ready()
	stats["is_voter"] = st.IsVoter()
	stats["open"] = st.open.Load()
	stats["bootstrapped"] = st.bootstrapped.Load()
	stats["candidates"] = st.candidatesSnapshot()
	stats["last_store_log_applied_index"] = st.lastAppliedIndexToDB.Load()
	stats["last_applied_index"] = st.lastIndex()
	stats["db_loaded"] = st.dbLoaded.Load()

	// If the raft stats exist, add them as a nested map
	if rn := st.raft.Load(); rn != nil {
		stats["raft"] = rn.Stats()
		// add the servers information
		var servers []map[string]any
		if cf := rn.GetConfiguration(); cf.Error() == nil {
			servers = make([]map[string]any, len(cf.Configuration().Servers))
			for i, server := range cf.Configuration().Servers {
				servers[i] = map[string]any{
					"id":       server.ID,
					"address":  server.Address,
					"suffrage": server.Suffrage,
				}
			}
			stats["raft_latest_configuration_servers"] = servers
		}
	}

	return stats
}

// Leader is used to return the current leader address.
// It may return empty strings if there is no current leader or the leader is unknown.
func (st *Store) Leader() string {
	rn := st.raft.Load()
	if rn == nil {
		return ""
	}
	add, _ := rn.LeaderWithID()
	return string(add)
}

func (st *Store) LeaderWithID() (raft.ServerAddress, raft.ServerID) {
	rn := st.raft.Load()
	if rn == nil {
		return "", ""
	}
	return rn.LeaderWithID()
}

func (st *Store) assertFuture(sig *raftShutdownSignal, fut raft.IndexFuture) error {
	if err := st.waitFuture(sig, fut); err != nil && errors.Is(err, raft.ErrNotLeader) {
		return types.ErrNotLeader
	} else {
		return err
	}
}

// waitFuture returns fut's error, or raft.ErrRaftShutdown once sig's raft instance has shut down:
// raft's FSM loop exits without answering entries still queued for it, and their futures never watch
// shutdown, so the goroutine relaying such a future's answer stays blocked.
//
// After shutdown, an entry at or below the index that instance applied returns its own answer. A later
// entry, such as a barrier or configuration entry after the last applied command, gets ErrRaftShutdown.
//
// sig and fut's raft must come from one raftInstance call made before fut: a signal loaded later can belong to a newer instance.
func (st *Store) waitFuture(sig *raftShutdownSignal, fut raft.Future) error {
	done := make(chan error, 1)
	enterrors.GoWrapper(func() { done <- fut.Error() }, st.log)
	select {
	case err := <-done:
		return err
	case <-sig.done():
		select {
		case err := <-done:
			return err
		default:
		}
		// Index is safe to read: the signal closes only after raft's workers have exited.
		if f, ok := fut.(raft.IndexFuture); ok {
			if idx := f.Index(); idx != 0 && idx <= sig.applied {
				return <-done
			}
		}
		return raft.ErrRaftShutdown
	}
}

// raftInstance returns a raft and its shutdown signal, or a newer signal with a raft already shut down.
// Open stores the signal before the raft, so loading the raft first never pairs it with an older signal.
func (st *Store) raftInstance() (*raftShutdownSignal, *raft.Raft) {
	rn := st.raft.Load()
	return st.raftShutDown.Load(), rn
}

func (st *Store) raftHasShutDown() bool {
	select {
	case <-st.raftShutDown.Load().done():
		return true
	default:
		return false
	}
}

// raftShutdownSignal closes once its raft instance's Shutdown has returned; raft answers no pending future after that.
type raftShutdownSignal struct {
	ch chan struct{}
	// applied is fsmDoneIndex once Shutdown returned; read after ch closes. Frozen so a later instance's applies never cover this one's futures.
	applied uint64
}

// recordFSMDone raises fsmDoneIndex to index; a store-wide max is safe, as a later instance's futures sit above all earlier applies.
func (st *Store) recordFSMDone(index uint64) {
	for cur := st.fsmDoneIndex.Load(); index > cur; cur = st.fsmDoneIndex.Load() {
		if st.fsmDoneIndex.CompareAndSwap(cur, index) {
			return
		}
	}
}

func newRaftShutdownSignal() *raftShutdownSignal {
	return &raftShutdownSignal{ch: make(chan struct{})}
}

// done is nil, never ready, for a nil signal.
func (s *raftShutdownSignal) done() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.ch
}

// close runs once per instance, after its Shutdown: in Close, which returns early once closed, or in recoverSingleNode.
func (s *raftShutdownSignal) close(applied uint64) {
	s.applied = applied
	close(s.ch)
}

func (st *Store) raftConfig() *raft.Config {
	cfg := raft.DefaultConfig()
	// If the TimeoutsMultiplier is set, use it to multiply the timeout values
	// This is used to speed up the raft election, heartbeat, and leader lease
	// in a multi-node cluster.
	// the default value is 1
	// for production requirement,it's recommended to set it to 5
	// this in order to tolerate the network delay and avoid extensive leader election triggered more frequently
	// example : https://developer.hashicorp.com/consul/docs/reference/architecture/server#production-server-requirements
	timeOutMultiplier := 1
	if st.cfg.TimeoutsMultiplier > 1 {
		timeOutMultiplier = st.cfg.TimeoutsMultiplier
	}
	if st.cfg.HeartbeatTimeout > 0 {
		cfg.HeartbeatTimeout = st.cfg.HeartbeatTimeout
	}
	if st.cfg.ElectionTimeout > 0 {
		cfg.ElectionTimeout = st.cfg.ElectionTimeout
	}
	if st.cfg.LeaderLeaseTimeout > 0 {
		cfg.LeaderLeaseTimeout = st.cfg.LeaderLeaseTimeout
	}
	if st.cfg.SnapshotInterval > 0 {
		cfg.SnapshotInterval = st.cfg.SnapshotInterval
	}
	if st.cfg.SnapshotThreshold > 0 {
		cfg.SnapshotThreshold = st.cfg.SnapshotThreshold
	}
	if st.cfg.TrailingLogs > 0 {
		cfg.TrailingLogs = st.cfg.TrailingLogs
	}
	cfg.HeartbeatTimeout *= time.Duration(timeOutMultiplier)
	cfg.ElectionTimeout *= time.Duration(timeOutMultiplier)
	cfg.LeaderLeaseTimeout *= time.Duration(timeOutMultiplier)
	cfg.LocalID = raft.ServerID(st.cfg.NodeID)
	cfg.LogLevel = st.cfg.Logger.GetLevel().String()
	cfg.NoLegacyTelemetry = true
	// With the default, a self-removed leader calls raft Shutdown itself, Store.Close never runs, and queued futures are never answered.
	cfg.ShutdownOnRemove = false

	logger := log.NewHCLogrusLogger("raft", st.log)
	cfg.Logger = logger

	st.log.WithFields(logrus.Fields{
		"heartbeat_timeout":    cfg.HeartbeatTimeout,
		"election_timeout":     cfg.ElectionTimeout,
		"leader_lease_timeout": cfg.LeaderLeaseTimeout,
		"snapshot_interval":    cfg.SnapshotInterval,
		"snapshot_threshold":   cfg.SnapshotThreshold,
		"trailing_logs":        cfg.TrailingLogs,
	}).Debug("current raft config")
	return cfg
}

func (st *Store) openDatabase(ctx context.Context) {
	if st.dbLoaded.Load() {
		return
	}

	if st.cfg.MetadataOnlyVoters {
		st.log.Info("Not loading local DB as the node is metadata only")
	} else {
		st.log.Info("loading local db")
		if err := st.schemaManager.Load(ctx, st.cfg.NodeID); err != nil {
			st.log.WithError(err).Error("cannot restore database")
			panic("error restoring database")
		}
		st.log.Info("local DB successfully loaded")
	}

	st.log.WithField("n", st.schemaManager.NewSchemaReader().Len()).Info("schema manager loaded")
}

// reloadDBFromSchema() it will be called from two places Restore(), Apply()
// on constructing raft.NewRaft(..) the raft lib. will
// call Restore() first to restore from snapshots if there is any and
// then later will call Apply() on any new committed log
func (st *Store) reloadDBFromSchema() {
	if !st.cfg.MetadataOnlyVoters {
		func() {
			stop := st.trackDBLoadProgress()
			defer stop()
			ctx := context.Background()
			if st.startedWithoutRaftState.Load() {
				ctx = enterrors.WithStartedWithoutRaftState(ctx)
			}
			st.schemaManager.ReloadDBFromSchema(ctx)
		}()
		st.log.WithFields(st.dbLoadProgressFields()).Info("local DB loaded from schema")
	} else {
		st.log.Info("skipping reload DB from schema as the node is metadata only")
	}
	st.dbLoaded.Store(true)

	// in this path it means it was called from Apply()
	// or forced Restore()
	if st.raft.Load() != nil {
		// we don't update lastAppliedIndexToDB if not a restore
		return
	}

	// restore requests from snapshots before init new RAFT node
	lastLogApplied, err := st.LastAppliedCommand()
	if err != nil {
		st.log.WithField("error", err).Warn("can't detect the last applied command, setting the lastLogApplied to 0")
	}

	val := max(lastSnapshotIndex(st.snapshotStore), lastLogApplied)
	st.lastAppliedIndexToDB.Store(val)
	st.metrics.fsmStartupAppliedIndex.Set(float64(val))
}

// waitLeaderFSMCaughtUp blocks until this node's FSM has applied what it
// inherited from the previous term. Memoised per term, so steady state is one
// atomic load.
//
// raft reports Leader as soon as the vote is won: the log holds every committed
// entry, the state machine may hold none of them. raft.Barrier waits out that
// difference; VerifyLeader appends nothing, so it waits for nothing.
func (st *Store) waitLeaderFSMCaughtUp() error {
	sig, rn := st.raftInstance()
	if rn == nil {
		return nil
	}

	st.fsmCatchUpMu.Lock()
	defer st.fsmCatchUpMu.Unlock()

	term := rn.CurrentTerm()
	if st.fsmCaughtUpForTerm(term) {
		return nil
	}

	st.metrics.leaderFSMBarriers.Inc()
	if err := st.waitFuture(sig, rn.Barrier(st.applyTimeout)); err != nil {
		st.log.Warnf("leader FSM catch-up barrier failed on term %d: %v", term, err)
		return barrierErr(err)
	}

	// Terms only climb, so a stamp staled by a new term costs one extra barrier.
	st.fsmCaughtUpTerm.Store(term)
	return nil
}

// barrierErr marks a failed leader barrier as transient, except raft shutdown: no leader comes back on this node.
func barrierErr(err error) error {
	if errors.Is(err, raft.ErrRaftShutdown) {
		return err
	}
	return fmt.Errorf("%w: %w", types.ErrFSMNotCaughtUp, err)
}

// fsmCaughtUpForTerm reports whether a barrier has confirmed term.
func (st *Store) fsmCaughtUpForTerm(term uint64) bool {
	return term != 0 && st.fsmCaughtUpTerm.Load() == term
}

func (st *Store) FSMHasCaughtUp() bool {
	return st.lastAppliedIndex.Load() >= st.lastAppliedIndexToDB.Load()
}

// shouldLogSlowApply reports whether slow RAFT apply diagnostics should be emitted. Not gated on
// leadership: a follower's apply loop is serial too, and it is the follower that rejects a read
// for a version it has not reached.
func (st *Store) shouldLogSlowApply() bool {
	return st.Ready() && st.FSMHasCaughtUp()
}

type Response struct {
	Error   error
	Version uint64
}

var _ raft.FSM = &Store{}

func lastSnapshotIndex(snapshotStore *raft.FileSnapshotStore) uint64 {
	if snapshotStore == nil {
		return 0
	}

	ls, err := snapshotStore.List()
	if err != nil || len(ls) == 0 {
		return 0
	}
	return ls[0].Index
}

// recoverSingleNode is used to manually force a new configuration in order to
// recover from a loss of quorum where the current configuration cannot be
// WARNING! This operation implicitly commits all entries in the Raft log, so
// in general this is an extremely unsafe operation and that's why it's made to be
// used in a single cluster node.
// for more details see : https://github.com/hashicorp/raft/blob/main/api.go#L279
func (st *Store) recoverSingleNode(force bool) error {
	if !force && (st.cfg.BootstrapExpect > 1 || st.candidatesLen() > 1) {
		return fmt.Errorf("bootstrap expect %v, candidates %v, "+
			"can't perform auto recovery in multi node cluster", st.cfg.BootstrapExpect, st.candidatesSnapshot())
	}
	servers := st.raft.Load().GetConfiguration().Configuration().Servers
	// nothing to do here, wasn't a single node
	if !force && len(servers) != 1 {
		st.log.WithFields(logrus.Fields{
			"servers_from_previous_configuration": servers,
			"candidates":                          st.candidatesSnapshot(),
		}).Warn("didn't perform cluster recovery")
		return nil
	}

	exNode := servers[0]
	newNode := raft.Server{
		ID:       raft.ServerID(st.cfg.NodeID),
		Address:  raft.ServerAddress(net.JoinHostPort(st.cfg.Host, fmt.Sprintf("%d", st.cfg.RPCPort))),
		Suffrage: raft.Voter,
	}

	// same node nothing to do here
	if !force && (exNode.ID == newNode.ID && exNode.Address == newNode.Address) {
		return nil
	}

	st.log.WithFields(logrus.Fields{
		"action":                      "raft_cluster_recovery",
		"existed_single_cluster_node": exNode,
		"new_single_cluster_node":     newNode,
	}).Info("perform cluster recovery")

	shutDown := st.raftShutDown.Load()
	fut := st.raft.Load().Shutdown()
	if err := fut.Error(); err != nil {
		return err
	}
	shutDown.close(st.fsmDoneIndex.Load())

	recoveryConfig := st.cfg
	// Force the recovery to be metadata only and un-assign the associated DB to ensure no DB operations are made during
	// the restore to avoid any data change.
	recoveryConfig.MetadataOnlyVoters = true
	recoveryConfig.DB = nil
	// we don't use actual registry here, because we don't want to register metrics, it's already registered
	// in actually FSM and this is FSM is temporary for recovery.
	tempFSM := NewFSM(recoveryConfig, prometheus.NewPedanticRegistry())
	if err := raft.RecoverCluster(st.raftConfig(),
		&tempFSM,
		st.logCache,
		st.logStore,
		st.snapshotStore,
		st.raftTransport,
		raft.Configuration{Servers: []raft.Server{newNode}}); err != nil {
		return err
	}

	rn, err := raft.NewRaft(st.raftConfig(), st, st.logCache, st.logStore, st.snapshotStore, st.raftTransport)
	if err != nil {
		return fmt.Errorf("raft.NewRaft %v %w", st.raftTransport.LocalAddr(), err)
	}
	st.raftShutDown.Store(newRaftShutdownSignal())
	st.raft.Store(rn)

	if exNode.ID == newNode.ID {
		// no node name change needed in the state
		return nil
	}

	st.log.WithFields(logrus.Fields{
		"action":                       "replace_states_node_name",
		"old_single_cluster_node_name": exNode.ID,
		"new_single_cluster_node_name": newNode.ID,
	}).Info("perform cluster recovery")
	st.schemaManager.ReplaceStatesNodeName(string(newNode.ID))

	return nil
}

// electIfSoleVoter starts an election now rather than after the randomized
// heartbeat timeout (5-10s by default) when this node is the only voter: it
// would elect itself anyway, so only the timing changes. Lowering the heartbeat
// timeout makes a follower's timer fire at once; the configured value is put
// back right away.
func (st *Store) electIfSoleVoter(rn *raft.Raft) {
	fut := rn.GetConfiguration()
	if err := fut.Error(); err != nil {
		st.log.Warnf("cannot read raft configuration to check for a sole voter: %v", err)
		return
	}
	if !isSoleVoter(fut.Configuration(), raft.ServerID(st.cfg.NodeID)) {
		return
	}

	configured := rn.ReloadableConfig()
	lowered := configured
	lowered.HeartbeatTimeout--
	if err := rn.ReloadConfig(lowered); err != nil {
		st.log.Warnf("cannot start an immediate election as the sole voter, waiting for the heartbeat timeout: %v", err)
		return
	}
	if err := rn.ReloadConfig(configured); err != nil {
		st.log.Errorf("cannot restore the raft heartbeat timeout to %s: %v", configured.HeartbeatTimeout, err)
		return
	}
	st.log.WithField("action", "raft_sole_voter").Info("this node is the only voter, starting the election now")
}

func isSoleVoter(c raft.Configuration, id raft.ServerID) bool {
	voters, self := 0, false
	for _, s := range c.Servers {
		if s.Suffrage != raft.Voter {
			continue
		}
		voters++
		self = self || s.ID == id
	}
	return voters == 1 && self
}

// setClusterID records the cluster identity in memory, set-once (first
// writer wins; a duplicate from replay or snapshot restore is a logged no-op).
func (st *Store) setClusterID(clusterID string) {
	id := clusterID
	if !st.clusterID.CompareAndSwap(nil, &id) {
		st.log.WithFields(logrus.Fields{"existing_cluster_id": st.ClusterID(), "duplicate_cluster_id": clusterID}).Debug("duplicate cluster-id set, no-op (set-once)")
	}
}

// ClusterID returns the committed cluster identity, or "" if not yet set.
func (st *Store) ClusterID() string {
	if p := st.clusterID.Load(); p != nil {
		return *p
	}
	return ""
}

// maybeCommitClusterID commits a fresh UUID cluster identity via raft if one
// isn't set yet. Caller must be the raft leader.
//
// No-op when telemetry is disabled. This is a leader-local decision: a cluster
// with mixed settings still gets an identity if any leader has telemetry on,
// and an already committed id is never removed by opting out later.
func (st *Store) maybeCommitClusterID() {
	if !st.cfg.TelemetryEnabled {
		return
	}

	if st.ClusterID() != "" {
		return
	}

	uid, err := uuid.NewV7()
	if err != nil {
		// fall back to v4 if the monotonic-random source fails
		uid = uuid.New()
	}
	id := uid.String()
	req := &api.SetClusterIDRequest{
		ClusterId: id,
	}
	subCmd, err := googleproto.Marshal(req)
	if err != nil {
		st.log.WithFields(logrus.Fields{"cluster_id": id}).Warnf("marshal cluster-id set subcommand: %v", err)
		return
	}
	applyReq := &api.ApplyRequest{
		Type:       api.ApplyRequest_TYPE_CLUSTER_ID_SET,
		SubCommand: subCmd,
	}
	// A new leader may commit a duplicate before replaying the existing entry;
	// harmless, since applyClusterIDSet is set-once.
	if _, err := st.Execute(applyReq); err != nil {
		st.log.WithFields(logrus.Fields{"cluster_id": id}).Warnf("commit cluster-id set command: %v", err)
	}
}

// backupPrincipalMigrationLoop runs migrateBackupPrincipalGrants every
// backupPrincipalMigrationInterval until stop closes. It keeps running after a
// migration, because a roles restore can drop the marker.
func (st *Store) backupPrincipalMigrationLoop(stop <-chan struct{}) {
	t := time.NewTicker(backupPrincipalMigrationInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		if _, err := st.migrateBackupPrincipalGrants(); err != nil {
			st.log.WithField("action", "backup_principal_migration").Warnf("migrate backup principal grants, retrying in %s: %v", backupPrincipalMigrationInterval, err)
		}
	}
}

// migrateBackupPrincipalGrants acts only on the leader, and only when the
// store lacks the conv.BackupPrincipalsMigratedRole marker. It proposes one
// roles upsert. The upsert gives each custom role the two wildcards its
// backups collections grants derive, backups/users/* and backups/roles/*.
// It also writes the marker. Every released binary applies an entry of this
// shape: an upsert at RBACLatestCommandPolicyVersion without RoleCreation.
// proposed reports whether an entry was committed.
//
// Execute calls it before a role upsert, permission removal or role delete
// while the marker is absent. It commits its entry through the unexported
// execute, which skips that check.
//
// cfg.RBAC is nil only for a Store built without an RBAC manager, as tests
// build it. Production sets it whether or not RBAC is enabled
// (configureAuthorizer), so a cluster with RBAC disabled also proposes the
// entry.
func (st *Store) migrateBackupPrincipalGrants() (proposed bool, err error) {
	st.backupPrincipalMigrationMu.Lock()
	defer st.backupPrincipalMigrationMu.Unlock()

	if st.cfg.RBAC == nil || !st.IsLeader() {
		return false, nil
	}
	// The marker check reads the applied state, which can lag this leader's log.
	if err := st.waitLeaderFSMCaughtUp(); err != nil {
		return false, err
	}
	migrated, err := st.cfg.RBAC.BackupPrincipalsMigrated()
	if err != nil {
		return false, err
	}
	if migrated {
		return false, nil
	}

	roles, err := st.cfg.RBAC.BackupPrincipalMigration()
	if err != nil {
		return false, err
	}
	// admitPropose rejects the whole entry if any role's namespace is not
	// active. Such roles are left out and stay without the wildcards.
	for name := range roles {
		if err := usecasesNamespaces.RequireActive(st.namespaceManager, namespacing.NamespaceFromQualified(name)); err != nil {
			st.log.WithField("action", "backup_principal_migration").WithField("role", name).
				Warnf("skipping role whose namespace is not active: %v", err)
			delete(roles, name)
		}
	}

	subCmd, err := json.Marshal(&api.CreateRolesRequest{Roles: roles, Version: api.RBACLatestCommandPolicyVersion})
	if err != nil {
		return false, fmt.Errorf("marshal upsert-roles subcommand: %w", err)
	}
	if _, err := st.execute(&api.ApplyRequest{Type: api.ApplyRequest_TYPE_UPSERT_ROLES_PERMISSIONS, SubCommand: subCmd}); err != nil {
		return false, fmt.Errorf("commit backup principal migration: %w", err)
	}
	st.log.WithField("action", "backup_principal_migration").WithField("roles", len(roles)-1).
		Info("gave custom roles holding a backups collections grant the backups users and roles wildcards")
	return true, nil
}
