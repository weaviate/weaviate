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
	"errors"
	"fmt"
	"math/rand"
	"net"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/hashicorp/raft"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/bootstrap"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/raftauth"
	"github.com/weaviate/weaviate/cluster/replication"
	"github.com/weaviate/weaviate/cluster/replication/metrics"
	"github.com/weaviate/weaviate/cluster/resolver"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/cluster/schema"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

const (
	// TODO: consider exposing these as settings
	shardReplicationEngineBufferSize = 16
	fsmOpProducerPollingInterval     = 5 * time.Second
	replicationEngineShutdownTimeout = 20 * time.Second
	replicationOperationTimeout      = 24 * time.Hour
	catchUpInterval                  = 5 * time.Second
	// readyPollPeriod is how often startup checks for a leader or a loaded DB.
	readyPollPeriod = 50 * time.Millisecond

	// Fallbacks used only when the config seam left a cleanup knob unwired.
	defaultReplicaMovementCleanupMaxAge   = 168 * time.Hour
	defaultReplicaMovementCleanupInterval = time.Hour
)

// boolGetter turns a *runtime.DynamicValue into the closure the sweeper polls.
// A nil pointer means the rConfig line was missed: Get() on a nil receiver
// returns the zero value and taking its method value is legal Go, so the knob
// would silently read false and disable the sweep. Fall back and log instead.
//
// The nil-logger guard is for callers other than New, which dereferences
// cfg.Logger long before reaching here. durationGetter below is the same.
func boolGetter(logger *logrus.Logger, dv *runtime.DynamicValue[bool], knob string, fallback bool) func() bool {
	if dv != nil {
		return dv.Get
	}
	if logger != nil {
		logger.Errorf("replication cleanup config not wired: %s; falling back to built-in default", knob)
	}
	return func() bool { return fallback }
}

func durationGetter(logger *logrus.Logger, dv *runtime.DynamicValue[time.Duration], knob string, fallback time.Duration) func() time.Duration {
	if dv != nil {
		return dv.Get
	}
	if logger != nil {
		logger.Errorf("replication cleanup config not wired: %s; falling back to built-in default", knob)
	}
	return func() time.Duration { return fallback }
}

// jitterUpTo spreads first ticks across the interval so a cluster restarted
// together does not converge on one instant.
func jitterUpTo(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	return time.Duration(rand.Int63n(int64(d)))
}

// RebalancePlanner is the planning loop of cluster rebalancing. Run blocks
// until ctx ends. Wake never blocks.
type RebalancePlanner interface {
	Run(ctx context.Context) error
	Wake()
}

// RebalancePlannerDeps are the planner dependencies that only this package
// can supply. Every field is set.
type RebalancePlannerDeps struct {
	Logger *logrus.Logger
	FSM    *replication.ShardReplicationFSM
	// Raft proposes the planning outcome, manages the draft tasks and reads
	// the schema.
	Raft *Raft
	// CurrentTerm is the Raft term the run records; the FSM refuses a completion
	// whose log entry has another term.
	CurrentTerm func() uint64
	// ReadyToPlan is IsLeader() && Ready() && FSMHasCaughtUp().
	ReadyToPlan func() bool
	// Enabled is true when both replica movement and rebalancing are enabled.
	Enabled func() bool
}

// Service class serves as the primary entry point for the Raft layer, managing and coordinating
// the key functionalities of the distributed consensus protocol.
type Service struct {
	*Raft

	replicationEngine *replication.ShardReplicationEngine
	opCleaner         *replication.OpCleaner
	rebalancePlanner  RebalancePlanner
	raftAddr          string
	config            *Config

	rpcClient *rpc.Client
	rpcServer *rpc.Server
	logger    *logrus.Logger

	// closing channels
	cancelReplicationEngine context.CancelFunc
	engineDone              chan struct{}
	cancelOpCleaner         context.CancelFunc
	cancelRebalancePlanner  context.CancelFunc
	cancelAuthProposer      context.CancelFunc
	closeBootstrapper       chan struct{}
	closeOnFSMCaughtUp      chan struct{}
	closeWaitForDB          chan struct{}
}

// New returns a Service configured with cfg. The service will initialize internals gRPC api & clients to other cluster
// nodes.
// Raft store will be initialized and ready to be started. To start the service call Open().
func New(cfg Config, svrMetrics *monitoring.GRPCServerMetrics) *Service {
	fsm := NewFSM(cfg, prometheus.DefaultRegisterer)
	rpcResolver := resolver.NewRpc(cfg.IsLocalHost, cfg.RPCPort)
	client := rpc.NewClient(rpcResolver, cfg.RaftRPCMessageMaxSize, cfg.SentryEnabled, fsm.authGuard, cfg.Logger)
	fsm.setAuthProbe(raftAuthProbe(fsm.authGuard, rpcResolver))
	raft := NewRaft(cfg.NodeSelector, &fsm, client)
	// Every state-transition apply on this node broadcasts the new state
	// into every peer's PerNodeState map; the consumer waits on it locally.
	fsm.replicationManager.SetLogger(cfg.Logger)
	fsm.replicationManager.SetNodeReachedStateSubmitter(cfg.NodeID, raft.SubmitNodeReachedState)
	fsmOpProducer := replication.NewFSMOpProducer(
		cfg.Logger,
		fsm.replicationManager.GetReplicationFSM(),
		fsmOpProducerPollingInterval,
		cfg.NodeSelector.LocalName(),
	)
	replicaCopyOpConsumer := replication.NewCopyOpConsumer(
		cfg.Logger,
		raft,
		cfg.ReplicaCopier,
		cfg.NodeSelector.LocalName(),
		&backoff.StopBackOff{},
		replication.NewOpsCache(),
		replicationOperationTimeout,
		cfg.ReplicationEngineMaxWorkers,
		metrics.NewReplicationEngineOpsCallbacks(prometheus.DefaultRegisterer),
		raft.SchemaReader(),
	)
	replicationEngine := replication.NewShardReplicationEngine(
		cfg.Logger,
		cfg.NodeSelector.LocalName(),
		fsmOpProducer,
		replicaCopyOpConsumer,
		shardReplicationEngineBufferSize,
		cfg.ReplicationEngineMaxWorkers,
		replicationEngineShutdownTimeout,
		metrics.NewReplicationEngineCallbacks(prometheus.DefaultRegisterer),
	)
	svr := rpc.NewServer(&fsm, raft, net.JoinHostPort(cfg.BindAddr, fmt.Sprintf("%d", cfg.RPCPort)), cfg.RaftRPCMessageMaxSize, cfg.SentryEnabled, svrMetrics, fsm.authGuard, cfg.Logger)

	opCleaner, err := replication.NewOpCleaner(replication.OpCleanerParams{
		Logger:     cfg.Logger,
		NodeID:     cfg.NodeID,
		FSM:        fsm.replicationManager.GetReplicationFSM(),
		Remover:    raft,
		Clock:      clockwork.NewRealClock(),
		Registerer: prometheus.DefaultRegisterer,
		// The loop runs on every node; a tick on a follower ends right here.
		ReadyToSweep: func() bool {
			return raft.store.IsLeader() && raft.store.Ready() && raft.store.FSMHasCaughtUp()
		},
		IsLeader:         raft.store.IsLeader,
		Enabled:          boolGetter(cfg.Logger, cfg.ReplicaMovementCleanupEnabled, "REPLICA_MOVEMENT_CLEANUP_ENABLED", false),
		MaxAge:           durationGetter(cfg.Logger, cfg.ReplicaMovementCleanupMaxAge, "REPLICA_MOVEMENT_CLEANUP_MAX_AGE", defaultReplicaMovementCleanupMaxAge),
		Interval:         durationGetter(cfg.Logger, cfg.ReplicaMovementCleanupInterval, "REPLICA_MOVEMENT_CLEANUP_INTERVAL", defaultReplicaMovementCleanupInterval),
		IncludeCancelled: boolGetter(cfg.Logger, cfg.ReplicaMovementCleanupIncludeCancelled, "REPLICA_MOVEMENT_CLEANUP_INCLUDE_CANCELLED", false),
		Jitter:           jitterUpTo,
	})
	if err != nil && cfg.Logger != nil {
		// Reachable only with a nil dependency. New cannot return an error, so
		// log it and leave the cleaner nil.
		cfg.Logger.Errorf("could not construct the replication cleanup sweeper: %v", err)
	}

	movementEnabled := boolGetter(cfg.Logger, cfg.ReplicaMovementEnabled, "REPLICA_MOVEMENT_ENABLED", false)
	rebalanceEnabled := boolGetter(cfg.Logger, cfg.ReplicaRebalanceEnabled, "REPLICA_REBALANCE_ENABLED", false)
	// A nil NewRebalancePlanner leaves the node without a planner: plans
	// created on it stay in PLANNING.
	var rebalancePlanner RebalancePlanner
	if cfg.NewRebalancePlanner != nil {
		rebalancePlanner, err = cfg.NewRebalancePlanner(RebalancePlannerDeps{
			Logger: cfg.Logger,
			FSM:    fsm.replicationManager.GetReplicationFSM(),
			Raft:   raft,
			CurrentTerm: func() uint64 {
				// The raft node is nil until the store opens.
				rn := raft.store.raft.Load()
				if rn == nil {
					return 0
				}
				return rn.CurrentTerm()
			},
			// The loop runs on every node; a pass on a follower ends here.
			ReadyToPlan: func() bool {
				return raft.store.IsLeader() && raft.store.Ready() && raft.store.FSMHasCaughtUp()
			},
			Enabled: func() bool { return movementEnabled() && rebalanceEnabled() },
		})
		if err != nil {
			// Reachable only with a nil dependency.
			rebalancePlanner = nil
			if cfg.Logger != nil {
				cfg.Logger.Errorf("could not construct the rebalance planner: %v", err)
			}
		}
	}
	if rebalancePlanner != nil {
		// Every node wakes its own planner when a plan create, stop or delete
		// is applied. A pass does nothing unless this node is a ready leader.
		// A ready leader's pass ends the draft tasks of plans that are no longer
		// planning, even with a flag off. It plans only with both flags on.
		fsm.replicationManager.SetPlanChanged(rebalancePlanner.Wake)
	}

	return &Service{
		Raft:               raft,
		replicationEngine:  replicationEngine,
		opCleaner:          opCleaner,
		rebalancePlanner:   rebalancePlanner,
		raftAddr:           net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.RaftPort)),
		config:             &cfg,
		rpcClient:          client,
		rpcServer:          svr,
		logger:             cfg.Logger,
		closeBootstrapper:  make(chan struct{}, 1),
		closeOnFSMCaughtUp: make(chan struct{}, 1),
		closeWaitForDB:     make(chan struct{}, 1),
	}
}

// raftAuthProbe returns the probe used by the join gate and the level proposer.
// The raft auth handshake runs on the RPC port, so the probe first resolves a
// member's Raft address to its RPC address. The probe fails unless the member
// is nodeID.
func raftAuthProbe(guard *raftauth.Guard, rpcResolver *resolver.Rpc) func(ctx context.Context, nodeID, raftAddr string) (uint32, error) {
	return func(ctx context.Context, nodeID, raftAddr string) (uint32, error) {
		rpcAddr, err := rpcResolver.Address(raftAddr)
		if err != nil {
			return 0, fmt.Errorf("resolve address: %w", err)
		}
		return guard.Probe(ctx, rpcAddr, nodeID)
	}
}

// onFSMCaughtUp waits for the metadata FSM to catch up, then runs the
// replication engine on the calling goroutine until ctx is cancelled.
func (c *Service) onFSMCaughtUp(ctx context.Context) {
	ticker := time.NewTicker(catchUpInterval)
	defer ticker.Stop()
	for !c.Raft.store.FSMHasCaughtUp() {
		select {
		case <-ctx.Done():
			return
		case <-c.closeOnFSMCaughtUp:
			return
		case <-ticker.C:
		}
	}

	c.logger.Infof("Metadata FSM reported caught up, starting replication engine")
	if err := c.replicationEngine.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
		c.logger.WithError(err).Error("replication engine failed to start after FSM caught up")
	}
}

// Open internal RPC service to handle node communication,
// bootstrap the Raft node, and restore the database state
func (c *Service) Open(ctx context.Context, db schema.Indexer) error {
	c.logger.WithField("servers", c.config.NodeNameToPortMap).Info("open cluster service")
	// The raft auth level is read from raft.db before either Raft port opens.
	if err := c.Raft.store.openLogStore(); err != nil {
		return fmt.Errorf("open raft log store: %w", err)
	}
	if err := c.rpcServer.Open(); err != nil {
		// Store.Close skips a store that never opened, so release raft.db here.
		if cerr := c.Raft.store.closeLogStore(); cerr != nil {
			c.logger.WithField("action", "open_cluster_service").Warnf("close raft log store: %v", cerr)
		}
		return fmt.Errorf("start rpc service: %w", err)
	}

	if err := c.Raft.Open(ctx, db); err != nil {
		return fmt.Errorf("open raft store: %w", err)
	}

	hasState, err := raft.HasExistingState(c.Raft.store.logCache, c.Raft.store.logStore, c.Raft.store.snapshotStore)
	if err != nil {
		return err
	}
	c.log.WithField("hasState", hasState).Info("raft init")

	// If we have a state in raft, we only want to re-join the nodes in raft_join list to ensure that we update the
	// configuration with our current ip.
	// If we have no state, we want to do the bootstrap procedure where we will try to join a cluster or notify other
	// peers that we are ready to form a new cluster.
	bootstrapCtx, bCancel := context.WithTimeout(ctx, c.config.BootstrapTimeout)
	defer bCancel()
	if hasState {
		joiner := bootstrap.NewJoiner(c.rpcClient, c.config.NodeID, c.raftAddr, c.config.Voter)
		err = joiner.Rejoin(bootstrapCtx, c.logger,
			func() map[string]string {
				return bootstrap.ResolveRemoteNodes(c.config.NodeSelector, c.config.NodeNameToPortMap)
			},
			func() bool { return c.Raft.store.Leader() != "" },
			time.Second, readyPollPeriod)
		if err != nil {
			return fmt.Errorf("could not join raft join list: %w. Weaviate detected this node to have state stored. If the DB is still loading up we will hit this timeout. You can try increasing/setting RAFT_BOOTSTRAP_TIMEOUT env variable to a higher value", err)
		}
	} else {
		bs := bootstrap.NewBootstrapper(
			c.rpcClient,
			c.config.NodeID,
			c.raftAddr,
			c.config.Voter,
			c.config.NodeSelector,
			c.Raft.Ready,
			// wiped-joiner catch-up barrier; no-op for non-wiped nodes.
			c.Raft.store.SetJoinBarrier,
			// a wiped joiner is "ready" pre-join; keep joining until the barrier lands.
			c.Raft.store.NeedsJoinBarrier,
		)
		if err := bs.Do(
			bootstrapCtx,
			c.config.NodeNameToPortMap,
			c.logger,
			c.closeBootstrapper); err != nil {
			return fmt.Errorf("bootstrap: %w", err)
		}
	}

	if err := c.WaitUntilDBRestored(ctx, readyPollPeriod, c.closeWaitForDB); err != nil {
		return fmt.Errorf("restore database: %w", err)
	}

	engineCtx, engineCancel := context.WithCancel(ctx)
	c.cancelReplicationEngine = engineCancel
	c.engineDone = make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(c.engineDone)
		c.onFSMCaughtUp(engineCtx)
	}, c.logger)

	if c.opCleaner != nil {
		cleanerCtx, cleanerCancel := context.WithCancel(ctx)
		c.cancelOpCleaner = cleanerCancel
		enterrors.GoWrapper(func() {
			if err := c.opCleaner.Run(cleanerCtx); err != nil && !errors.Is(err, context.Canceled) {
				c.logger.Errorf("replication cleanup loop stopped: %v", err)
			}
		}, c.logger)
	}

	if c.rebalancePlanner != nil {
		plannerCtx, plannerCancel := context.WithCancel(ctx)
		c.cancelRebalancePlanner = plannerCancel
		enterrors.GoWrapper(func() {
			if err := c.rebalancePlanner.Run(plannerCtx); err != nil && !errors.Is(err, context.Canceled) {
				c.logger.Errorf("rebalance planner loop stopped: %v", err)
			}
		}, c.logger)
	}

	// The proposer loop runs on every node. On a follower, or on a node with
	// no raft auth secret, each tick returns at maybeRaiseAuthLevel's first
	// check.
	authCtx, authCancel := context.WithCancel(ctx)
	c.cancelAuthProposer = authCancel
	enterrors.GoWrapper(func() {
		c.Raft.store.runAuthProposer(authCtx, raftAuthProposeInterval)
	}, c.logger)
	return nil
}

// Close closes the raft service and frees all allocated ressources. Internal RAFT store will be closed and if
// leadership is assumed it will be transferred to another node. gRPC server and clients will also be closed.
func (c *Service) Close(ctx context.Context) error {
	enterrors.GoWrapper(func() {
		c.closeBootstrapper <- struct{}{}
		c.closeWaitForDB <- struct{}{}
		c.closeOnFSMCaughtUp <- struct{}{}
	}, c.logger)

	if c.cancelReplicationEngine != nil {
		c.logger.Info("closing replication engine ...")
		c.cancelReplicationEngine()
		<-c.engineDone
	}

	if c.cancelOpCleaner != nil {
		c.cancelOpCleaner()
	}

	if c.cancelRebalancePlanner != nil {
		c.cancelRebalancePlanner()
	}

	if c.cancelAuthProposer != nil {
		c.cancelAuthProposer()
	}
	// Cancel any in-flight node-reached-state broadcast/drain retry loops.
	if c.Raft != nil && c.Raft.store != nil && c.Raft.store.replicationManager != nil {
		c.Raft.store.replicationManager.Close()
	}

	c.logger.Info("closing raft FSM store ...")
	if err := c.Raft.Close(ctx); err != nil {
		return err
	}

	c.logger.Info("closing raft-rpc client ...")
	c.rpcClient.Close()

	c.logger.Info("closing raft-rpc server ...")
	c.rpcServer.Close()
	return nil
}

// SetDistributedTaskSchedulerNotifier shadows the method on the embedded Raft.
// When a planner exists and notifier is non-nil, each wake from the
// distributed task FSM goes to both notifier and the planner. The planner is
// thereby woken by every distributed task apply that wakes the scheduler, in
// every namespace. A nil notifier is not wrapped, so it disables wakes as it
// does on Raft.
func (c *Service) SetDistributedTaskSchedulerNotifier(notifier distributedtask.SchedulerNotifier) {
	if c.rebalancePlanner == nil || notifier == nil {
		c.Raft.SetDistributedTaskSchedulerNotifier(notifier)
		return
	}
	c.Raft.SetDistributedTaskSchedulerNotifier(plannerWakingNotifier{
		scheduler: notifier,
		planner:   c.rebalancePlanner,
	})
}

// plannerWakingNotifier's Wake never blocks: both targets drop a wake while
// one is already pending.
type plannerWakingNotifier struct {
	scheduler distributedtask.SchedulerNotifier
	planner   RebalancePlanner
}

func (n plannerWakingNotifier) Wake() {
	n.scheduler.Wake()
	n.planner.Wake()
}

// Ready returns or not whether the node is ready to accept requests.
func (c *Service) Ready() bool {
	return c.Raft.Ready()
}

// LeaderWithID is used to return the current leader address and ID of the cluster.
// It may return empty strings if there is no current leader or the leader is unknown.
func (c *Service) LeaderWithID() (string, string) {
	return c.Raft.LeaderWithID()
}

func (c *Service) StorageCandidates() []string {
	return c.Raft.StorageCandidates()
}
