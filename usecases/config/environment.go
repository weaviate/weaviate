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

package config

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	dbhelpers "github.com/weaviate/weaviate/adapters/repos/db/helpers"
	entcfg "github.com/weaviate/weaviate/entities/config"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/shutdownreport"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config/parser"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/license"
	shardingcfg "github.com/weaviate/weaviate/usecases/sharding/config"
)

const (
	DefaultRaftPort         = 8300
	DefaultRaftInternalPort = 8301
	DefaultRaftGRPCMaxSize  = 1024 * 1024 * 1024
	// DefaultRaftBootstrapTimeout is the time raft will wait to bootstrap or rejoin the cluster on a restart. We set it
	// to 600 because if we're loading a large DB we need to wait for it to load before being able to join the cluster
	// on a single node cluster.
	DefaultRaftBootstrapTimeout         = 600
	DefaultRaftBootstrapExpect          = 1
	DefaultRaftDir                      = "raft"
	DefaultHNSWAcornFilterRatio         = 0.4
	DefaultPostingEdgeBlockHeal         = true // POSTINGEDGE_BLOCK_HEAL: posting-edge indexes heal by blocks
	DefaultPostingEdgeHealWorkers       = 8    // POSTINGEDGE_HEAL_WORKERS: the goroutines of an index that heal
	DefaultBM25FilterTombMergeGateRatio = 1.0

	DefaultRuntimeOverridesLoadInterval = 2 * time.Minute

	DefaultDistributedTasksSchedulerTickInterval = time.Minute
	DefaultDistributedTasksCompletedTaskTTL      = 5 * 24 * time.Hour
	// The interval caps are operational sanity bounds on fat-fingered
	// overrides (a multi-year tick or TTL disables its subsystem in all but
	// name). They also sit far below the ~292-year point where the
	// int-to-duration multiply would overflow negative — a negative tick
	// interval panics time.NewTicker after boot, and a negative TTL silently
	// expires every completed task record.
	maxDistributedTasksSchedulerTickIntervalSeconds = 7 * 24 * 60 * 60 // 7 days
	maxDistributedTasksCompletedTaskTTLHours        = 10 * 365 * 24    // 10 years
	// DefaultDropVectorReconcileInterval paces the drop-vector marker
	// reconciliation loop; a safety net, so infrequent by default.
	DefaultDropVectorReconcileInterval = 15 * time.Minute
	// maxDropVectorReconcileIntervalSeconds caps the override at 7 days.
	maxDropVectorReconcileIntervalSeconds = 7 * 24 * 60 * 60
	DefaultReindexConcurrency             = 2

	DefaultReplicationEngineMaxWorkers        = 10
	DefaultReplicationEngineFileCopyWorkers   = 10
	DefaultReplicationEngineFileCopyChunkSize = 1 * 1024 * 1024 // 1 MB

	DefaultMaxShardingCount = shardingcfg.MaxDesiredCount

	DefaultHaltForTransferTimeout = time.Hour

	DefaultTrackVectorDimensionsInterval = 5 * time.Minute

	DefaultNamespaceCleanupInterval = 30 * time.Second
	DefaultSuspendReconcileInterval = 30 * time.Second

	DefaultReplicaMovementCleanupMaxAge   = 168 * time.Hour
	DefaultReplicaMovementCleanupInterval = time.Hour

	// Interval bounds; 0 stays the explicit disable sentinel. Below the floor a
	// sweep hammers the leader with full-FSM scans; above the ceiling it
	// silently never runs. Both are misconfigurations, not preferences.
	MinReplicaMovementCleanupInterval = time.Minute
	MaxReplicaMovementCleanupInterval = 168 * time.Hour
)

// FromEnv takes a *Config as it will respect initial config that has been
// provided by other means (e.g. a config file) and will only extend those that
// are set
func FromEnv(config *Config) error {
	if entcfg.Enabled(os.Getenv("PROMETHEUS_MONITORING_ENABLED")) {
		config.Monitoring.Enabled = true
		config.Monitoring.Tool = "prometheus"
		config.Monitoring.Port = 2112
		config.Monitoring.MetricsNamespace = "" // to support backward compabitlity. Metric names won't have prefix by default.

		if entcfg.Enabled(os.Getenv("PROMETHEUS_MONITORING_GROUP_CLASSES")) ||
			entcfg.Enabled(os.Getenv("PROMETHEUS_MONITORING_GROUP")) {
			// The variable was renamed with v1.20. Prior to v1.20 the recommended
			// way to do MT was using classes. This lead to a lot of metrics which
			// could be grouped with this variable. With v1.20 we introduced native
			// multi-tenancy. Now all you need is a single class, but you would
			// still get one set of metrics per shard. To prevent this, you still
			// want to group. The new name reflects that it's just about grouping,
			// not about classes or shards.
			config.Monitoring.Group = true
		}

		if val := strings.TrimSpace(os.Getenv("PROMETHEUS_MONITORING_METRIC_NAMESPACE")); val != "" {
			config.Monitoring.MetricsNamespace = val
		}

		if entcfg.Enabled(os.Getenv("PROMETHEUS_MONITOR_CRITICAL_BUCKETS_ONLY")) {
			config.Monitoring.MonitorCriticalBucketsOnly = true
		}
	}

	if entcfg.Enabled(os.Getenv("TRACK_VECTOR_DIMENSIONS")) {
		config.TrackVectorDimensions = true
	}

	timeout := 30 * time.Second
	opt := os.Getenv("MINIMUM_INTERNAL_TIMEOUT")
	if opt != "" {
		if parsed, err := time.ParseDuration(opt); err == nil {
			timeout = parsed
		} else {
			return fmt.Errorf("parse MINIMUM_INTERNAL_TIMEOUT as duration: %w", err)
		}
	}

	config.MinimumInternalTimeout = timeout

	if v := os.Getenv("TRACK_VECTOR_DIMENSIONS_INTERVAL"); v != "" {
		interval, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse TRACK_VECTOR_DIMENSIONS_INTERVAL as duration: %w", err)
		}
		config.TrackVectorDimensionsInterval = interval
	} else {
		config.TrackVectorDimensionsInterval = DefaultTrackVectorDimensionsInterval
	}

	if entcfg.Enabled(os.Getenv("REINDEX_VECTOR_DIMENSIONS_AT_STARTUP")) {
		config.ReindexVectorDimensionsAtStartup = true
	}

	if entcfg.Enabled(os.Getenv("REINDEX_VECTOR_DIMENSIONS_TO_ROARINGSET_AT_STARTUP")) {
		config.ReindexVectorDimensionsToRoaringsetAtStartup = true
	}

	if entcfg.Enabled(os.Getenv("DISABLE_LAZY_LOAD_SHARDS")) {
		logrus.Warn("DISABLE_LAZY_LOAD_SHARDS is deprecated and will be removed in a future version. Use LAZY_LOAD_SHARD_COUNT_THRESHOLD instead to configure dynamic lazy load shards if needed, otherwise weaviate will decide based on the shard count and size thresholds.")
		v := false
		config.EnableLazyLoadShards = &v
	}

	// Lazy load shard count threshold for auto-detection
	// Determines at what shard count auto-detection enables lazy loading
	if v := os.Getenv("LAZY_LOAD_SHARD_COUNT_THRESHOLD"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse LAZY_LOAD_SHARD_COUNT_THRESHOLD as int: %w", err)
		}
		if asInt < 0 {
			return fmt.Errorf("LAZY_LOAD_SHARD_COUNT_THRESHOLD must be >= 0")
		}
		config.LazyLoadShardCountThreshold = asInt
		if config.LazyLoadShardCountThreshold == 0 {
			v := true
			config.EnableLazyLoadShards = &v
		}
	} else {
		config.LazyLoadShardCountThreshold = DefaultLazyLoadShardCountThreshold
	}

	// Written only when the variable is set, so a value from the config file
	// survives.
	if v := os.Getenv("LAZY_LOAD_SHARD_WARMUP_MIN_OBJECTS"); v != "" {
		asInt, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("parse LAZY_LOAD_SHARD_WARMUP_MIN_OBJECTS as int: %w", err)
		}
		config.LazyLoadShardWarmupMinObjects = asInt
	}
	// Eager loading ignores the knob entirely, so warning there would describe a
	// state no collection on this node is in. Auto-detection is resolved per
	// collection later, so a nil setting still warns.
	if minObjects := config.LazyLoadShardWarmupMinObjects; minObjects != 0 &&
		(config.EnableLazyLoadShards == nil || *config.EnableLazyLoadShards) {
		left := fmt.Sprintf("only shards holding more than %d objects are warmed up", minObjects)
		if minObjects < 0 {
			left = "no shard is warmed up"
		}
		logrus.Warnf("LAZY_LOAD_SHARD_WARMUP_MIN_OBJECTS is %d, so on a collection using lazy loading %s. "+
			"A HOT tenant left out stays unloaded until first access. "+
			"While it is unloaded the TTL sweep keeps its expired objects, async replication leaves a "+
			"stale replica unrepaired, and MAXIMUM_ALLOWED_OBJECTS_COUNT stops counting it, so this "+
			"node admits writes past its cap.",
			minObjects, left)
	}

	config.IdleShardCollector = NewIdleShardCollector()

	// Lazy load shard size threshold for auto-detection (in GB)
	// Determines at what total shard size auto-detection enables lazy loading
	if v := os.Getenv("LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB"); v != "" {
		asFloat, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("parse LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB as float: %w", err)
		}
		if asFloat < 0 {
			return fmt.Errorf("LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB must be >= 0")
		}
		config.LazyLoadShardSizeThresholdGB = asFloat
	} else {
		config.LazyLoadShardSizeThresholdGB = DefaultLazyLoadShardSizeThresholdGB
	}

	if entcfg.Enabled(os.Getenv("FORCE_FULL_REPLICAS_SEARCH")) {
		config.ForceFullReplicasSearch = true
	}

	err := parsePositiveDuration(
		"HALT_FOR_TRANSFER_TIMEOUT",
		func(val time.Duration) { config.HaltForTransferTimeout = val },
		DefaultHaltForTransferTimeout,
	)
	if err != nil {
		return err
	}

	if err := parseNonNegativeDuration("SHUTDOWN_HEARTBEAT_AFTER",
		func(val time.Duration) { config.ShutdownLog.HeartbeatAfter = val },
		shutdownreport.DefaultHeartbeatAfter,
	); err != nil {
		return err
	}
	// A typo such as 1ms for 1m would log a heartbeat line every millisecond.
	if err := parseDurationVerify("SHUTDOWN_HEARTBEAT_INTERVAL",
		func(val time.Duration) { config.ShutdownLog.HeartbeatInterval = val },
		shutdownreport.DefaultHeartbeatInterval,
		func(d time.Duration) error {
			if d < time.Second {
				return fmt.Errorf("SHUTDOWN_HEARTBEAT_INTERVAL must be a duration of at least 1s. Got: %v", d)
			}
			return nil
		},
	); err != nil {
		return err
	}
	thresholds := shutdownreport.DefaultThresholds()
	if err := parsePositiveDuration("SHUTDOWN_SLOW_LOG_CLIENT_DRAIN_THRESHOLD",
		func(val time.Duration) { config.ShutdownLog.Thresholds.ClientDrain = val },
		thresholds.ClientDrain,
	); err != nil {
		return err
	}
	if err := parsePositiveDuration("SHUTDOWN_SLOW_LOG_INTERNAL_CLOSE_THRESHOLD",
		func(val time.Duration) { config.ShutdownLog.Thresholds.InternalClose = val },
		thresholds.InternalClose,
	); err != nil {
		return err
	}
	if err := parsePositiveDuration("SHUTDOWN_SLOW_LOG_DB_THRESHOLD",
		func(val time.Duration) { config.ShutdownLog.Thresholds.DB = val },
		thresholds.DB,
	); err != nil {
		return err
	}
	if err := parsePositiveDuration("SHUTDOWN_SLOW_LOG_TOTAL_THRESHOLD",
		func(val time.Duration) { config.ShutdownLog.Thresholds.Total = val },
		thresholds.Total,
	); err != nil {
		return err
	}

	// Recount all property lengths at startup to support accurate BM25 scoring
	if entcfg.Enabled(os.Getenv("RECOUNT_PROPERTIES_AT_STARTUP")) {
		config.RecountPropertiesAtStartup = true
	}

	if entcfg.Enabled(os.Getenv("REINDEX_SET_TO_ROARINGSET_AT_STARTUP")) {
		config.ReindexSetToRoaringsetAtStartup = true
	}

	if entcfg.Enabled(os.Getenv("INDEX_MISSING_TEXT_FILTERABLE_AT_STARTUP")) {
		config.IndexMissingTextFilterableAtStartup = true
	}

	{
		if err := parser.ParseDynamicFloatWithValidation("OBJECTS_TTL_CONCURRENCY_FACTOR",
			DefaultObjectsTTLConcurrencyFactor,
			parser.ValidateFloatGreaterThan0,
			func(val *configRuntime.DynamicValue[float64]) { config.ObjectsTTLConcurrencyFactor = val }); err != nil {
			return err
		}

		if err := parser.ParseDynamicIntWithValidation("OBJECTS_TTL_BATCH_SIZE",
			DefaultObjectsTTLBatchSize,
			parser.ValidateIntGreaterThanEqual0,
			func(val *configRuntime.DynamicValue[int]) { config.ObjectsTTLBatchSize = val }); err != nil {
			return err
		}

		if err := parser.ParseDynamicIntWithValidation("OBJECTS_TTL_PAUSE_EVERY_NO_BATCHES",
			DefaultObjectsTTLPauseEveryNoBatches,
			parser.ValidateIntGreaterThanEqual0,
			func(val *configRuntime.DynamicValue[int]) { config.ObjectsTTLPauseEveryNoBatches = val }); err != nil {
			return err
		}

		if err := parser.ParseDynamicDurationWithValidation("OBJECTS_TTL_PAUSE_DURATION",
			DefaultObjectsTTLPauseDuration,
			parser.ValidateDurationGreaterThanEqual0,
			func(val *configRuntime.DynamicValue[time.Duration]) { config.ObjectsTTLPauseDuration = val }); err != nil {
			return err
		}

		if err := parser.ParseDynamicStringWithValidation("OBJECTS_TTL_DELETE_SCHEDULE",
			DefaultObjectsTTLDeleteSchedule,
			parser.ValidateGocronSchedule,
			func(val *configRuntime.DynamicValue[string]) { config.ObjectsTTLDeleteSchedule = val }); err != nil {
			return err
		}
	}

	if err := parser.ParseDynamicIntWithValidation("EXPORT_PARALLELISM",
		DefaultExportParallelism,
		parser.ValidateIntGreaterThanEqual0,
		func(val *configRuntime.DynamicValue[int]) { config.ExportParallelism = val }); err != nil {
		return err
	}

	cptParser := newCollectionPropsTenantsParser()

	// variable expects string in format:
	// "Class1:property11,property12;Class2:property21,property22"
	if v := os.Getenv("REINDEX_INDEXES_AT_STARTUP"); v != "" {
		cpts, err := cptParser.parse(v)
		if err != nil {
			return fmt.Errorf("parse REINDEX_INDEXES_AT_STARTUP as class with props: %w", err)
		}

		asClassesWithProps := make(map[string][]string, len(cpts))
		for _, cpt := range cpts {
			// A reindex matches a property by name, so "*" would match none.
			if slices.Contains(cpt.Props, AllProperties) {
				return fmt.Errorf("REINDEX_INDEXES_AT_STARTUP takes no %q, and %q uses one: "+
					"name the properties to reindex", AllProperties, cpt.Collection)
			}
			asClassesWithProps[cpt.Collection] = cpt.Props
		}
		config.ReindexIndexesAtStartup = asClassesWithProps
	}

	if v := os.Getenv("PROMETHEUS_MONITORING_PORT"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse PROMETHEUS_MONITORING_PORT as int: %w", err)
		}

		config.Monitoring.Port = asInt
	}

	if v := os.Getenv("GO_PROFILING_PORT"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse GO_PROFILING_PORT as int: %w", err)
		}

		config.Profiling.Port = asInt
	}

	if entcfg.Enabled(os.Getenv("AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED")) {
		config.Authentication.AnonymousAccess.Enabled = true
	}

	if entcfg.Enabled(os.Getenv("AUTHENTICATION_OIDC_ENABLED")) {
		config.Authentication.OIDC.Enabled = true
		var (
			skipClientCheck      bool
			issuer               string
			clientID             string
			scopes               []string
			userClaim            string
			groupsClaim          string
			namespaceClaim       string
			globalPrincipalClaim string
			certificate          string
			jwksUrl              string
		)

		if entcfg.Enabled(os.Getenv("AUTHENTICATION_OIDC_SKIP_CLIENT_ID_CHECK")) {
			skipClientCheck = true
		}

		var skipTLSVerify bool
		if entcfg.Enabled(os.Getenv("AUTHENTICATION_OIDC_INSECURE_SKIP_TLS_VERIFY")) {
			skipTLSVerify = true
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_ISSUER"); v != "" {
			issuer = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_CLIENT_ID"); v != "" {
			clientID = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_SCOPES"); v != "" {
			scopes = strings.Split(v, ",")
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_USERNAME_CLAIM"); v != "" {
			userClaim = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_GROUPS_CLAIM"); v != "" {
			groupsClaim = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_NAMESPACE_CLAIM"); v != "" {
			namespaceClaim = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_GLOBAL_PRINCIPAL_CLAIM"); v != "" {
			globalPrincipalClaim = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_CERTIFICATE"); v != "" {
			certificate = v
		}

		if v := os.Getenv("AUTHENTICATION_OIDC_JWKS_URL"); v != "" {
			jwksUrl = v
		}

		config.Authentication.OIDC.SkipClientIDCheck = configRuntime.NewDynamicValue(skipClientCheck)
		config.Authentication.OIDC.Issuer = configRuntime.NewDynamicValue(issuer)
		config.Authentication.OIDC.ClientID = configRuntime.NewDynamicValue(clientID)
		config.Authentication.OIDC.Scopes = configRuntime.NewDynamicValue(scopes)
		config.Authentication.OIDC.UsernameClaim = configRuntime.NewDynamicValue(userClaim)
		config.Authentication.OIDC.GroupsClaim = configRuntime.NewDynamicValue(groupsClaim)
		config.Authentication.OIDC.NamespaceClaim = configRuntime.NewDynamicValue(namespaceClaim)
		config.Authentication.OIDC.GlobalPrincipalClaim = configRuntime.NewDynamicValue(globalPrincipalClaim)
		config.Authentication.OIDC.Certificate = configRuntime.NewDynamicValue(certificate)
		config.Authentication.OIDC.JWKSUrl = configRuntime.NewDynamicValue(jwksUrl)
		config.Authentication.OIDC.SkipTLSVerify = configRuntime.NewDynamicValue(skipTLSVerify)
	}

	if entcfg.Enabled(os.Getenv("AUTHENTICATION_DB_USERS_ENABLED")) {
		config.Authentication.DBUsers.Enabled = true
	}

	if entcfg.Enabled(os.Getenv("AUTHENTICATION_APIKEY_ENABLED")) {
		config.Authentication.APIKey.Enabled = true

		if rawKeys, ok := os.LookupEnv("AUTHENTICATION_APIKEY_ALLOWED_KEYS"); ok {
			keys := strings.Split(rawKeys, ",")
			config.Authentication.APIKey.AllowedKeys = keys
		}

		if rawUsers, ok := os.LookupEnv("AUTHENTICATION_APIKEY_USERS"); ok {
			users := strings.Split(rawUsers, ",")
			config.Authentication.APIKey.Users = users
		}

	}

	if entcfg.Enabled(os.Getenv("AUTHORIZATION_ADMINLIST_ENABLED")) {
		config.Authorization.AdminList.Enabled = true

		usersString, ok := os.LookupEnv("AUTHORIZATION_ADMINLIST_USERS")
		if ok {
			config.Authorization.AdminList.Users = strings.Split(usersString, ",")
		}

		roUsersString, ok := os.LookupEnv("AUTHORIZATION_ADMINLIST_READONLY_USERS")
		if ok {
			config.Authorization.AdminList.ReadOnlyUsers = strings.Split(roUsersString, ",")
		}

		groupsString, ok := os.LookupEnv("AUTHORIZATION_ADMINLIST_GROUPS")
		if ok {
			config.Authorization.AdminList.Groups = strings.Split(groupsString, ",")
		}

		roGroupsString, ok := os.LookupEnv("AUTHORIZATION_ADMINLIST_READONLY_GROUPS")
		if ok {
			config.Authorization.AdminList.ReadOnlyGroups = strings.Split(roGroupsString, ",")
		}
	}

	if entcfg.Enabled(os.Getenv("AUTHORIZATION_ENABLE_RBAC")) || entcfg.Enabled(os.Getenv("AUTHORIZATION_RBAC_ENABLED")) {
		config.Authorization.Rbac.Enabled = true

		if entcfg.Enabled(os.Getenv("AUTHORIZATION_RBAC_IP_IN_AUDIT_LOG_DISABLED")) {
			config.Authorization.Rbac.IpInAuditDisabled = true
		}

		adminsString, ok := os.LookupEnv("AUTHORIZATION_RBAC_ROOT_USERS")
		if ok {
			config.Authorization.Rbac.RootUsers = strings.Split(adminsString, ",")
		} else {
			adminsString, ok := os.LookupEnv("AUTHORIZATION_ADMIN_USERS")
			if ok {
				config.Authorization.Rbac.RootUsers = strings.Split(adminsString, ",")
			}
		}

		groupString, ok := os.LookupEnv("AUTHORIZATION_RBAC_ROOT_GROUPS")
		if ok {
			config.Authorization.Rbac.RootGroups = strings.Split(groupString, ",")
		}

		viewerGroupString, ok := os.LookupEnv("AUTHORIZATION_RBAC_READONLY_GROUPS")
		if ok {
			config.Authorization.Rbac.ReadOnlyGroups = strings.Split(viewerGroupString, ",")
		} else {
			// delete this after 1.30.11 + 1.31.3 is the minimum version in WCD
			viewerGroupString, ok := os.LookupEnv("EXPERIMENTAL_AUTHORIZATION_RBAC_READONLY_ROOT_GROUPS")
			if ok {
				config.Authorization.Rbac.ReadOnlyGroups = strings.Split(viewerGroupString, ",")
			}
		}

		readOnlyUsersString, ok := os.LookupEnv("EXPERIMENTAL_AUTHORIZATION_RBAC_READONLY_USERS")
		if ok {
			config.Authorization.Rbac.ViewerUsers = strings.Split(readOnlyUsersString, ",")
		}

		adminUsersString, ok := os.LookupEnv("EXPERIMENTAL_AUTHORIZATION_RBAC_ADMIN_USERS")
		if ok {
			config.Authorization.Rbac.AdminUsers = strings.Split(adminUsersString, ",")
		}
	}

	config.Profiling.Disabled = entcfg.Enabled(os.Getenv("GO_PROFILING_DISABLE"))
	// Env var wins when set; otherwise keep any value from the config file and
	// default to false (debug surface closed) only when nothing set it.
	if v, ok := os.LookupEnv("DEBUG_ENDPOINTS_ENABLED"); ok {
		config.Profiling.DebugEndpointsEnabled = configRuntime.NewDynamicValue(entcfg.Enabled(v))
	} else if config.Profiling.DebugEndpointsEnabled == nil {
		config.Profiling.DebugEndpointsEnabled = configRuntime.NewDynamicValue(false)
	}

	if !config.Authentication.AnyAuthMethodSelected() {
		config.Authentication = DefaultAuthentication
	}

	// pread is the default, mmap is opt-in
	if os.Getenv("PERSISTENCE_LSM_ACCESS_STRATEGY") != "mmap" {
		config.AvoidMmap = true
	}

	lsmMaxSegmentSize := configRuntime.ByteSize(DefaultPersistenceLSMMaxSegmentSize)
	if config.Persistence.LSMMaxSegmentSize != nil {
		lsmMaxSegmentSize = config.Persistence.LSMMaxSegmentSize.Get()
	}
	if err := parser.ParseDynamicByteSizeWithValidation("PERSISTENCE_LSM_MAX_SEGMENT_SIZE",
		lsmMaxSegmentSize,
		parser.ValidateByteSizeGreaterThanEqual0,
		func(val *configRuntime.DynamicValue[configRuntime.ByteSize]) {
			config.Persistence.LSMMaxSegmentSize = val
		}); err != nil {
		return err
	}

	if err := parseNonNegativeInt(
		"PERSISTENCE_LSM_SEGMENTS_CLEANUP_INTERVAL_HOURS",
		func(hours int) { config.Persistence.LSMSegmentsCleanupIntervalSeconds = hours * 3600 },
		DefaultPersistenceLSMSegmentsCleanupIntervalSeconds,
	); err != nil {
		return err
	}

	if entcfg.Enabled(os.Getenv("PERSISTENCE_LSM_SEPARATE_OBJECTS_COMPACTIONS")) {
		config.Persistence.LSMSeparateObjectsCompactions = true
	}

	if entcfg.Enabled(os.Getenv("PERSISTENCE_LSM_ENABLE_SEGMENTS_CHECKSUM_VALIDATION")) {
		config.Persistence.LSMEnableSegmentsChecksumValidation = true
	}

	if entcfg.Enabled(os.Getenv("PERSISTENCE_LSM_SKIP_WRITE_CLASSNAME_ENABLED")) {
		config.Persistence.LSMSkipWriteClassNameEnabled = true
	}

	if v := os.Getenv("PERSISTENCE_MIN_MMAP_SIZE"); v != "" {
		parsed, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("parse PERSISTENCE_MIN_MMAP_SIZE: %w", err)
		}

		config.Persistence.MinMMapSize = parsed
	} else {
		config.Persistence.MinMMapSize = DefaultPersistenceMinMMapSize
	}

	if entcfg.Enabled(os.Getenv("PERSISTENCE_LAZY_SEGMENTS_DISABLED")) {
		config.Persistence.LazySegmentsDisabled = true
	}

	if entcfg.Enabled(os.Getenv("PERSISTENCE_SEGMENT_INFO_FROM_FILE_DISABLED")) {
		config.Persistence.SegmentInfoIntoFileNameEnabled = false
	} else {
		config.Persistence.SegmentInfoIntoFileNameEnabled = true
	}

	if entcfg.Enabled(os.Getenv("PERSISTENCE_WRITE_METADATA_FILES_ENABLED")) {
		config.Persistence.WriteMetadataFilesEnabled = true
	} else {
		config.Persistence.WriteMetadataFilesEnabled = false
	}

	if v := os.Getenv("PERSISTENCE_MAX_REUSE_WAL_SIZE"); v != "" {
		parsed, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("parse PERSISTENCE_MAX_REUSE_WAL_SIZE: %w", err)
		}

		config.Persistence.MaxReuseWalSize = parsed
	} else {
		config.Persistence.MaxReuseWalSize = DefaultPersistenceMaxReuseWalSize
	}

	if err := parseInt(
		"PERSISTENCE_LSM_CYCLEMANAGER_ROUTINES_FACTOR",
		func(factor int) { config.Persistence.LSMCycleManagerRoutinesFactor = factor },
		DefaultPersistenceLSMCycleManagerRoutinesFactor,
	); err != nil {
		return err
	}

	if v := os.Getenv("PERSISTENCE_HNSW_MAX_LOG_SIZE"); v != "" {
		parsed, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("parse PERSISTENCE_HNSW_MAX_LOG_SIZE: %w", err)
		}

		config.Persistence.HNSWMaxLogSize = parsed
	} else {
		config.Persistence.HNSWMaxLogSize = DefaultPersistenceHNSWMaxLogSize
	}

	// ---- HNSW snapshots ----
	//
	// These variables were meaningful back when HNSW snapshots were an
	// optional add-on layered on top of the commit log. In the compactv2
	// world the compactor owns the full on-disk lifecycle — snapshots are
	// first-class, not an optional speedup — and there is no safe or useful
	// interpretation for "disable snapshots" or for the interval / delta
	// thresholds that used to throttle their creation.
	//
	// The environment variables are still recognized so existing deployments
	// parse without error. If any is set we emit a one-line warning so the
	// operator is not silently misled into thinking their setting has an
	// effect. Unset means no warning. See RFC / commit message for context.
	for _, envVar := range []string{
		"PERSISTENCE_HNSW_DISABLE_SNAPSHOTS",
		"PERSISTENCE_HNSW_SNAPSHOT_INTERVAL_SECONDS",
		"PERSISTENCE_HNSW_SNAPSHOT_ON_STARTUP",
		"PERSISTENCE_HNSW_SNAPSHOT_MIN_DELTA_COMMITLOGS_NUMBER",
		"PERSISTENCE_HNSW_SNAPSHOT_MIN_DELTA_COMMITLOGS_SIZE_PERCENTAGE",
	} {
		if _, set := os.LookupEnv(envVar); set {
			logrus.Warnf("%s is set but is a no-op as of 1.39.0: HNSW snapshots are always created and managed automatically; this variable has no effect and will be removed in a future version", envVar)
		}
	}
	// ---- HNSW snapshots ----

	defaultQuantization := ""
	if v := os.Getenv("DEFAULT_QUANTIZATION"); v != "" {
		// Trim/lowercase for symmetry with ALLOWED_COMPRESSION_TYPES.
		defaultQuantization = strings.ToLower(strings.TrimSpace(v))
	}
	config.DefaultQuantization = configRuntime.NewDynamicValue(defaultQuantization)

	defaultVectorIndexType := ""
	if v := os.Getenv("DEFAULT_VECTOR_INDEX"); v != "" {
		// Trim/lowercase for symmetry with ALLOWED_VECTOR_INDEX_TYPES.
		defaultVectorIndexType = strings.ToLower(strings.TrimSpace(v))
	}
	defaultVectorIndexWithValidation, err := configRuntime.NewDynamicValueWithValidation(
		defaultVectorIndexType, NewDefaultVectorIndexValidator())
	if err != nil {
		return err
	}
	config.DefaultVectorIndexType = defaultVectorIndexWithValidation

	defaultShardingCount := 0
	if err := parseNonNegativeInt(
		"DEFAULT_SHARDING_COUNT",
		func(v int) { defaultShardingCount = v },
		0,
	); err != nil {
		return err
	}
	// Validates the startup value and, via SetValue, runtime overrides.
	defaultShardingCountDV, err := configRuntime.NewDynamicValueWithValidation(defaultShardingCount, func(v int) error {
		if v < 0 || v > DefaultMaxShardingCount {
			return fmt.Errorf("DEFAULT_SHARDING_COUNT must be between 0 and %d, got %d", DefaultMaxShardingCount, v)
		}
		return nil
	})
	if err != nil {
		return err
	}
	config.DefaultShardingCount = defaultShardingCountDV

	if v := strings.TrimSpace(os.Getenv(indexRangeableInMemoryEnv)); v != "" {
		props, err := parseIndexRangeableInMemory(cptParser, v)
		if err != nil {
			return err
		}
		config.Persistence.IndexRangeableInMemoryProps = props
	}

	if v := strings.TrimSpace(os.Getenv(indexFilterableMMapEnv)); v != "" {
		props, err := parseIndexCollectionProps(cptParser, indexFilterableMMapEnv, v)
		if err != nil {
			return err
		}
		config.Persistence.IndexFilterableMMapProps = props
	}

	if err := parseInt(
		"HNSW_VISITED_LIST_POOL_MAX_SIZE",
		func(size int) { config.HNSWVisitedListPoolMaxSize = size },
		DefaultHNSWVisitedListPoolSize,
	); err != nil {
		return err
	}

	if err := parseNonNegativeInt(
		"HNSW_FLAT_SEARCH_CONCURRENCY",
		func(val int) { config.HNSWFlatSearchConcurrency = val },
		DefaultHNSWFlatSearchConcurrency,
	); err != nil {
		return err
	}

	if err := parsePercentage(
		"HNSW_ACORN_FILTER_RATIO",
		func(val float64) { config.HNSWAcornFilterRatio = val },
		DefaultHNSWAcornFilterRatio,
	); err != nil {
		return err
	}

	if err := parseBoolOn(
		"POSTINGEDGE_BLOCK_HEAL",
		func(val bool) { config.PostingEdgeBlockHeal = val },
		DefaultPostingEdgeBlockHeal,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"POSTINGEDGE_HEAL_WORKERS",
		func(val int) { config.PostingEdgeHealWorkers = val },
		DefaultPostingEdgeHealWorkers,
	); err != nil {
		return err
	}

	// One validator for both the startup value and, via NewDynamicValueWithValidation,
	// runtime config updates — SetValue rejects an invalid new value instead of
	// silently applying it.
	bm25GateValidate := func(val float64) error {
		if math.IsNaN(val) || val < 0 {
			return fmt.Errorf("BM25_FILTER_TOMBSTONE_MERGE_GATE_RATIO must be a non-negative float (0 always merges, +Inf disables the fold). Got: %v", val)
		}
		return nil
	}
	bm25GateRatio := DefaultBM25FilterTombMergeGateRatio
	if err := parseFloatVerify(
		"BM25_FILTER_TOMBSTONE_MERGE_GATE_RATIO",
		DefaultBM25FilterTombMergeGateRatio,
		func(val float64) { bm25GateRatio = val },
		func(val float64, _ string) error { return bm25GateValidate(val) },
	); err != nil {
		return err
	}
	bm25GateDV, err := configRuntime.NewDynamicValueWithValidation(bm25GateRatio, bm25GateValidate)
	if err != nil {
		return err
	}
	config.BM25FilterTombMergeGateRatio = bm25GateDV

	if err := parseInt(
		"HNSW_GEO_INDEX_EF",
		func(val int) { config.HNSWGeoIndexEF = val },
		0,
	); err != nil {
		return err
	}

	clusterCfg, err := parseClusterConfig()
	if err != nil {
		return err
	}
	config.Cluster = clusterCfg

	if v := os.Getenv("PERSISTENCE_DATA_PATH"); v != "" {
		config.Persistence.DataPath = v
	} else {
		if config.Persistence.DataPath == "" {
			config.Persistence.DataPath = DefaultPersistenceDataPath
		}
	}

	if err := config.parseMemtableConfig(); err != nil {
		return err
	}

	if v := os.Getenv("ALLOW_HOSTS"); v != "" {
		config.AllowHosts = v
	} else if config.AllowHosts == "" {
		if config.Authentication.AnonymousAccess.Enabled {
			// Only allow requests from localhost in anonymous access mode.
			config.AllowHosts = "localhost,127.0.0.1,::1"
		} else {
			// Allow all hosts on instances with authentication enabled
			// to maximize backwards compatibility.
			config.AllowHosts = "*"
		}
	}

	if err := config.parseCORSConfig(); err != nil {
		return err
	}

	config.parseExportConfig()

	if err := config.parseBackupGCSConfig(); err != nil {
		return err
	}

	if err := config.parseBatchStreamConfig(); err != nil {
		return err
	}

	if v := os.Getenv("ORIGIN"); v != "" {
		config.Origin = v
	}

	if v := os.Getenv("CONTEXTIONARY_URL"); v != "" {
		config.Contextionary.URL = v
	}

	if v := os.Getenv("QUERY_DEFAULTS_LIMIT"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse QUERY_DEFAULTS_LIMIT as int: %w", err)
		}

		config.QueryDefaults.Limit = int64(asInt)
	} else {
		if config.QueryDefaults.Limit == 0 {
			config.QueryDefaults.Limit = DefaultQueryDefaultsLimit
		}
	}

	if v := os.Getenv("BACKUP_MIN_CHUNK_SIZE"); v != "" {
		parsed, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("parse BACKUP_MIN_CHUNK_SIZE: %w", err)
		}

		config.Backup.MinChunkSize = parsed
	} else {
		config.Backup.MinChunkSize = DefaultBackupMinChunkSize
	}

	if v := os.Getenv("BACKUP_CHUNK_TARGET_SIZE"); v != "" {
		parsed, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("parse BACKUP_CHUNK_TARGET_SIZE: %w", err)
		}

		config.Backup.ChunkTargetSize = parsed
	} else {
		config.Backup.ChunkTargetSize = DefaultBackupChunkTargetSize
	}

	if v := os.Getenv("BACKUP_SPLIT_FILE_SIZE"); v != "" {
		parsed, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("parse BACKUP_SPLIT_FILE_SIZE: %w", err)
		}

		config.Backup.SplitFileSize = parsed
	} else {
		config.Backup.SplitFileSize = DefaultBackupSplitFileSize
	}

	if err := parser.ParseDynamicIntWithValidation("BACKUP_MAX_INDIVIDUAL_FILES",
		DefaultBackupMaxIndividualFiles,
		parser.ValidateIntGreaterThan0,
		func(val *configRuntime.DynamicValue[int]) { config.Backup.MaxIndividualFiles = val }); err != nil {
		return err
	}

	if err := parser.ParseDynamicDurationWithValidation("BACKUP_DEDUPE_CONVERGENCE_TIMEOUT",
		DefaultBackupDedupeConvergenceTimeout,
		validateBackupDedupeConvergenceTimeout,
		func(val *configRuntime.DynamicValue[time.Duration]) { config.Backup.DedupeConvergenceTimeout = val }); err != nil {
		return err
	}

	if v, ok := os.LookupEnv("BACKUP_DEDUPE_ENABLED"); ok {
		config.Backup.DedupeEnabled = configRuntime.NewDynamicValue(entcfg.Enabled(v))
	} else if config.Backup.DedupeEnabled == nil {
		config.Backup.DedupeEnabled = configRuntime.NewDynamicValue(false)
	}

	if entcfg.Enabled(os.Getenv("BACKUP_SKIP_ACCESS_CHECK")) {
		config.Backup.SkipAccessCheck = true
	}

	if v := os.Getenv("QUERY_DEFAULTS_LIMIT_GRAPHQL"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse QUERY_DEFAULTS_LIMIT_GRAPHQL as int: %w", err)
		}

		config.QueryDefaults.LimitGraphQL = int64(asInt)
	} else {
		if config.QueryDefaults.LimitGraphQL == 0 {
			config.QueryDefaults.LimitGraphQL = DefaultQueryDefaultsLimitGraphQL
		}
	}

	if v := os.Getenv("QUERY_MAXIMUM_RESULTS"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse QUERY_MAXIMUM_RESULTS as int: %w", err)
		}

		config.QueryMaximumResults = int64(asInt)
	} else {
		config.QueryMaximumResults = DefaultQueryMaximumResults
	}

	// caps for per-request ef and search probe; file values are already set
	maxSearchEF, err := resolveSearchCap("HNSW_MAX_SEARCH_EF", config.HNSWMaxSearchEF, DefaultHNSWMaxSearchEF)
	if err != nil {
		return err
	}
	config.HNSWMaxSearchEF = maxSearchEF
	maxSearchProbe, err := resolveSearchCap("HFRESH_MAX_SEARCH_PROBE", config.HFreshMaxSearchProbe, DefaultHFreshMaxSearchProbe)
	if err != nil {
		return err
	}
	config.HFreshMaxSearchProbe = maxSearchProbe

	if v := os.Getenv("QUERY_HYBRID_MAXIMUM_RESULTS"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse QUERY_HYBRID_MAXIMUM_RESULTS as int: %w", err)
		}
		config.QueryHybridMaximumResults = int64(asInt)
	} else {
		config.QueryHybridMaximumResults = DefaultQueryHybridMaximumResults
	}

	if v := os.Getenv("QUERY_BOOST_DEFAULT_DEPTH"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse QUERY_BOOST_DEFAULT_DEPTH as int: %w", err)
		}
		if asInt <= 0 {
			return fmt.Errorf("QUERY_BOOST_DEFAULT_DEPTH must be a positive integer, got %d", asInt)
		}
		config.QueryBoostDefaultDepth = asInt
	} else {
		config.QueryBoostDefaultDepth = DefaultQueryBoostDepth
	}

	if v := os.Getenv("QUERY_NESTED_CROSS_REFERENCE_LIMIT"); v != "" {
		limit, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("parse QUERY_NESTED_CROSS_REFERENCE_LIMIT as int: %w", err)
		} else if limit <= 0 {
			limit = math.MaxInt
		}
		config.QueryNestedCrossReferenceLimit = limit
	} else {
		config.QueryNestedCrossReferenceLimit = DefaultQueryNestedCrossReferenceLimit
	}

	if err := parsePositiveInt(
		"QUERY_CROSS_REFERENCE_DEPTH_LIMIT",
		func(val int) { config.QueryCrossReferenceDepthLimit = val },
		DefaultQueryCrossReferenceDepthLimit,
	); err != nil {
		return err
	}

	if v := os.Getenv("MAX_IMPORT_GOROUTINES_FACTOR"); v != "" {
		asFloat, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("parse MAX_IMPORT_GOROUTINES_FACTOR as float: %w", err)
		} else if asFloat <= 0 {
			return fmt.Errorf("negative MAX_IMPORT_GOROUTINES_FACTOR factor")
		}

		config.MaxImportGoroutinesFactor = asFloat
	} else {
		config.MaxImportGoroutinesFactor = DefaultMaxImportGoroutinesFactor
	}

	if v := os.Getenv("DEFAULT_VECTORIZER_MODULE"); v != "" {
		logrus.Warnf("DEFAULT_VECTORIZER_MODULE is deprecated and ignored (set to %q). "+
			"Set the vectorizer explicitly on each collection instead.", v)
	}

	if v := os.Getenv("MODULES_CLIENT_TIMEOUT"); v != "" {
		timeout, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse MODULES_CLIENT_TIMEOUT as time.Duration: %w", err)
		}
		config.ModuleHttpClientTimeout = timeout
	} else {
		config.ModuleHttpClientTimeout = 50 * time.Second
	}

	if v := os.Getenv("DEFAULT_VECTOR_DISTANCE_METRIC"); v != "" {
		config.DefaultVectorDistanceMetric = v
	}

	if v := os.Getenv("ENABLE_MODULES"); v != "" {
		config.EnableModules = v
	}

	if entcfg.Enabled(os.Getenv("API_BASED_MODULES_DISABLED")) {
		config.EnableApiBasedModules = false
	} else {
		config.EnableApiBasedModules = true
	}

	autoSchemaEnabled := true
	if v := os.Getenv("AUTOSCHEMA_ENABLED"); v != "" {
		autoSchemaEnabled = !(strings.ToLower(v) == "false")
	}
	config.AutoSchema.Enabled = configRuntime.NewDynamicValue(autoSchemaEnabled)

	config.AutoSchema.DefaultString = schema.DataTypeText.String()
	if v := os.Getenv("AUTOSCHEMA_DEFAULT_STRING"); v != "" {
		config.AutoSchema.DefaultString = v
	}
	config.AutoSchema.DefaultNumber = "number"
	if v := os.Getenv("AUTOSCHEMA_DEFAULT_NUMBER"); v != "" {
		config.AutoSchema.DefaultNumber = v
	}
	config.AutoSchema.DefaultDate = "date"
	if v := os.Getenv("AUTOSCHEMA_DEFAULT_DATE"); v != "" {
		config.AutoSchema.DefaultDate = v
	}

	tenantActivityReadLogLevel := "debug"
	if v := os.Getenv("TENANT_ACTIVITY_READ_LOG_LEVEL"); v != "" {
		tenantActivityReadLogLevel = v
	}
	config.TenantActivityReadLogLevel = configRuntime.NewDynamicValue(tenantActivityReadLogLevel)

	tenantActivityWriteLogLevel := "debug"
	if v := os.Getenv("TENANT_ACTIVITY_WRITE_LOG_LEVEL"); v != "" {
		tenantActivityWriteLogLevel = v
	}
	config.TenantActivityWriteLogLevel = configRuntime.NewDynamicValue(tenantActivityWriteLogLevel)

	ru, err := parseResourceUsageEnvVars()
	if err != nil {
		return err
	}
	config.ResourceUsage = ru

	if v := os.Getenv("GO_BLOCK_PROFILE_RATE"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse GO_BLOCK_PROFILE_RATE as int: %w", err)
		}

		config.Profiling.BlockProfileRate = asInt
	}

	if v := os.Getenv("GO_MUTEX_PROFILE_FRACTION"); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse GO_MUTEX_PROFILE_FRACTION as int: %w", err)
		}

		config.Profiling.MutexProfileFraction = asInt
	}

	if v := os.Getenv("MAXIMUM_CONCURRENT_GET_REQUESTS"); v != "" {
		asInt, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("parse MAXIMUM_CONCURRENT_GET_REQUESTS as int: %w", err)
		}
		config.MaximumConcurrentGetRequests = int(asInt)
	} else {
		config.MaximumConcurrentGetRequests = DefaultMaxConcurrentGetRequests
	}

	if err = parsePositiveInt(
		"MAXIMUM_CONCURRENT_SHARD_LOADS",
		func(val int) { config.MaximumConcurrentShardLoads = val },
		DefaultMaxConcurrentShardLoads,
	); err != nil {
		return err
	}

	if err = parsePositiveInt(
		"MAXIMUM_CONCURRENT_BUCKET_LOADS",
		func(val int) { config.MaximumConcurrentBucketLoads = val },
		DefaultMaxConcurrentBucketLoads,
	); err != nil {
		return err
	}

	// 0 is a valid, documented value here ("auto": 16x/10x GOMAXPROCS), so use
	// the non-negative parser rather than the positive one which rejects 0.
	//
	// The budget is consumed per shard searched on this node. Do not raise it in
	// proportion to local shard count, which weakens the aggregate bound; tune
	// from measured QPS, tail latency, and the admission waiting/shed metrics.
	if err = parseNonNegativeInt(
		"QUERY_ADMISSION_BUDGET",
		func(val int) { config.QueryAdmissionBudget = val },
		0,
	); err != nil {
		return err
	}

	if err = parseNonNegativeInt(
		"QUERY_ADMISSION_MAX_QUEUE",
		func(val int) { config.QueryAdmissionMaxQueue = val },
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"GRPC_MAX_MESSAGE_SIZE",
		func(val int) { config.GRPC.MaxMsgSize = val },
		DefaultGRPCMaxMsgSize,
	); err != nil {
		return err
	}
	if err := parsePositiveInt(
		"GRPC_PORT",
		func(val int) { config.GRPC.Port = val },
		DefaultGRPCPort,
	); err != nil {
		return err
	}
	config.GRPC.CertFile = ""
	if v := os.Getenv("GRPC_CERT_FILE"); v != "" {
		config.GRPC.CertFile = v
	}
	config.GRPC.KeyFile = ""
	if v := os.Getenv("GRPC_KEY_FILE"); v != "" {
		config.GRPC.KeyFile = v
	}
	if config.GRPC.GrpcWebEnabled == nil {
		config.GRPC.GrpcWebEnabled = configRuntime.NewDynamicValue(true)
	}

	if err := parsePositiveInt(
		"GRPC_MAX_OPEN_CONNS",
		func(val int) { config.GRPC.MaxOpenConns = val },
		DefaultGRPCMaxOpenConns,
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"GRPC_IDLE_CONN_TIMEOUT",
		func(val time.Duration) { config.GRPC.IdleConnTimeout = val },
		DefaultGRPCIdleConnTimeout,
	); err != nil {
		return err
	}

	// MCP Server Configuration
	config.MCP.Enabled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("MCP_SERVER_ENABLED")))
	// Write access is disabled by default. Set MCP_SERVER_WRITE_ACCESS_ENABLED=true to enable.
	mcpWriteAccess := DefaultMCPWriteAccessEnabled
	if v := os.Getenv("MCP_SERVER_WRITE_ACCESS_ENABLED"); v != "" {
		mcpWriteAccess = entcfg.Enabled(v)
	}
	config.MCP.WriteAccessEnabled = configRuntime.NewDynamicValue(mcpWriteAccess)
	if v := os.Getenv("MCP_SERVER_CONFIG_PATH"); v != "" {
		config.MCP.ConfigPath = v
	}

	config.DisableGraphQL = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("DISABLE_GRAPHQL")))
	config.DisableObjectIDEndpointsWithoutClass = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("DISABLE_OBJECT_ID_ENDPOINTS_WITHOUT_CLASS")))
	config.DisableObjectsListWithoutClass = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("DISABLE_OBJECTS_LIST_WITHOUT_CLASS")))
	config.DisableMultiTargetReferencesWithoutClass = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("DISABLE_MULTI_TARGET_REFERENCES_WITHOUT_CLASS")))
	licenseState, err := resolveLicenseState()
	if err != nil {
		return err
	}
	config.WeaviateLicense = licenseState.Status == license.StatusValid
	config.License = licenseState

	config.Namespaces.Enabled = entcfg.Enabled(os.Getenv("NAMESPACES_ENABLED"))
	if config.Namespaces.Enabled {
		config.Persistence.LSMSkipWriteClassNameEnabled = true
	}

	if err := parser.ParseDynamicDurationWithValidation("NAMESPACE_CLEANUP_INTERVAL",
		DefaultNamespaceCleanupInterval,
		parser.ValidateCronInterval,
		func(val *configRuntime.DynamicValue[time.Duration]) { config.Namespaces.CleanupInterval = val }); err != nil {
		return err
	}
	config.Namespaces.SuspendedMessage = strings.TrimSpace(os.Getenv("NAMESPACE_SUSPENDED_MESSAGE"))

	if err := parser.ParseDynamicDurationWithValidation("SUSPEND_RECONCILE_INTERVAL",
		DefaultSuspendReconcileInterval,
		parser.ValidateCronInterval,
		func(val *configRuntime.DynamicValue[time.Duration]) { config.Namespaces.SuspendReconcileInterval = val }); err != nil {
		return err
	}

	if config.Raft, err = parseRAFTConfig(config.Cluster.Hostname); err != nil {
		return fmt.Errorf("parse raft config: %w", err)
	}

	if err := parsePositiveInt(
		"REPLICATION_MINIMUM_FACTOR",
		func(val int) { config.Replication.MinimumFactor = val },
		DefaultMinimumReplicationFactor,
	); err != nil {
		return err
	}

	if err := parseInt(
		"REPLICATION_MAXIMUM_FACTOR",
		func(val int) { config.Replication.MaximumFactor = val },
		DefaultMaximumReplicationFactor,
	); err != nil {
		return err
	}

	config.Replication.AsyncReplicationDisabled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("ASYNC_REPLICATION_DISABLED")))
	config.Replication.AsyncReplicationInMaintenanceEnabled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("ASYNC_REPLICATION_IN_MAINTENANCE_ENABLED")))

	if v := os.Getenv("REPLICA_MOVEMENT_ENABLED"); v != "" {
		config.ReplicaMovementEnabled = entcfg.Enabled(v)
	}

	config.Replication.ReplicaMovementEnabled = configRuntime.NewDynamicValue(config.ReplicaMovementEnabled)
	config.Replication.ReplicaRebalanceEnabled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("REPLICA_REBALANCE_ENABLED")))
	config.Replication.ReplicaMovementCleanupEnabled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("REPLICA_MOVEMENT_CLEANUP_ENABLED")))
	config.Replication.ReplicaMovementCleanupIncludeCancelled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("REPLICA_MOVEMENT_CLEANUP_INCLUDE_CANCELLED")))

	if err := parser.ParseDynamicDurationWithValidation("REPLICA_MOVEMENT_CLEANUP_MAX_AGE",
		DefaultReplicaMovementCleanupMaxAge,
		parser.ValidateDurationGreaterThanEqual0,
		func(val *configRuntime.DynamicValue[time.Duration]) {
			config.Replication.ReplicaMovementCleanupMaxAge = val
		}); err != nil {
		return err
	}

	if err := parser.ParseDynamicDurationWithValidation("REPLICA_MOVEMENT_CLEANUP_INTERVAL",
		DefaultReplicaMovementCleanupInterval,
		parser.ValidateDurationZeroOrInRange(MinReplicaMovementCleanupInterval, MaxReplicaMovementCleanupInterval),
		func(val *configRuntime.DynamicValue[time.Duration]) {
			config.Replication.ReplicaMovementCleanupInterval = val
		}); err != nil {
		return err
	}

	config.Replication.SelfRecoveryEnabled = entcfg.Enabled(os.Getenv("SELF_RECOVERY_ENABLED"))
	if err := parseIntVerify(
		"SELF_RECOVERY_CONCURRENCY",
		DefaultSelfRecoveryConcurrency,
		func(val int) {
			config.Replication.SelfRecoveryConcurrency = val
		},
		func(val int, envName string) error {
			if val <= 0 {
				return fmt.Errorf("%s must be > 0, got %d", envName, val)
			}
			if val > MaxSelfRecoveryConcurrency {
				return fmt.Errorf("%s must be <= %d, got %d", envName, MaxSelfRecoveryConcurrency, val)
			}
			return nil
		},
	); err != nil {
		return err
	}

	if v := os.Getenv("SELF_RECOVERY_BARRIER_TIMEOUT"); v != "" {
		duration, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse SELF_RECOVERY_BARRIER_TIMEOUT as time.Duration: %w", err)
		}
		if duration <= 0 {
			return fmt.Errorf("SELF_RECOVERY_BARRIER_TIMEOUT must be a positive duration")
		}
		config.Replication.SelfRecoveryBarrierTimeout = duration
	}

	if err := parseIntVerify(
		"ASYNC_REPLICATION_SCHEDULER_WORKERS",
		DefaultAsyncReplicationSchedulerWorkers,
		func(val int) {
			config.Replication.AsyncReplicationSchedulerWorkers = configRuntime.NewDynamicValue(val)
		},
		func(val int, envName string) error {
			if val <= 0 {
				return fmt.Errorf("%s must be > 0, got %d", envName, val)
			}
			if val > MaxAsyncReplicationSchedulerWorkers {
				return fmt.Errorf("%s must be <= %d (hard channel-buffer ceiling), got %d",
					envName, MaxAsyncReplicationSchedulerWorkers, val)
			}
			return nil
		},
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"ASYNC_REPLICATION_HASHTREE_INIT_CONCURRENCY",
		func(val int) {
			config.Replication.AsyncReplicationHashtreeInitConcurrency = configRuntime.NewDynamicValue(val)
		},
		DefaultAsyncReplicationHashtreeInitConcurrency,
	); err != nil {
		return err
	}

	// Out-of-range values are clamped (and warned) by the scheduler on read, so
	// only a non-numeric override fails here.
	if err := parseInt(
		"ASYNC_REPLICATION_ROOT_PREFILTER_BATCH_SIZE",
		func(val int) {
			config.Replication.AsyncReplicationRootPrefilterBatchSize = configRuntime.NewDynamicValue(val)
		},
		DefaultAsyncReplicationRootPrefilterBatchSize,
	); err != nil {
		return err
	}

	// Per-shard async replication knobs. Default 0 means "not configured at the
	// cluster level"; per-class API override or hardcoded code defaults apply.
	if err := parsePositiveIntOrZero(
		"ASYNC_REPLICATION_HASHTREE_HEIGHT",
		func(val int) { config.Replication.AsyncReplicationHashtreeHeight = configRuntime.NewDynamicValue(val) },
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_FREQUENCY",
		func(val time.Duration) {
			config.Replication.AsyncReplicationFrequency = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_FREQUENCY_WHILE_PROPAGATING",
		func(val time.Duration) {
			config.Replication.AsyncReplicationFrequencyWhilePropagating = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_LOGGING_FREQUENCY",
		func(val time.Duration) {
			config.Replication.AsyncReplicationLoggingFrequency = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveIntOrZero(
		"ASYNC_REPLICATION_DIFF_BATCH_SIZE",
		func(val int) { config.Replication.AsyncReplicationDiffBatchSize = configRuntime.NewDynamicValue(val) },
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_DIFF_PER_NODE_TIMEOUT",
		func(val time.Duration) {
			config.Replication.AsyncReplicationDiffPerNodeTimeout = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_PRE_PROPAGATION_TIMEOUT",
		func(val time.Duration) {
			config.Replication.AsyncReplicationPrePropagationTimeout = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_PROPAGATION_TIMEOUT",
		func(val time.Duration) {
			config.Replication.AsyncReplicationPropagationTimeout = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if err := parsePositiveIntOrZero(
		"ASYNC_REPLICATION_PROPAGATION_LIMIT",
		func(val int) {
			config.Replication.AsyncReplicationPropagationLimit = configRuntime.NewDynamicValue(val)
		},
	); err != nil {
		return err
	}

	if err := parsePositiveIntOrZero(
		"ASYNC_REPLICATION_PROPAGATION_CONCURRENCY",
		func(val int) {
			config.Replication.AsyncReplicationPropagationConcurrency = configRuntime.NewDynamicValue(val)
		},
	); err != nil {
		return err
	}

	if err := parsePositiveIntOrZero(
		"ASYNC_REPLICATION_PROPAGATION_BATCH_SIZE",
		func(val int) {
			config.Replication.AsyncReplicationPropagationBatchSize = configRuntime.NewDynamicValue(val)
		},
	); err != nil {
		return err
	}

	if err := parsePositiveDuration(
		"ASYNC_REPLICATION_PROPAGATION_DELAY",
		func(val time.Duration) {
			config.Replication.AsyncReplicationPropagationDelay = configRuntime.NewDynamicValue(val)
		},
		0,
	); err != nil {
		return err
	}

	if v := os.Getenv("REPLICATION_FORCE_DELETION_STRATEGY"); v != "" {
		config.Replication.DeletionStrategy = v
	}

	config.Replication.ReplicationGRPCEnabled = configRuntime.NewDynamicValue(entcfg.Enabled(os.Getenv("REPLICATION_GRPC_ENABLED")))

	config.DisableTelemetry = false
	if entcfg.Enabled(os.Getenv("DISABLE_TELEMETRY")) {
		config.DisableTelemetry = true
	}

	if v := os.Getenv("REDACT_INTERNALS"); v != "" {
		config.RedactInternals = entcfg.Enabled(v)
	}

	// Telemetry URL override (useful for local development with telemetry dashboard)
	if v := os.Getenv("TELEMETRY_URL"); v != "" {
		config.TelemetryURL = v
	}

	// Telemetry push interval override
	if v := os.Getenv("TELEMETRY_PUSH_INTERVAL"); v != "" {
		interval, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse TELEMETRY_PUSH_INTERVAL as duration: %w", err)
		}
		config.TelemetryPushInterval = interval
	}

	if v := os.Getenv("BANNER_INTERVAL"); v != "" {
		interval, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse BANNER_INTERVAL as duration: %w", err)
		}
		config.BannerInterval = interval
	}
	// Each repeat logs a banner and fetches its art from the website; a value
	// below an hour, from the env var or the config file, is raised to it.
	if config.BannerInterval > 0 && config.BannerInterval < time.Hour {
		config.BannerInterval = time.Hour
	}

	{
		waitEnv, waitEnvSet := os.LookupEnv("HNSW_STARTUP_WAIT_FOR_VECTOR_CACHE")
		switch {
		// flag: still honored, environment always wins over auto-detection.
		case waitEnvSet:
			config.HNSWStartupWaitForVectorCache = entcfg.Enabled(waitEnv)
			logrus.Warn("HNSW_STARTUP_WAIT_FOR_VECTOR_CACHE is deprecated and will be removed in a future version. When unset, vector cache prefill behavior is controlled by the lazy load shard configuration.")

		default:
			config.HNSWStartupWaitForVectorCache = true

		}
	}

	if entcfg.Enabled(os.Getenv("ASYNC_INDEXING")) {
		config.AsyncIndexingEnabled = true
	}

	// Free-Tier guardrail env vars. See docs/usage_limits.md for the full
	// design (chokepoint location, supported deployment shapes, runtime
	// override semantics). Defaults are -1 / "" / unlimited so the feature
	// is opt-in and existing deployments are unaffected.
	if err := parseInt(
		"MAXIMUM_ALLOWED_COLLECTIONS_COUNT",
		func(val int) {
			config.SchemaHandlerConfig.MaximumAllowedCollectionsCount = configRuntime.NewDynamicValue(val)
		},
		DefaultMaximumAllowedCollectionsCount,
	); err != nil {
		return err
	}

	if err := parseInt(
		"MAXIMUM_ALLOWED_OBJECTS_COUNT",
		func(val int) {
			config.UsageLimits.MaxObjectsCount = configRuntime.NewDynamicValue(val)
		},
		DefaultMaximumAllowedObjectsCount,
	); err != nil {
		return err
	}

	if err := parseInt(
		"MAXIMUM_ALLOWED_TENANTS_PER_COLLECTION",
		func(val int) {
			config.UsageLimits.MaxTenantsPerCollection = configRuntime.NewDynamicValue(val)
		},
		DefaultMaximumAllowedTenantsPerCollection,
	); err != nil {
		return err
	}

	if err := parseInt(
		"MAXIMUM_ALLOWED_SHARDS_PER_COLLECTION",
		func(val int) {
			config.UsageLimits.MaxShardsPerCollection = configRuntime.NewDynamicValue(val)
		},
		DefaultMaximumAllowedShardsPerCollection,
	); err != nil {
		return err
	}

	parseString("USAGE_LIMITS_ERROR_MESSAGE", func(val string) {
		config.UsageLimits.ErrorMessage = configRuntime.NewDynamicValue(val)
	}, DefaultUsageLimitsErrorMessage)

	// Allow-list env vars. Empty = no restriction. Cross-field validation
	// runs in validateRestrictions; per-entry runs at SetValue time so
	// runtime YAML pushes of unknown entries are rejected before they hit
	// the schema layer. DynamicValues are initialized even when unset so
	// the runtime-overrides merger has a non-nil pointer to mutate.
	var allowVector []string
	if v := os.Getenv("ALLOWED_VECTOR_INDEX_TYPES"); v != "" {
		allowVector = strings.Split(v, ",")
	}
	allowVectorDV, err := configRuntime.NewDynamicValueWithValidation(allowVector, NewRestrictionVectorIndexTypeListValidator())
	if err != nil {
		return fmt.Errorf("parse ALLOWED_VECTOR_INDEX_TYPES: %w", err)
	}
	config.Restrictions.AllowedVectorIndexTypes = allowVectorDV
	var allowCompression []string
	if v := os.Getenv("ALLOWED_COMPRESSION_TYPES"); v != "" {
		allowCompression = strings.Split(v, ",")
	}
	allowCompressionDV, err := configRuntime.NewDynamicValueWithValidation(allowCompression, NewRestrictionCompressionTypeListValidator())
	if err != nil {
		return fmt.Errorf("parse ALLOWED_COMPRESSION_TYPES: %w", err)
	}
	config.Restrictions.AllowedCompressionTypes = allowCompressionDV
	parseString("RESTRICTIONS_ERROR_MESSAGE", func(val string) {
		config.Restrictions.ErrorMessage = configRuntime.NewDynamicValue(val)
	}, DefaultRestrictionsErrorMessage)

	config.MetadataServer.Enabled = false
	if entcfg.Enabled(os.Getenv("EXPERIMENTAL_METADATA_SERVER_ENABLED")) {
		config.MetadataServer.Enabled = true
	}
	config.MetadataServer.GrpcListenAddress = DefaultMetadataServerGrpcListenAddress
	if v := os.Getenv("EXPERIMENTAL_METADATA_SERVER_GRPC_LISTEN_ADDRESS"); v != "" {
		config.MetadataServer.GrpcListenAddress = v
	}
	if err := parsePositiveInt(
		"EXPERIMENTAL_METADATA_SERVER_DATA_EVENTS_CHANNEL_CAPACITY",
		func(val int) { config.MetadataServer.DataEventsChannelCapacity = val },
		DefaultMetadataServerDataEventsChannelCapacity,
	); err != nil {
		return err
	}

	config.RuntimeOverrides.Enabled = entcfg.Enabled(os.Getenv("RUNTIME_OVERRIDES_ENABLED"))

	if v := os.Getenv("RUNTIME_OVERRIDES_PATH"); v != "" {
		config.RuntimeOverrides.Path = v
	}

	config.RuntimeOverrides.LoadInterval = DefaultRuntimeOverridesLoadInterval
	if v := os.Getenv("RUNTIME_OVERRIDES_LOAD_INTERVAL"); v != "" {
		interval, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse RUNTIME_OVERRIDES_LOAD_INTERVAL as time.Duration: %w", err)
		}
		config.RuntimeOverrides.LoadInterval = interval
	}

	if err = parseIntVerify(
		"DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS",
		int(DefaultDistributedTasksSchedulerTickInterval.Seconds()),
		func(val int) { config.DistributedTasks.SchedulerTickInterval = time.Duration(val) * time.Second },
		validateIntRange(1, maxDistributedTasksSchedulerTickIntervalSeconds),
	); err != nil {
		return err
	}

	if err = parseIntVerify(
		"DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS",
		int(DefaultDistributedTasksCompletedTaskTTL.Hours()),
		func(val int) { config.DistributedTasks.CompletedTaskTTL = time.Duration(val) * time.Hour },
		validateIntRange(0, maxDistributedTasksCompletedTaskTTLHours),
	); err != nil {
		return err
	}

	if err = parseIntVerify(
		"DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS",
		int(DefaultDropVectorReconcileInterval.Seconds()),
		func(val int) { config.DistributedTasks.DropVectorReconcileInterval = time.Duration(val) * time.Second },
		validateIntRange(1, maxDropVectorReconcileIntervalSeconds),
	); err != nil {
		return err
	}

	if err = parser.ParseDynamicIntWithValidation(
		"REINDEX_CONCURRENCY", DefaultReindexConcurrency,
		func(val int) error {
			if val < 1 {
				return fmt.Errorf("must be >= 1")
			}
			return nil
		},
		func(val *configRuntime.DynamicValue[int]) { config.DistributedTasks.ReindexConcurrency = val },
	); err != nil {
		return err
	}

	// Assign only when set, so an absent env var does not overwrite a
	// value loaded from the config file.
	if v := os.Getenv("RUNTIME_REINDEX_ENABLED"); v != "" {
		config.RuntimeReindexEnabled = entcfg.Enabled(v)
	}

	revoctorizeCheckDisabled := false
	if v := os.Getenv("REVECTORIZE_CHECK_DISABLED"); v != "" {
		revoctorizeCheckDisabled = !(strings.ToLower(v) == "false")
	}
	config.RevectorizeCheckDisabled = configRuntime.NewDynamicValue(revoctorizeCheckDisabled)

	querySlowLogEnabled := entcfg.Enabled(os.Getenv("QUERY_SLOW_LOG_ENABLED"))
	config.QuerySlowLogEnabled = configRuntime.NewDynamicValue(querySlowLogEnabled)

	querySlowLogThreshold := dbhelpers.DefaultSlowLogThreshold
	if v := os.Getenv("QUERY_SLOW_LOG_THRESHOLD"); v != "" {
		threshold, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse QUERY_SLOW_LOG_THRESHOLD as time.Duration: %w", err)
		}
		querySlowLogThreshold = threshold
	}
	config.QuerySlowLogThreshold = configRuntime.NewDynamicValue(querySlowLogThreshold)

	envName := queryBitmapBufsMaxMemoryEnv
	if v := os.Getenv(envName); v != "" {
		bytes, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("%s: %w", envName, err)
		}
		budget := int(bytes)
		config.QueryBitmapBufsMaxMemory = &budget
	}

	envName = "QUERY_BITMAP_BUFS_MAX_BUF_SIZE"
	config.QueryBitmapBufsMaxBufSize = DefaultQueryBitmapBufsMaxBufSize
	if v := os.Getenv(envName); v != "" {
		bytes, err := entcfg.ParseResourceString(v)
		if err != nil {
			return fmt.Errorf("%s: %w", envName, err)
		}
		config.QueryBitmapBufsMaxBufSize = int(bytes)
	}

	invertedSorterDisabled := false
	if v := os.Getenv("INVERTED_SORTER_DISABLED"); v != "" {
		invertedSorterDisabled = !(strings.ToLower(v) == "false")
	}
	config.InvertedSorterDisabled = configRuntime.NewDynamicValue(invertedSorterDisabled)

	config.LazyPropertyLengthsEnabled = configRuntime.NewDynamicValue(
		entcfg.Enabled(os.Getenv("PERSISTENCE_LSM_LAZY_PROPLENGTHS")))

	config.QueryBatchedContainsEnabled = configRuntime.NewDynamicValue(
		entcfg.Enabled(os.Getenv("QUERY_BATCHED_CONTAINS_ENABLED")))

	// Query admission control is enabled by default; this is the kill switch.
	queryAdmissionControlDisabled := false
	if v := os.Getenv("QUERY_ADMISSION_CONTROL_DISABLED"); v != "" {
		queryAdmissionControlDisabled = entcfg.Enabled(v)
	}
	config.QueryAdmissionControlDisabled = configRuntime.NewDynamicValue(queryAdmissionControlDisabled)
	operationalMode := READ_WRITE
	if v := os.Getenv("OPERATIONAL_MODE"); v != "" && (v == READ_WRITE || v == READ_ONLY || v == WRITE_ONLY || v == SCALE_OUT) {
		operationalMode = v
	}
	config.OperationalMode = configRuntime.NewDynamicValue(operationalMode)

	disableDimensionMetrics := false
	if v := os.Getenv("DIMENSION_METRICS_DISABLED"); v != "" {
		disableDimensionMetrics = entcfg.Enabled(v)
	}

	config.DisableDimensionMetrics = configRuntime.NewDynamicValue(disableDimensionMetrics)

	if config.Replication.SelfRecoveryEnabled && !config.ReplicaMovementEnabled {
		logrus.Warn("SELF_RECOVERY_ENABLED requires REPLICA_MOVEMENT_ENABLED=true; disabling " +
			"self-recovery to avoid shards stuck in RECOVERING (the replication engine that " +
			"processes recovery copy ops only runs when replica movement is enabled)")
		config.Replication.SelfRecoveryEnabled = false
	}

	return nil
}

func parseRAFTConfig(hostname string) (Raft, error) {
	cfg := Raft{
		MetadataOnlyVoters: entcfg.Enabled(os.Getenv("RAFT_METADATA_ONLY_VOTERS")),
	}

	if err := parsePositiveInt(
		"RAFT_PORT",
		func(val int) { cfg.Port = val },
		DefaultRaftPort,
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_INTERNAL_RPC_PORT",
		func(val int) { cfg.InternalRPCPort = val },
		DefaultRaftInternalPort,
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_GRPC_MESSAGE_MAX_SIZE",
		func(val int) { cfg.RPCMessageMaxSize = val },
		DefaultRaftGRPCMaxSize,
	); err != nil {
		return cfg, err
	}

	parseStringList(
		"RAFT_JOIN",
		func(val []string) { cfg.Join = val },
		// Default RAFT_JOIN must be the configured node name and the configured raft port. This allows us to have a one-node raft cluster
		// able to bootstrap itself if the user doesn't pass any raft parameter.
		[]string{fmt.Sprintf("%s:%d", hostname, cfg.InternalRPCPort)},
	)
	if err := parsePositiveInt(
		"RAFT_BOOTSTRAP_TIMEOUT",
		func(val int) { cfg.BootstrapTimeout = time.Second * time.Duration(val) },
		DefaultRaftBootstrapTimeout,
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_BOOTSTRAP_EXPECT",
		func(val int) { cfg.BootstrapExpect = val },
		DefaultRaftBootstrapExpect,
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_HEARTBEAT_TIMEOUT",
		func(val int) { cfg.HeartbeatTimeout = time.Second * time.Duration(val) },
		1, // raft default
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_ELECTION_TIMEOUT",
		func(val int) { cfg.ElectionTimeout = time.Second * time.Duration(val) },
		1, // raft default
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveFloat(
		"RAFT_LEADER_LEASE_TIMEOUT",
		func(val float64) { cfg.LeaderLeaseTimeout = time.Second * time.Duration(val) },
		0.5, // raft default
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_TIMEOUTS_MULTIPLIER",
		func(val int) { cfg.TimeoutsMultiplier = configRuntime.NewDynamicValue(val) },
		5,
		// 5 is the default value for raft timeout multiplier
		// we are using 5 to tolerate the network delay and avoid extensive leader election triggered more frequently
		// which would cause Memeroy/CPU pressure.
		// for production requirement,it's recommended to set it to 5
		// example : https://developer.hashicorp.com/consul/docs/reference/architecture/server#production-server-requirements

		// e.g. in PROD incase of heacy load environments while there is rollout in progress which by default will
		// trigger leader election more frequently this will be pressure on the nodes and we don't want to add more pressure
		// by triggering leader elections more frequently.

		// e.g. pipeline flakiness because we are runnining tests in bounded memory environments
		// and this would cause the tests to fail because nodes won't respond to requests in time.

	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_SNAPSHOT_INTERVAL",
		func(val int) { cfg.SnapshotInterval = time.Second * time.Duration(val) },
		120, // raft default
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_SNAPSHOT_THRESHOLD",
		func(val int) { cfg.SnapshotThreshold = uint64(val) },
		8192, // raft default
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_TRAILING_LOGS",
		func(val int) { cfg.TrailingLogs = uint64(val) },
		10240, // raft default
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveInt(
		"RAFT_CONSISTENCY_WAIT_TIMEOUT",
		func(val int) { cfg.ConsistencyWaitTimeout = time.Second * time.Duration(val) },
		10,
	); err != nil {
		return cfg, err
	}

	if err := parsePositiveDuration(
		"RAFT_DRAIN_SLEEP",
		func(val time.Duration) { cfg.DrainSleep = configRuntime.NewDynamicValue(val) },
		200*time.Millisecond,
	); err != nil {
		return cfg, err
	}

	cfg.EnableOneNodeRecovery = entcfg.Enabled(os.Getenv("RAFT_ENABLE_ONE_NODE_RECOVERY"))
	cfg.ForceOneNodeRecovery = entcfg.Enabled(os.Getenv("RAFT_FORCE_ONE_NODE_RECOVERY"))

	if err := parseRaftAuthConfig(&cfg); err != nil {
		return cfg, err
	}

	return cfg, nil
}

// minRaftAuthSecretLen is the shortest raft auth secret accepted, in bytes.
const minRaftAuthSecretLen = 32

func parseRaftAuthConfig(cfg *Raft) error {
	cfg.AuthSecret = os.Getenv("RAFT_AUTH_SECRET")
	if cfg.AuthSecret != "" && len(cfg.AuthSecret) < minRaftAuthSecretLen {
		return fmt.Errorf("RAFT_AUTH_SECRET must be at least %d bytes long", minRaftAuthSecretLen)
	}

	enforce := entcfg.Enabled(os.Getenv("RAFT_AUTH_ENFORCE"))
	if enforce && cfg.AuthSecret == "" {
		return fmt.Errorf("RAFT_AUTH_ENFORCE is true but RAFT_AUTH_SECRET is not set")
	}
	cfg.AuthEnforce = configRuntime.NewDynamicValue(enforce)
	return nil
}

func (c *Config) parseCORSConfig() error {
	if v := os.Getenv("CORS_ALLOW_ORIGIN"); v != "" {
		c.CORS.setAllowOrigins(v)
	} else if !c.Authentication.AnonymousAccess.Enabled {
		c.CORS.AllowOrigins = DefaultCORSAllowOrigin
	}

	if v := os.Getenv("CORS_ALLOW_METHODS"); v != "" {
		c.CORS.setAllowMethods(v)
	} else {
		c.CORS.AllowMethods = DefaultCORSAllowMethods
	}

	if v := os.Getenv("CORS_ALLOW_HEADERS"); v != "" {
		c.CORS.setAllowHeaders(v)
	} else {
		c.CORS.AllowHeaders = DefaultCORSAllowHeaders
	}

	return nil
}

func (c *Config) parseMemtableConfig() error {
	// first parse old idle name for flush value
	if err := parsePositiveInt(
		"PERSISTENCE_FLUSH_IDLE_MEMTABLES_AFTER",
		func(val int) { c.Persistence.MemtablesFlushDirtyAfter = val },
		DefaultPersistenceMemtablesFlushDirtyAfter,
	); err != nil {
		return err
	}
	// then parse with new idle name and use previous value in case it's not set
	if err := parsePositiveInt(
		"PERSISTENCE_MEMTABLES_FLUSH_IDLE_AFTER_SECONDS",
		func(val int) { c.Persistence.MemtablesFlushDirtyAfter = val },
		c.Persistence.MemtablesFlushDirtyAfter,
	); err != nil {
		return err
	}
	// then parse with dirty name and use idle value as fallback
	if err := parsePositiveInt(
		"PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS",
		func(val int) { c.Persistence.MemtablesFlushDirtyAfter = val },
		c.Persistence.MemtablesFlushDirtyAfter,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"PERSISTENCE_MEMTABLES_MAX_SIZE_MB",
		func(val int) { c.Persistence.MemtablesMaxSizeMB = val },
		DefaultPersistenceMemtablesMaxSize,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"PERSISTENCE_MEMTABLES_MIN_ACTIVE_DURATION_SECONDS",
		func(val int) { c.Persistence.MemtablesMinActiveDurationSeconds = val },
		DefaultPersistenceMemtablesMinDuration,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"PERSISTENCE_MEMTABLES_MAX_ACTIVE_DURATION_SECONDS",
		func(val int) { c.Persistence.MemtablesMaxActiveDurationSeconds = val },
		DefaultPersistenceMemtablesMaxDuration,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"REPLICATION_ENGINE_MAX_WORKERS",
		func(val int) { c.ReplicationEngineMaxWorkers = val },
		DefaultReplicationEngineMaxWorkers,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"REPLICATION_ENGINE_FILE_COPY_WORKERS",
		func(val int) { c.ReplicationEngineFileCopyWorkers = val },
		DefaultReplicationEngineFileCopyWorkers,
	); err != nil {
		return err
	}

	if err := parsePositiveInt(
		"REPLICATION_ENGINE_FILE_COPY_CHUNK_SIZE",
		func(val int) { c.ReplicationEngineFileCopyChunkSize = val },
		DefaultReplicationEngineFileCopyChunkSize,
	); err != nil {
		return err
	}

	return nil
}

func parsePercentage(envName string, cb func(val float64), defaultValue float64) error {
	return parseFloat64(envName, defaultValue, func(val float64) error {
		if val < 0 || val > 1 {
			return fmt.Errorf("%s must be between 0 and 1", envName)
		}
		return nil
	}, cb)
}

func parseFloat64(envName string, defaultValue float64, verify func(val float64) error, cb func(val float64)) error {
	var err error
	asFloat := defaultValue

	if v := os.Getenv(envName); v != "" {
		asFloat, err = strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("parse %s as float64: %w", envName, err)
		}
		if err = verify(asFloat); err != nil {
			return err
		}
	}

	cb(asFloat)
	return nil
}

func validatePositiveInt(val int, envName string) error {
	if val <= 0 {
		return fmt.Errorf("%s must be an integer greater than 0. Got: %v", envName, val)
	}
	return nil
}

func validateNonNegativeInt(val int, envName string) error {
	if val < 0 {
		return fmt.Errorf("%s must be an integer greater than or equal 0. Got %v", envName, val)
	}
	return nil
}

// parseBoolOn parses a switch: on, enabled, 1 or true turn it on, and off,
// disabled, 0 or false off, in any case; unset or empty, it is the default.
// Any other value is an error, so that a switch that was meant to be turned
// off is not left on, nor the other way round.
func parseBoolOn(envName string, cb func(val bool), defaultValue bool) error {
	v := strings.TrimSpace(os.Getenv(envName))
	if v == "" {
		cb(defaultValue)
		return nil
	}
	switch strings.ToLower(v) {
	case "on", "enabled", "1", "true":
		cb(true)
	case "off", "disabled", "0", "false":
		cb(false)
	default:
		return fmt.Errorf("%s must be true or false (on/off, enabled/disabled, 1/0), got %q", envName, v)
	}
	return nil
}

func parseInt(envName string, cb func(val int), defaultValue int) error {
	return parseIntVerify(envName, defaultValue, cb, func(val int, envName string) error { return nil })
}

func parsePositiveInt(envName string, cb func(val int), defaultValue int) error {
	return parseIntVerify(envName, defaultValue, cb, validatePositiveInt)
}

// parsePositiveIntOrZero parses envName as a positive integer and invokes cb
// with the result. When the variable is unset, cb is called with 0 as an
// explicit "not configured" sentinel so that callers wrapping the value in a
// DynamicValue always receive an initialized pointer. Validation (must be >0)
// is only applied when the env var is explicitly set; a zero default is
// intentional and means "fall through to the per-class or code default".
func parsePositiveIntOrZero(envName string, cb func(val int)) error {
	return parseIntVerify(envName, 0, cb, validatePositiveInt)
}

func parseNonNegativeInt(envName string, cb func(val int), defaultValue int) error {
	return parseIntVerify(envName, defaultValue, cb, validateNonNegativeInt)
}

// validateIntRange builds a parseIntVerify verifier enforcing min <= val <= max.
func validateIntRange(min, max int) func(val int, envName string) error {
	return func(val int, envName string) error {
		if val < min || val > max {
			return fmt.Errorf("%s must be between %d and %d, got %d", envName, min, max, val)
		}
		return nil
	}
}

func parseIntVerify(envName string, defaultValue int, cb func(val int), verify func(val int, envName string) error) error {
	var err error
	asInt := defaultValue

	if v := os.Getenv(envName); v != "" {
		asInt, err = strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("parse %s as int: %w", envName, err)
		}
		if err = verify(asInt, envName); err != nil {
			return err
		}
	}

	cb(asInt)
	return nil
}

// parsePositiveDuration parses an environment variable as time.Duration using time.ParseDuration
// and applies defaultValue when the variable is unset. Validation (must be > 0) only applies
// when the env var is explicitly set; defaultValue may be 0 as an explicit "not configured"
// sentinel. The callback is always called so that callers that wrap the value in a DynamicValue
// pointer always get an initialized pointer. Callers that use DynamicValue treat a Get() result
// of 0 as "fall through to the per-class or code default".
func parsePositiveDuration(envName string, cb func(val time.Duration), defaultValue time.Duration) error {
	return parseDurationVerify(envName, cb, defaultValue, func(d time.Duration) error {
		if d <= 0 {
			return fmt.Errorf("%s must be a duration greater than 0. Got: %v", envName, d)
		}
		return nil
	})
}

func parseNonNegativeDuration(envName string, cb func(val time.Duration), defaultValue time.Duration) error {
	return parseDurationVerify(envName, cb, defaultValue, func(d time.Duration) error {
		if d < 0 {
			return fmt.Errorf("%s must be a duration greater than or equal 0. Got: %v", envName, d)
		}
		return nil
	})
}

func parseDurationVerify(envName string, cb func(val time.Duration), defaultValue time.Duration,
	verify func(d time.Duration) error,
) error {
	if v := os.Getenv(envName); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse %s as duration: %w", envName, err)
		}
		if err := verify(d); err != nil {
			return err
		}
		cb(d)
		return nil
	}
	cb(defaultValue)
	return nil
}

func validatePositiveFloat(val float64, envName string) error {
	if val <= 0 {
		return fmt.Errorf("%s must be a float greater than 0. Got: %v", envName, val)
	}
	return nil
}

// func parseFloat(envName string, cb func(val float64), defaultValue float64) error {
// 	return parseFloatVerify(envName, defaultValue, cb, func(val float64, envName string) error { return nil })
// }

func parsePositiveFloat(envName string, cb func(val float64), defaultValue float64) error {
	return parseFloatVerify(envName, defaultValue, cb, validatePositiveFloat)
}

// func parseNonNegativeFloat(envName string, cb func(val float64), defaultValue float64) error {
// 	return parseFloatVerify(envName, defaultValue, cb, func(val float64, envName string) error {
// 		if val < 0 {
// 			return fmt.Errorf("%s must be a float greater than or equal 0. Got %v", envName, val)
// 		}
// 		return nil
// 	})
// }

func parseFloatVerify(envName string, defaultValue float64, cb func(val float64), verify func(val float64, envName string) error) error {
	var err error
	asFloat := defaultValue

	if v := os.Getenv(envName); v != "" {
		asFloat, err = strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("parse %s as float: %w", envName, err)
		}
		if err = verify(asFloat, envName); err != nil {
			return err
		}
	}

	cb(asFloat)
	return nil
}

const (
	DefaultQueryMaximumResults = int64(10000)
	// caps for per-request ef / searchProbe, independent of QUERY_MAXIMUM_RESULTS
	DefaultHNSWMaxSearchEF           = int64(10000)
	DefaultHFreshMaxSearchProbe      = int64(10000)
	DefaultQueryHybridMaximumResults = int64(100)
	DefaultQueryBoostDepth           = 100
	// DefaultQueryNestedCrossReferenceLimit describes the max number of nested crossrefs returned for a query
	DefaultQueryNestedCrossReferenceLimit = int64(100000)
	// DefaultQueryCrossReferenceDepthLimit describes the max depth of nested crossrefs in a query
	DefaultQueryCrossReferenceDepthLimit = 5

	DefaultQueryBitmapBufsMaxBufSize = 1 << 25 // 32MB

	// QueryBitmapBufsMaxMemoryMemLimitPercent sizes an unset QueryBitmapBufsMaxMemory
	// as this share of GOMEMLIMIT, kept between the floor and the cap.
	QueryBitmapBufsMaxMemoryMemLimitPercent = 1
	QueryBitmapBufsMaxMemoryFloor           = 1 << 27 // 128MB of idle buffers kept across all pooled sizes above 1MB
	QueryBitmapBufsMaxMemoryCap             = 1 << 30 // 1GB

	queryBitmapBufsMaxMemoryEnv = "QUERY_BITMAP_BUFS_MAX_MEMORY"
)

// QueryBitmapBufsIdleBudget returns the bitmap buffer pool's idle budget and
// its source, which is "configured" for a set value, else "derived", "floor" or "cap".
// aboveMemLimit reports a budget the soft memory limit could not hold.
func QueryBitmapBufsIdleBudget(configured *int, memLimit int64) (budget int, source string, aboveMemLimit bool) {
	budget, source = queryBitmapBufsIdleBudget(configured, memLimit)
	return budget, source, int64(budget) > memLimit
}

func queryBitmapBufsIdleBudget(configured *int, memLimit int64) (budget int, source string) {
	if configured != nil {
		return *configured, "configured"
	}
	if memLimit == math.MaxInt64 {
		return QueryBitmapBufsMaxMemoryFloor, "floor"
	}
	derived := memLimit / 100 * QueryBitmapBufsMaxMemoryMemLimitPercent
	if derived < QueryBitmapBufsMaxMemoryFloor {
		return QueryBitmapBufsMaxMemoryFloor, "floor"
	}
	if derived > QueryBitmapBufsMaxMemoryCap {
		return QueryBitmapBufsMaxMemoryCap, "cap"
	}
	return int(derived), "derived"
}

const (
	DefaultPersistenceMemtablesFlushDirtyAfter = 60
	DefaultPersistenceMemtablesMaxSize         = 200
	DefaultPersistenceMemtablesMinDuration     = 15
	DefaultPersistenceMemtablesMaxDuration     = 45
	DefaultMaxConcurrentGetRequests            = 0
	DefaultMaxConcurrentShardLoads             = 100
	DefaultMaxConcurrentBucketLoads            = 100
	DefaultGRPCPort                            = 50051
	DefaultGRPCMaxMsgSize                      = 104858000 // 100 * 1024 * 1024 + 400
	DefaultGRPCMaxOpenConns                    = 100
	DefaultMCPEnabled                          = false
	DefaultMCPWriteAccessEnabled               = false
	DefaultGRPCIdleConnTimeout                 = 5 * time.Minute
	DefaultMinimumReplicationFactor            = 1
	DefaultMaximumReplicationFactor            = 0 // 0 / negative = no cap
	DefaultAsyncReplicationSchedulerWorkers    = 1
	// MaxAsyncReplicationSchedulerWorkers is the hard ceiling on the worker
	// pool size. The scheduler's internal channel buffers (workCh, resultCh,
	// scaleDownCh) are all sized relative to this value; exceeding it requires
	// a code change, so we enforce it at config parse time rather than silently
	// capping.
	MaxAsyncReplicationSchedulerWorkers            = 100
	DefaultAsyncReplicationHashtreeInitConcurrency = 10
	// Root pre-filter batch size: cluster-wide cap on same-collection hashtree roots
	// compared per batched RPC. 1 disables it; <= 0 falls back to the default.
	DefaultAsyncReplicationRootPrefilterBatchSize = 128
	MaxAsyncReplicationRootPrefilterBatchSize     = 4096
	DefaultMaximumAllowedCollectionsCount         = -1 // unlimited
	DefaultMaximumAllowedObjectsCount             = -1 // unlimited
	DefaultMaximumAllowedTenantsPerCollection     = -1 // unlimited
	DefaultMaximumAllowedShardsPerCollection      = -1 // unlimited
	DefaultUsageLimitsErrorMessage                = "" // empty → usagelimits.RenderTemplate falls back to its built-in default
	DefaultRestrictionsErrorMessage               = "" // empty → restrictions.RenderTemplate falls back to its built-in default
	DefaultSelfRecoveryConcurrency                = 10
	MaxSelfRecoveryConcurrency                    = 32
)

const VectorizerModuleNone = "none"

// DefaultGossipBindPort uses the hashicorp/memberlist default
// port value assigned with the use of DefaultLocalConfig
const DefaultGossipBindPort = 7946

// TODO: This should be retrieved dynamically from all installed modules
const VectorizerModuleText2VecContextionary = "text2vec-contextionary"

// parseString reads a string env var, applying defaultValue when unset.
// Mirrors the parseInt family but for plain strings; no validation hook
// here on purpose — callers (e.g. Config.Validate()) are the right place
// to enforce semantic rules so all errors surface together at startup.
func parseString(envName string, cb func(val string), defaultValue string) {
	if v := os.Getenv(envName); v != "" {
		cb(v)
		return
	}
	cb(defaultValue)
}

func parseStringList(varName string, cb func(val []string), defaultValue []string) {
	if v := os.Getenv(varName); v != "" {
		cb(strings.Split(v, ","))
	} else {
		cb(defaultValue)
	}
}

func parseResourceUsageEnvVars() (ResourceUsage, error) {
	ru := ResourceUsage{}

	if v := os.Getenv("DISK_USE_WARNING_PERCENTAGE"); v != "" {
		asUint, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return ru, fmt.Errorf("parse DISK_USE_WARNING_PERCENTAGE as uint: %w", err)
		}
		ru.DiskUse.WarningPercentage = asUint
	} else {
		ru.DiskUse.WarningPercentage = DefaultDiskUseWarningPercentage
	}

	if v := os.Getenv("DISK_USE_READONLY_PERCENTAGE"); v != "" {
		asUint, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return ru, fmt.Errorf("parse DISK_USE_READONLY_PERCENTAGE as uint: %w", err)
		}
		ru.DiskUse.ReadOnlyPercentage = asUint
	} else {
		ru.DiskUse.ReadOnlyPercentage = DefaultDiskUseReadonlyPercentage
	}

	if v := os.Getenv("MEMORY_WARNING_PERCENTAGE"); v != "" {
		asUint, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return ru, fmt.Errorf("parse MEMORY_WARNING_PERCENTAGE as uint: %w", err)
		}
		ru.MemUse.WarningPercentage = asUint
	} else {
		ru.MemUse.WarningPercentage = DefaultMemUseWarningPercentage
	}

	if v := os.Getenv("MEMORY_READONLY_PERCENTAGE"); v != "" {
		asUint, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return ru, fmt.Errorf("parse MEMORY_READONLY_PERCENTAGE as uint: %w", err)
		}
		ru.MemUse.ReadOnlyPercentage = asUint
	} else {
		ru.MemUse.ReadOnlyPercentage = DefaultMemUseReadonlyPercentage
	}

	return ru, nil
}

func parseClusterConfig() (cluster.Config, error) {
	cfg := cluster.Config{}

	// by default memberlist assigns hostname to os.Hostname() incase hostname is empty
	// ref: https://github.com/hashicorp/memberlist/blob/3f82dc10a89f82efe300228752f7077d0d9f87e4/config.go#L303
	// it's handled at parseClusterConfig step to be consistent from the config start point and conveyed to all
	// underlying functions see parseRAFTConfig(..) for example
	cfg.Hostname = os.Getenv("CLUSTER_HOSTNAME")
	if cfg.Hostname == "" {
		cfg.Hostname, _ = os.Hostname()
	}
	cfg.Join = os.Getenv("CLUSTER_JOIN")

	advertiseAddr, advertiseAddrSet := os.LookupEnv("CLUSTER_ADVERTISE_ADDR")
	if advertiseAddrSet {
		cfg.AdvertiseAddr = advertiseAddr
	}

	bindAddr, bindAddrSet := os.LookupEnv("CLUSTER_BIND_ADDR")
	if bindAddrSet {
		cfg.BindAddr = bindAddr
	}

	advertisePort, advertisePortSet := os.LookupEnv("CLUSTER_ADVERTISE_PORT")
	if advertisePortSet {
		asInt, err := strconv.Atoi(advertisePort)
		if err != nil {
			return cfg, fmt.Errorf("parse CLUSTER_ADVERTISE_PORT as int: %w", err)
		}
		cfg.AdvertisePort = asInt
	}

	cfg.Localhost = entcfg.Enabled(os.Getenv("CLUSTER_IN_LOCALHOST"))
	gossipBind, gossipBindSet := os.LookupEnv("CLUSTER_GOSSIP_BIND_PORT")
	dataBind, dataBindSet := os.LookupEnv("CLUSTER_DATA_BIND_PORT")

	if gossipBindSet {
		asInt, err := strconv.Atoi(gossipBind)
		if err != nil {
			return cfg, fmt.Errorf("parse CLUSTER_GOSSIP_BIND_PORT as int: %w", err)
		}
		cfg.GossipBindPort = asInt
	} else {
		cfg.GossipBindPort = DefaultGossipBindPort
	}

	if dataBindSet {
		asInt, err := strconv.Atoi(dataBind)
		if err != nil {
			return cfg, fmt.Errorf("parse CLUSTER_DATA_BIND_PORT as int: %w", err)
		}
		cfg.DataBindPort = asInt
	} else {
		// it is convention in this server that the data bind point is
		// equal to the gossip bind port + 1
		cfg.DataBindPort = cfg.GossipBindPort + 1
	}

	basicAuthUsername := os.Getenv("CLUSTER_BASIC_AUTH_USERNAME")
	basicAuthPassword := os.Getenv("CLUSTER_BASIC_AUTH_PASSWORD")

	cfg.AuthConfig = cluster.AuthConfig{
		BasicAuth: cluster.BasicAuth{
			Username: basicAuthUsername,
			Password: basicAuthPassword,
			SendOnly: configRuntime.NewDynamicValue(false),
		},
	}

	cfg.MemberlistFastFailureDetection = entcfg.Enabled(os.Getenv("MEMBERLIST_FAST_FAILURE_DETECTION")) || entcfg.Enabled(os.Getenv("FAST_FAILURE_DETECTION")) // backward compatibility

	// MAINTENANCE_NODES is experimental and subject to removal/change. It is an optional, comma
	// separated list of hostnames that are in maintenance mode. In maintenance mode, the node will
	// return an error for all data requests, but will still participate in the raft cluster and
	// schema operations. This can be helpful is a node is too overwhelmed by startup tasks to handle
	// data requests and you need to start up the node to give it time to "catch up". Note that in
	// general one should not use the MaintenanceNodes field directly, but since we don't have
	// access to the State here and the cluster has not yet initialized, we have to set it here.

	// avoid the case where strings.Split creates a slice with only the empty string as I think
	// that will be confusing for future code. eg ([]string{""}) instead of an empty slice ([]string{}).
	// https://go.dev/play/p/3BDp1vhbkYV shows len(1) when m = "".
	cfg.MaintenanceNodes = []string{}
	if m := os.Getenv("MAINTENANCE_NODES"); m != "" {
		for _, node := range strings.Split(m, ",") {
			if node != "" {
				cfg.MaintenanceNodes = append(cfg.MaintenanceNodes, node)
			}
		}
	}

	return cfg, nil
}

const (
	indexRangeableInMemoryEnv = "INDEX_RANGEABLE_IN_MEMORY"
	indexFilterableMMapEnv    = "INDEX_FILTERABLE_MMAP"
)

// parseIndexRangeableInMemory reads INDEX_RANGEABLE_IN_MEMORY as
// parseIndexCollectionProps does, and also reads a value [entcfg.Enabled] accepts
// as [AllCollections]. It asks first, since "True" matches [schema.ClassNameRegexCore].
func parseIndexRangeableInMemory(p *collectionPropsTenantsParser, v string,
) (map[string][]string, error) {
	if entcfg.Enabled(v) {
		v = AllCollections
	} else if v != AllCollections && !strings.ContainsAny(v, ":;") &&
		!p.regexpCollection.MatchString(v) {
		// Naming no collection leaves the index off, so "false" and "2" still start.
		return nil, nil
	}
	return parseIndexCollectionProps(p, indexRangeableInMemoryEnv, v)
}

// parseIndexCollectionProps parses v, the value of the variable env names, in the
// shape "Col1:prop1,prop2;Col2:*" or "acme:Col1:prop1", or as [AllCollections] alone.
func parseIndexCollectionProps(p *collectionPropsTenantsParser, env, v string,
) (map[string][]string, error) {
	if v == AllCollections {
		return map[string][]string{AllCollections: {AllProperties}}, nil
	}

	cpts, err := p.parse(v)
	if err != nil {
		return nil, fmt.Errorf("parse %s as class with props: %w", env, err)
	}

	// A tenant is refused, since the setting is resolved per collection. A bare
	// collection is refused rather than read as every property, since
	// REINDEX_INDEXES_AT_STARTUP reads the same string as no properties.
	props := make(map[string][]string, len(cpts))
	for _, cpt := range cpts {
		if len(cpt.Tenants) > 0 {
			return nil, fmt.Errorf("%s takes no tenants, and %q names %d: the setting "+
				"applies to every shard, so it covers every tenant of a collection or none",
				env, cpt.Collection, len(cpt.Tenants))
		}
		if len(cpt.Props) == 0 {
			return nil, fmt.Errorf("%s names %q with no properties: list them, or write %q "+
				"for every property it has", env, cpt.Collection, cpt.Collection+":"+AllProperties)
		}
		if err := validatePropNames(cpt.Props); err != nil {
			return nil, fmt.Errorf("%s names %q: %w", env, cpt.Collection, err)
		}
		props[cpt.Collection] = cpt.Props
	}
	return props, nil
}

/*
parses variable of format "[ns1:]colName1:propNames1:tenantNames1;[ns2:]colName2:propNames2:tenantNames2"
propNames = prop1,prop2,...
tenantNames = tenant1,tenant2,...
A first part matching the namespace name format is a namespace, e.g. "acme:ColName1:propName1".

examples:
  - collection:
    "ColName1"
    "ColName1;ColName2"
  - collection + properties:
    "ColName1:propName1"
    "ColName1:propName1,propName2;ColName2:propName3"
  - collection + properties + tenants/shards:
    "ColName1:propName1:tenantName1,tenantName2"
    "ColName1:propName1:tenantName1,tenantName2;ColName2:propName2,propName3:tenantName3"
  - collection + tenants/shards:
    "ColName1::tenantName1"
    "ColName1::tenantName1,tenantName2;ColName2::tenantName3"
  - namespaced collection, in any of the forms above:
    "acme:ColName1:propName1"

A property may be given as "*". Each consumer either reads it as every property
of the collection or refuses it.
*/
// AllProperties stands for every property of the collection carrying it. No
// property can be named this, so it is never ambiguous.
const AllProperties = "*"

// AllCollections, given as a whole value, stands for every property of every
// collection, and is the key that value is stored under.
const AllCollections = "*"

type collectionPropsTenantsParser struct {
	regexpCollection *regexp.Regexp
	regexpProp       *regexp.Regexp
	regexpTenant     *regexp.Regexp
	regexpNamespace  *regexp.Regexp
}

func newCollectionPropsTenantsParser() *collectionPropsTenantsParser {
	return &collectionPropsTenantsParser{
		regexpCollection: regexp.MustCompile(`^` + schema.ClassNameRegexCore + `$`),
		regexpProp: regexp.MustCompile(`^(` + schema.PropertyNameRegex + `|` +
			regexp.QuoteMeta(AllProperties) + `)$`),
		regexpTenant:    regexp.MustCompile(`^` + schema.ShardNameRegexCore + `$`),
		regexpNamespace: regexp.MustCompile(`^` + schema.NamespaceNameRegexCore + `$`),
	}
}

func (p *collectionPropsTenantsParser) parse(v string) ([]CollectionPropsTenants, error) {
	if v = strings.TrimSpace(v); v == "" {
		return []CollectionPropsTenants{}, nil
	}

	split := strings.Split(v, ";")
	count := len(split)
	cpts := make([]CollectionPropsTenants, 0, count)
	uniqMapIdx := make(map[string]int, count)

	ec := errorcompounder.New()
	for _, single := range split {
		if single = strings.TrimSpace(single); single != "" {
			if cpt, err := p.parseSingle(single); err != nil {
				ec.Add(fmt.Errorf("parse '%s': %w", single, err))
			} else {
				if prevIdx, ok := uniqMapIdx[cpt.Collection]; ok {
					merged, err := p.mergeCpt(cpts[prevIdx], cpt)
					if err != nil {
						ec.Add(err)
					} else {
						cpts[prevIdx] = merged
					}
				} else {
					uniqMapIdx[cpt.Collection] = len(cpts)
					cpts = append(cpts, cpt)
				}
			}
		}
	}

	return cpts, ec.ToError()
}

// parseSingle parses "[<namespace>:]<Collection>[:<props>[:<tenants>]]". The first part
// is a namespace when it matches [schema.NamespaceNameRegexCore], which no collection
// does, since a collection starts with an uppercase letter.
func (p *collectionPropsTenantsParser) parseSingle(single string) (CollectionPropsTenants, error) {
	first, rest, found := strings.Cut(single, schema.NamespaceSeparator)
	if namespace := strings.TrimSpace(first); found && p.regexpNamespace.MatchString(namespace) {
		cpt, err := p.parseUnqualified(rest)
		if err != nil {
			return cpt, fmt.Errorf("'%s' read as a namespace, since a collection starts "+
				"with an uppercase letter: %w", namespace, err)
		}
		cpt.Collection = namespace + schema.NamespaceSeparator + cpt.Collection
		return cpt, nil
	}
	return p.parseUnqualified(single)
}

func (p *collectionPropsTenantsParser) parseUnqualified(single string) (CollectionPropsTenants, error) {
	split := strings.Split(single, ":")
	empty := CollectionPropsTenants{}

	switch count := len(split); count {
	case 1:
		collection, err := p.parseCollection(split[0])
		if err != nil {
			return empty, err
		}
		return CollectionPropsTenants{Collection: collection}, nil

	case 2:
		collection, err := p.parseCollection(split[0])
		if err != nil {
			return empty, err
		}
		props, err := p.parseProps(split[1])
		if err != nil {
			return empty, err
		}
		return CollectionPropsTenants{Collection: collection, Props: props}, nil

	case 3:
		collection, err := p.parseCollection(split[0])
		if err != nil {
			return empty, err
		}
		props, err := p.parseProps(split[1])
		if err != nil {
			return empty, err
		}
		tenants, err := p.parseTenants(split[2])
		if err != nil {
			return empty, err
		}
		return CollectionPropsTenants{Collection: collection, Props: props, Tenants: tenants}, nil

	default:
		return empty, fmt.Errorf("too many parts in '%s'. Expected 1-3, got %d", single, count)
	}
}

func (p *collectionPropsTenantsParser) parseCollection(collection string) (string, error) {
	collection = strings.TrimSpace(collection)
	if collection == "" {
		return "", fmt.Errorf("missing collection name")
	}
	if !p.regexpCollection.MatchString(collection) {
		return "", fmt.Errorf("invalid collection name '%s'. Does not match regexp", collection)
	}
	return collection, nil
}

func (p *collectionPropsTenantsParser) parseProps(propsStr string) ([]string, error) {
	return p.parseElems(propsStr, p.regexpProp, "invalid property name '%s'. Does not match regexp")
}

func (p *collectionPropsTenantsParser) parseTenants(tenantsStr string) ([]string, error) {
	return p.parseElems(tenantsStr, p.regexpTenant, "invalid tenant/shard name '%s'. Does not match regexp")
}

func (p *collectionPropsTenantsParser) parseElems(str string, reg *regexp.Regexp, errMsg string) ([]string, error) {
	split := strings.Split(str, ",")
	count := len(split)
	elems := make([]string, 0, count)
	uniqMap := make(map[string]struct{}, count)

	ec := errorcompounder.New()
	for _, elem := range split {
		if elem = strings.TrimSpace(elem); elem != "" {
			if reg.MatchString(elem) {
				if _, ok := uniqMap[elem]; !ok {
					elems = append(elems, elem)
					uniqMap[elem] = struct{}{}
				}
			} else {
				ec.Add(fmt.Errorf(errMsg, elem))
			}
		}
	}

	if len(elems) == 0 {
		return nil, ec.ToError()
	}
	return elems, ec.ToError()
}

func (p *collectionPropsTenantsParser) mergeCpt(cptDst, cptSrc CollectionPropsTenants) (CollectionPropsTenants, error) {
	if cptDst.Collection != cptSrc.Collection {
		return cptDst, nil
	}
	// Merging would drop the empty side, leaving "Col:prop1;Col" reading as
	// "Col:prop1" though the two segments ask for different property sets.
	if (len(cptDst.Props) == 0) != (len(cptSrc.Props) == 0) {
		return cptDst, fmt.Errorf("collection '%s' is named both with and without a property list",
			cptDst.Collection)
	}
	cptDst.Props = p.mergeUniqueElems(cptDst.Props, cptSrc.Props)
	cptDst.Tenants = p.mergeUniqueElems(cptDst.Tenants, cptSrc.Tenants)
	return cptDst, nil
}

func (p *collectionPropsTenantsParser) mergeUniqueElems(uniqueA, uniqueB []string) []string {
	lA, lB := len(uniqueA), len(uniqueB)
	if lB == 0 {
		return uniqueA
	}
	if lA == 0 {
		return uniqueB
	}

	uniqMapA := make(map[string]struct{}, lA)
	for _, a := range uniqueA {
		uniqMapA[a] = struct{}{}
	}
	for _, b := range uniqueB {
		if _, ok := uniqMapA[b]; !ok {
			uniqueA = append(uniqueA, b)
		}
	}
	return uniqueA
}

func (c *Config) parseExportConfig() {
	if v, ok := os.LookupEnv("EXPORT_ENABLED"); ok {
		c.Export.Enabled = configRuntime.NewDynamicValue(entcfg.Enabled(v))
	} else if c.Export.Enabled == nil {
		c.Export.Enabled = configRuntime.NewDynamicValue(false)
	}

	if v, ok := os.LookupEnv("EXPORT_DEFAULT_BUCKET"); ok {
		c.Export.DefaultBucket = configRuntime.NewDynamicValue(strings.TrimSpace(v))
	} else if c.Export.DefaultBucket == nil {
		c.Export.DefaultBucket = configRuntime.NewDynamicValue("")
	}

	if v, ok := os.LookupEnv("EXPORT_DEFAULT_PATH"); ok {
		c.Export.DefaultPath = configRuntime.NewDynamicValue(strings.TrimSpace(v))
	} else if c.Export.DefaultPath == nil {
		c.Export.DefaultPath = configRuntime.NewDynamicValue("")
	}

	if entcfg.Enabled(os.Getenv("EXPORT_SKIP_ACCESS_CHECK")) {
		c.Export.SkipAccessCheck = true
	}
}

const (
	gcsModuleTransportEnv  = "GCS_MODULE_TRANSPORT"
	gcsModuleTransportHTTP = "http"
	gcsModuleTransportGRPC = "grpc"
)

func (c *Config) parseBackupGCSConfig() error {
	// An unset GCS_MODULE_TRANSPORT keeps whatever the config file set, an
	// explicit one overrides it in either direction.
	switch t := strings.TrimSpace(strings.ToLower(os.Getenv(gcsModuleTransportEnv))); t {
	case "": // keep the config file value
	case gcsModuleTransportHTTP:
		c.BackupGCS.UseGRPC = new(false)
	case gcsModuleTransportGRPC:
		c.BackupGCS.UseGRPC = new(true)
	default:
		return fmt.Errorf("%s must be %q or %q. Got: %v",
			gcsModuleTransportEnv, gcsModuleTransportHTTP, gcsModuleTransportGRPC, t)
	}

	// parseIntVerify always writes the default back, so seed it from the config
	// file value to keep an unset variable from overwriting it.
	connPool := DefaultBackupGCSGRPCConnPool
	if c.BackupGCS.GRPCConnPool != 0 {
		connPool = c.BackupGCS.GRPCConnPool
	}
	if err := parseIntVerify("GCS_MODULE_GRPC_CONN_POOL", connPool,
		func(val int) { c.BackupGCS.GRPCConnPool = val },
		validateBackupGCSConnPool); err != nil {
		return err
	}

	return nil
}

func (c *Config) parseBatchStreamConfig() error {
	if os.Getenv("BATCH_STREAM_GATE_RATIO") != "" {
		if err := parsePercentage("BATCH_STREAM_GATE_RATIO",
			func(val float64) { c.BatchStream.gateRatio = &val }, 0); err != nil {
			return err
		}
	}

	if os.Getenv("BATCH_STREAM_ENGAGE_RATIO") != "" {
		if err := parsePercentage("BATCH_STREAM_ENGAGE_RATIO",
			func(val float64) { c.BatchStream.engageRatio = &val }, 0); err != nil {
			return err
		}
	}

	if v := os.Getenv("BATCH_STREAM_MAX_ACK_DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("parse BATCH_STREAM_MAX_ACK_DELAY as duration: %w", err)
		}
		if d < 0 {
			return fmt.Errorf("BATCH_STREAM_MAX_ACK_DELAY must be a duration of 0 or more. Got: %v", d)
		}
		c.BatchStream.maxAckDelay = &d
	}

	if os.Getenv("BATCH_STREAM_HOLD_SECONDS") != "" {
		if err := parseNonNegativeInt("BATCH_STREAM_HOLD_SECONDS",
			func(val int) { c.BatchStream.holdSeconds = &val }, 0); err != nil {
			return err
		}
	}

	if os.Getenv("BATCH_STREAM_WORKERS") != "" {
		if err := parseNonNegativeInt("BATCH_STREAM_WORKERS",
			func(val int) { c.BatchStream.workers = &val }, 0); err != nil {
			return err
		}
	}

	if c.BatchStream.GateRatio() <= c.BatchStream.EngageRatio() {
		return fmt.Errorf("BATCH_STREAM_GATE_RATIO (%v) must be above BATCH_STREAM_ENGAGE_RATIO (%v)",
			c.BatchStream.GateRatio(), c.BatchStream.EngageRatio())
	}

	return nil
}

func validateBackupGCSConnPool(val int, setting string) error {
	if val < 1 || val > MaxBackupGCSGRPCConnPool {
		return fmt.Errorf("%s must be an integer between 1 and %d. Got: %v", setting, MaxBackupGCSGRPCConnPool, val)
	}
	return nil
}

func validateBackupDedupeConvergenceTimeout(val time.Duration) error {
	if val < MinBackupDedupeConvergenceTimeout || val > MaxBackupDedupeConvergenceTimeout {
		return fmt.Errorf("duration between %s and %s expected, got %s", MinBackupDedupeConvergenceTimeout, MaxBackupDedupeConvergenceTimeout, val)
	}
	return nil
}

// SearchCapOrDefault returns v, or def when v was never resolved.
func SearchCapOrDefault(v, def int64) int64 {
	if v <= 0 {
		return def
	}
	return v
}

// resolveSearchCap resolves env var, then config file, then def; 0 falls through.
func resolveSearchCap(envName string, fileValue, def int64) (int64, error) {
	if fileValue < 0 {
		return 0, fmt.Errorf("%s must not be negative in the config file", strings.ToLower(envName))
	}
	resolved := fileValue
	if resolved <= 0 {
		resolved = def
	}
	if v := os.Getenv(envName); v != "" {
		asInt, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("parse %s as int: %w", envName, err)
		}
		if asInt < 0 {
			return 0, fmt.Errorf("%s must not be negative", envName)
		}
		if asInt > 0 {
			resolved = int64(asInt)
		}
	}
	return resolved, nil
}
