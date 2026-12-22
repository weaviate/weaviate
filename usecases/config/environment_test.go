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
	"encoding/base64"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/shutdownreport"
	"github.com/weaviate/weaviate/usecases/cluster"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/license"
)

const DefaultGoroutineFactor = 1.5

// wellFormedLicenseKey returns a key with the correct form for tests. It is
// not a real license.
func wellFormedLicenseKey() string {
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i)
	}
	return "wv8.lic_01ARZ3NDEKTSV4RRFFQ69G5FAV." + base64.RawURLEncoding.EncodeToString(seed)
}

func TestEnvironmentImportGoroutineFactor(t *testing.T) {
	factors := []struct {
		name            string
		goroutineFactor []string
		expected        float64
		expectedErr     bool
	}{
		{"Valid factor", []string{"1"}, 1, false},
		{"Low factor", []string{"0.5"}, 0.5, false},
		{"not given", []string{}, DefaultGoroutineFactor, false},
		{"High factor", []string{"5"}, 5, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.goroutineFactor) == 1 {
				t.Setenv("MAX_IMPORT_GOROUTINES_FACTOR", tt.goroutineFactor[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.MaxImportGoroutinesFactor)
			}
		})
	}
}

func TestEnvironmentSetFlushAfter_AllNames(t *testing.T) {
	factors := []struct {
		name        string
		flushAfter  []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"1"}, 1, false},
		{"not given", []string{}, DefaultPersistenceMemtablesFlushDirtyAfter, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"zero factor", []string{"0"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	envNames := []struct {
		name    string
		envName string
	}{
		{name: "fallback idle (1st)", envName: "PERSISTENCE_FLUSH_IDLE_MEMTABLES_AFTER"},
		{name: "fallback idle (2nd)", envName: "PERSISTENCE_MEMTABLES_FLUSH_IDLE_AFTER_SECONDS"},
		{name: "dirty", envName: "PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS"},
	}

	for _, n := range envNames {
		t.Run(n.name, func(t *testing.T) {
			for _, tt := range factors {
				t.Run(tt.name, func(t *testing.T) {
					if len(tt.flushAfter) == 1 {
						t.Setenv(n.envName, tt.flushAfter[0])
					}
					conf := Config{}
					err := FromEnv(&conf)

					if tt.expectedErr {
						require.NotNil(t, err)
					} else {
						require.Equal(t, tt.expected, conf.Persistence.MemtablesFlushDirtyAfter)
					}
				})
			}
		})
	}
}

func TestEnvironmentFlushConflictingValues(t *testing.T) {
	// if all 3 variable names are used, the newest variable name
	// should be taken into consideration
	os.Clearenv()
	t.Setenv("PERSISTENCE_FLUSH_IDLE_MEMTABLES_AFTER", "16")
	t.Setenv("PERSISTENCE_MEMTABLES_FLUSH_IDLE_AFTER_SECONDS", "17")
	t.Setenv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "18")
	conf := Config{}
	err := FromEnv(&conf)
	require.Nil(t, err)

	assert.Equal(t, 18, conf.Persistence.MemtablesFlushDirtyAfter)
}

func TestEnvironmentPersistence_dataPath(t *testing.T) {
	factors := []struct {
		name     string
		value    []string
		config   Config
		expected string
	}{
		{
			name:     "given",
			value:    []string{"/var/lib/weaviate"},
			config:   Config{},
			expected: "/var/lib/weaviate",
		},
		{
			name:  "given with config set",
			value: []string{"/var/lib/weaviate"},
			config: Config{
				Persistence: Persistence{
					DataPath: "/var/data/weaviate",
				},
			},
			expected: "/var/lib/weaviate",
		},
		{
			name:     "not given",
			value:    []string{},
			config:   Config{},
			expected: DefaultPersistenceDataPath,
		},
		{
			name:  "not given with config set",
			value: []string{},
			config: Config{
				Persistence: Persistence{
					DataPath: "/var/data/weaviate",
				},
			},
			expected: "/var/data/weaviate",
		},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_DATA_PATH", tt.value[0])
			}
			conf := tt.config
			err := FromEnv(&conf)
			require.Nil(t, err)
			require.Equal(t, tt.expected, conf.Persistence.DataPath)
		})
	}
}

func TestEnvironmentDropVectorReconcileInterval(t *testing.T) {
	tests := []struct {
		name        string
		value       []string
		expected    time.Duration
		expectedErr bool
	}{
		{"valid", []string{"5"}, 5 * time.Second, false},
		{"not given", []string{}, DefaultDropVectorReconcileInterval, false},
		{"zero", []string{"0"}, -1, true},
		{"negative", []string{"-30"}, -1, true},
		{"not parsable", []string{"garbage"}, -1, true},
		// Above the cap: unchecked, seconds*time.Second would overflow negative
		// and the reconcile loop would spin flat out.
		{"over the cap", []string{"10000000000"}, -1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, conf.DistributedTasks.DropVectorReconcileInterval)
			}
		})
	}
}

func TestEnvironmentBannerInterval(t *testing.T) {
	tests := []struct {
		name        string
		value       []string
		preset      time.Duration // as the config file would set it
		expected    time.Duration
		expectedErr bool
	}{
		{name: "valid", value: []string{"48h"}, expected: 48 * time.Hour},
		// Zero means "not set" to the repeater, which falls back to its default.
		{name: "not given", value: []string{}, expected: 0},
		{name: "below the floor is clamped", value: []string{"1m"}, expected: time.Hour},
		{name: "config file value below the floor is clamped", preset: time.Minute, expected: time.Hour},
		{name: "config file value above the floor is kept", preset: 2 * time.Hour, expected: 2 * time.Hour},
		{name: "env wins over the config file", value: []string{"48h"}, preset: time.Minute, expected: 48 * time.Hour},
		{name: "not parsable", value: []string{"garbage"}, expected: -1, expectedErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("BANNER_INTERVAL", tt.value[0])
			}
			conf := Config{BannerInterval: tt.preset}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, conf.BannerInterval)
			}
		})
	}
}

// TestEnvironmentDistributedTasksIntervals pins the caps on the two sibling
// DTM knobs: unchecked, seconds*time.Second (hours*time.Hour) overflows into
// a negative duration — the tick interval panics time.NewTicker after boot,
// and a negative TTL silently expires every completed task record.
func TestEnvironmentDistributedTasksIntervals(t *testing.T) {
	tests := []struct {
		name        string
		env         string
		value       []string
		expected    time.Duration
		read        func(c *Config) time.Duration
		expectedErr bool
	}{
		{
			name: "tick valid", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS",
			value: []string{"5"}, expected: 5 * time.Second,
			read: func(c *Config) time.Duration { return c.DistributedTasks.SchedulerTickInterval },
		},
		{
			name: "tick not given", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS",
			value: []string{}, expected: DefaultDistributedTasksSchedulerTickInterval,
			read: func(c *Config) time.Duration { return c.DistributedTasks.SchedulerTickInterval },
		},
		{name: "tick zero", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS", value: []string{"0"}, expectedErr: true},
		{name: "tick negative", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS", value: []string{"-30"}, expectedErr: true},
		{name: "tick over the cap", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS", value: []string{"10000000000"}, expectedErr: true},
		{
			name: "ttl valid", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS",
			value: []string{"48"}, expected: 48 * time.Hour,
			read: func(c *Config) time.Duration { return c.DistributedTasks.CompletedTaskTTL },
		},
		{
			name: "ttl not given", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS",
			value: []string{}, expected: DefaultDistributedTasksCompletedTaskTTL,
			read: func(c *Config) time.Duration { return c.DistributedTasks.CompletedTaskTTL },
		},
		{
			// 0 is the "clean completed tasks on the next tick" sentinel.
			name: "ttl zero", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS",
			value: []string{"0"}, expected: 0,
			read: func(c *Config) time.Duration { return c.DistributedTasks.CompletedTaskTTL },
		},
		{name: "ttl negative", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS", value: []string{"-1"}, expectedErr: true},
		{name: "ttl over the cap", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS", value: []string{"10000000000"}, expectedErr: true},
		// Exact bounds of validateIntRange: the cap itself passes, cap+1 fails.
		{
			name: "tick lower bound", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS",
			value: []string{"1"}, expected: time.Second,
			read: func(c *Config) time.Duration { return c.DistributedTasks.SchedulerTickInterval },
		},
		{
			name: "tick at the cap", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS",
			value: []string{"604800"}, expected: 604800 * time.Second,
			read: func(c *Config) time.Duration { return c.DistributedTasks.SchedulerTickInterval },
		},
		{name: "tick just over the cap", env: "DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS", value: []string{"604801"}, expectedErr: true},
		{
			name: "ttl at the cap", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS",
			value: []string{"87600"}, expected: 87600 * time.Hour,
			read: func(c *Config) time.Duration { return c.DistributedTasks.CompletedTaskTTL },
		},
		{name: "ttl just over the cap", env: "DISTRIBUTED_TASKS_COMPLETED_TASK_TTL_HOURS", value: []string{"87601"}, expectedErr: true},
		{
			name: "reconcile lower bound", env: "DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS",
			value: []string{"1"}, expected: time.Second,
			read: func(c *Config) time.Duration { return c.DistributedTasks.DropVectorReconcileInterval },
		},
		{
			name: "reconcile at the cap", env: "DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS",
			value: []string{"604800"}, expected: 604800 * time.Second,
			read: func(c *Config) time.Duration { return c.DistributedTasks.DropVectorReconcileInterval },
		},
		{name: "reconcile just over the cap", env: "DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS", value: []string{"604801"}, expectedErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv(tt.env, tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, tt.read(&conf))
			}
		})
	}
}

func TestEnvironmentLSMAccessStrategy(t *testing.T) {
	tests := []struct {
		name     string
		value    []string
		config   Config
		expected bool
	}{
		{name: "not given defaults to pread", value: []string{}, expected: true},
		{name: "empty defaults to pread", value: []string{""}, expected: true},
		{name: "pread", value: []string{"pread"}, expected: true},
		{name: "mmap", value: []string{"mmap"}, expected: false},
		{name: "unknown value falls back to pread", value: []string{"MMAP"}, expected: true},
		{
			name:     "mmap does not override avoid_mmap from config",
			value:    []string{"mmap"},
			config:   Config{AvoidMmap: true},
			expected: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setenv registers the restore, so the unset case is isolated from the process env
			t.Setenv("PERSISTENCE_LSM_ACCESS_STRATEGY", "")
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_LSM_ACCESS_STRATEGY", tt.value[0])
			} else {
				require.NoError(t, os.Unsetenv("PERSISTENCE_LSM_ACCESS_STRATEGY"))
			}
			conf := tt.config
			require.NoError(t, FromEnv(&conf))
			assert.Equal(t, tt.expected, conf.AvoidMmap)
		})
	}
}

func TestEnvironmentMemtable_MaxSize(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"100"}, 100, false},
		{"not given", []string{}, DefaultPersistenceMemtablesMaxSize, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"zero factor", []string{"0"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_MEMTABLES_MAX_SIZE_MB", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Persistence.MemtablesMaxSizeMB)
			}
		})
	}
}

func TestEnvironmentMemtable_MinDuration(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"100"}, 100, false},
		{"not given", []string{}, DefaultPersistenceMemtablesMinDuration, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"zero factor", []string{"0"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_MEMTABLES_MIN_ACTIVE_DURATION_SECONDS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Persistence.MemtablesMinActiveDurationSeconds)
			}
		})
	}
}

func TestEnvironmentMemtable_MaxDuration(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"100"}, 100, false},
		{"not given", []string{}, DefaultPersistenceMemtablesMaxDuration, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"zero factor", []string{"0"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_MEMTABLES_MAX_ACTIVE_DURATION_SECONDS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Persistence.MemtablesMaxActiveDurationSeconds)
			}
		})
	}
}

func TestEnvironmentLazyLoadShardCountThreshold(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		expected    int
		expectError bool
	}{
		{"custom value", "5000", 5000, false},
		{"default when not set", "", DefaultLazyLoadShardCountThreshold, false},
		{"invalid string", "not-a-number", 0, true},
		{"negative rejected", "-1", 0, true},
		{"zero is valid", "0", 0, false},
		{"one is valid", "1", 1, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("LAZY_LOAD_SHARD_COUNT_THRESHOLD", "")

			if tt.value != "" {
				t.Setenv("LAZY_LOAD_SHARD_COUNT_THRESHOLD", tt.value)
			}

			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, conf.LazyLoadShardCountThreshold)
				if tt.name == "zero is valid" {
					require.NotNil(t, conf.EnableLazyLoadShards)
					assert.True(t, *conf.EnableLazyLoadShards)
				}
			}
		})
	}
}

func intPtr(v int) *int { return &v }

func TestEnvironmentQueryBitmapBufsMaxMemory(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		expected *int
	}{
		{"unset leaves nil for the budget to derive", "", nil},
		{"zero is kept to turn the tier off", "0", intPtr(0)},
		{"set is parsed", "256MiB", intPtr(256 << 20)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(queryBitmapBufsMaxMemoryEnv, tt.value)

			conf := Config{}
			require.NoError(t, FromEnv(&conf))
			assert.Equal(t, tt.expected, conf.QueryBitmapBufsMaxMemory)
		})
	}
}

func TestConfigFileQueryBitmapBufsMaxMemorySurvivesFromEnv(t *testing.T) {
	tests := []struct {
		name     string
		fileName string
		content  string
		env      string
		expected *int
		errMsg   string
	}{
		{name: "yaml missing key", fileName: "c.yaml", content: "query_bitmap_bufs_max_buf_size: 1\n"},
		{name: "yaml zero", fileName: "c.yaml", content: "query_bitmap_bufs_max_memory: 0\n", expected: intPtr(0)},
		{name: "json zero", fileName: "c.json", content: `{"query_bitmap_bufs_max_memory": 0}`, expected: intPtr(0)},
		{
			name: "env overrides the file", fileName: "c.yaml", content: "query_bitmap_bufs_max_memory: 0\n",
			env: "256MiB", expected: intPtr(256 << 20),
		},
		{
			name: "negative is refused", fileName: "c.yaml", content: "query_bitmap_bufs_max_memory: -1\n",
			expected: intPtr(-1), errMsg: "QUERY_BITMAP_BUFS_MAX_MEMORY must be an integer greater than or equal 0. Got -1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(queryBitmapBufsMaxMemoryEnv, tt.env)

			conf, err := (&WeaviateConfig{}).parseConfigFile([]byte(tt.content), tt.fileName)
			require.NoError(t, err)
			require.NoError(t, FromEnv(&conf))
			assert.Equal(t, tt.expected, conf.QueryBitmapBufsMaxMemory)

			err = conf.validateQueryBitmapBufsMaxMemory()
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestQueryBitmapBufsIdleBudget(t *testing.T) {
	const (
		mib = int64(1) << 20
		gib = int64(1) << 30
	)
	tests := []struct {
		name           string
		configured     *int
		memLimit       int64
		expectedBudget int
		expectedSource string
		expectedAbove  bool
	}{
		{"configured zero turns the tier off", intPtr(0), 100 * gib, 0, "configured", false},
		{"configured below the floor", intPtr(1 << 20), 100 * gib, 1 << 20, "configured", false},
		{"configured above the cap", intPtr(2 << 30), 100 * gib, 2 << 30, "configured", false},
		{"configured above the soft limit", intPtr(4 << 30), 2 * gib, 4 << 30, "configured", true},
		{"configured exactly the soft limit", intPtr(2 << 30), 2 * gib, 2 << 30, "configured", false},
		{"configured with no soft limit", intPtr(4 << 30), math.MaxInt64, 4 << 30, "configured", false},
		{"no soft limit", nil, math.MaxInt64, 1 << 27, "floor", false},
		{"share below the floor", nil, 4 * gib, 1 << 27, "floor", false},
		{"share exactly the floor", nil, 12800 * mib, 1 << 27, "derived", false},
		{"share between floor and cap", nil, 50 * gib, 512 << 20, "derived", false},
		{"share exactly the cap", nil, 100 * gib, 1 << 30, "derived", false},
		{"share above the cap", nil, 400 * gib, 1 << 30, "cap", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			budget, source, above := QueryBitmapBufsIdleBudget(tt.configured, tt.memLimit)
			assert.Equal(t, tt.expectedBudget, budget)
			assert.Equal(t, tt.expectedSource, source)
			assert.Equal(t, tt.expectedAbove, above, "a budget is above the soft limit only when larger than it")
		})
	}
}

func TestEnvironmentBM25FilterTombMergeGateRatio(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		expected    float64
		expectError bool
	}{
		{"default when unset", "", DefaultBM25FilterTombMergeGateRatio, false},
		{"explicit 1", "1", 1, false},
		{"zero always merges", "0", 0, false},
		{"custom ratio", "2.5", 2.5, false},
		{"plus inf disables the fold", "+Inf", math.Inf(1), false},
		{"inf lowercase", "inf", math.Inf(1), false},
		{"negative rejected", "-1", 0, true},
		{"NaN rejected", "NaN", 0, true},
		{"unparseable rejected", "abc", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("BM25_FILTER_TOMBSTONE_MERGE_GATE_RATIO", tt.value)

			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, conf.BM25FilterTombMergeGateRatio.Get())
			}
		})
	}
}

func TestBM25GateRatioRuntimeValidation(t *testing.T) {
	// The env value is validated at startup; NewDynamicValueWithValidation carries
	// the same validator, so runtime config updates via SetValue are rejected too.
	conf := Config{}
	require.NoError(t, FromEnv(&conf))
	dv := conf.BM25FilterTombMergeGateRatio
	require.NotNil(t, dv)
	require.Equal(t, DefaultBM25FilterTombMergeGateRatio, dv.Get())

	// valid runtime updates apply
	require.NoError(t, dv.SetValue(2.5))
	assert.Equal(t, 2.5, dv.Get())
	require.NoError(t, dv.SetValue(math.Inf(1)))

	// invalid runtime updates are rejected; the last valid value is retained
	require.Error(t, dv.SetValue(-1))
	require.Error(t, dv.SetValue(math.NaN()))
	assert.Equal(t, math.Inf(1), dv.Get())
}

func TestEnvironmentDisableLazyLoadShardsBackwardCompat(t *testing.T) {
	t.Run("DISABLE_LAZY_LOAD_SHARDS=true sets EnableLazyLoadShards=false", func(t *testing.T) {
		t.Setenv("DISABLE_LAZY_LOAD_SHARDS", "true")
		t.Setenv("LAZY_LOAD_SHARD_COUNT_THRESHOLD", "")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		require.NotNil(t, conf.EnableLazyLoadShards)
		assert.False(t, *conf.EnableLazyLoadShards)
	})

	t.Run("DISABLE_LAZY_LOAD_SHARDS=true coexists with explicit LAZY_LOAD_SHARD_COUNT_THRESHOLD", func(t *testing.T) {
		t.Setenv("DISABLE_LAZY_LOAD_SHARDS", "true")
		t.Setenv("LAZY_LOAD_SHARD_COUNT_THRESHOLD", "500")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		require.NotNil(t, conf.EnableLazyLoadShards)
		assert.False(t, *conf.EnableLazyLoadShards)
		assert.Equal(t, 500, conf.LazyLoadShardCountThreshold)
	})
}

func TestEnvironmentBackupMaxIndividualFiles(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		expected int
		wantErr  bool
	}{
		{name: "unset uses the default", value: "", expected: DefaultBackupMaxIndividualFiles},
		{name: "valid value is parsed", value: "250", expected: 250},
		{name: "one is the smallest accepted value", value: "1", expected: 1},
		{name: "zero is rejected", value: "0", wantErr: true},
		{name: "negative is rejected", value: "-1", wantErr: true},
		{name: "non-numeric is rejected", value: "many", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BACKUP_MAX_INDIVIDUAL_FILES", tc.value)

			conf := Config{}
			err := FromEnv(&conf)
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "BACKUP_MAX_INDIVIDUAL_FILES")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expected, conf.Backup.MaxIndividualFiles.Get())
		})
	}
}

func TestEnvironmentSkipAccessCheck(t *testing.T) {
	t.Run("unset defaults to false for both", func(t *testing.T) {
		t.Setenv("BACKUP_SKIP_ACCESS_CHECK", "")
		t.Setenv("EXPORT_SKIP_ACCESS_CHECK", "")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		assert.False(t, conf.Backup.SkipAccessCheck)
		assert.False(t, conf.Export.SkipAccessCheck)
	})

	t.Run("BACKUP_SKIP_ACCESS_CHECK toggles only backup", func(t *testing.T) {
		t.Setenv("BACKUP_SKIP_ACCESS_CHECK", "true")
		t.Setenv("EXPORT_SKIP_ACCESS_CHECK", "")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		assert.True(t, conf.Backup.SkipAccessCheck)
		assert.False(t, conf.Export.SkipAccessCheck)
	})

	t.Run("EXPORT_SKIP_ACCESS_CHECK toggles only export", func(t *testing.T) {
		t.Setenv("BACKUP_SKIP_ACCESS_CHECK", "")
		t.Setenv("EXPORT_SKIP_ACCESS_CHECK", "true")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		assert.False(t, conf.Backup.SkipAccessCheck)
		assert.True(t, conf.Export.SkipAccessCheck)
	})

	t.Run("both set toggles both independently", func(t *testing.T) {
		t.Setenv("BACKUP_SKIP_ACCESS_CHECK", "true")
		t.Setenv("EXPORT_SKIP_ACCESS_CHECK", "true")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		assert.True(t, conf.Backup.SkipAccessCheck)
		assert.True(t, conf.Export.SkipAccessCheck)
	})
}

func TestEnvironmentBackupGCS(t *testing.T) {
	tests := []struct {
		name     string
		start    BackupGCS
		env      map[string]string
		expected BackupGCS
		wantErr  string
	}{
		{
			name:     "unset leaves the transport unset, which means grpc",
			expected: BackupGCS{GRPCConnPool: DefaultBackupGCSGRPCConnPool},
		},
		{
			name:     "empty leaves the transport unset, which means grpc",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": ""},
			expected: BackupGCS{GRPCConnPool: DefaultBackupGCSGRPCConnPool},
		},
		{
			name:     "http",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "http"},
			expected: BackupGCS{UseGRPC: new(false), GRPCConnPool: DefaultBackupGCSGRPCConnPool},
		},
		{
			name:     "grpc",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "grpc"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: DefaultBackupGCSGRPCConnPool},
		},
		{
			name:     "transport is case insensitive and trimmed",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": " gRPC "},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: DefaultBackupGCSGRPCConnPool},
		},
		{
			name:    "unknown transport is rejected",
			env:     map[string]string{"GCS_MODULE_TRANSPORT": "https"},
			wantErr: `GCS_MODULE_TRANSPORT must be "http" or "grpc". Got: https`,
		},
		{
			name:     "connection pool overrides the default",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "grpc", "GCS_MODULE_GRPC_CONN_POOL": "16"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 16},
		},
		{
			name:     "connection pool of one is accepted",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "grpc", "GCS_MODULE_GRPC_CONN_POOL": "1"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 1},
		},
		{
			name:     "connection pool at the cap is accepted",
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "grpc", "GCS_MODULE_GRPC_CONN_POOL": "64"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: MaxBackupGCSGRPCConnPool},
		},
		{
			name:    "connection pool of zero is rejected",
			env:     map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "0"},
			wantErr: "GCS_MODULE_GRPC_CONN_POOL must be an integer between 1 and 64. Got: 0",
		},
		{
			name:    "negative connection pool is rejected",
			env:     map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "-1"},
			wantErr: "GCS_MODULE_GRPC_CONN_POOL must be an integer between 1 and 64",
		},
		{
			name:    "connection pool past the cap is rejected",
			env:     map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "65"},
			wantErr: "GCS_MODULE_GRPC_CONN_POOL must be an integer between 1 and 64",
		},
		{
			name:    "absurd connection pool is rejected",
			env:     map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "9223372036854775807"},
			wantErr: "GCS_MODULE_GRPC_CONN_POOL must be an integer between 1 and 64",
		},
		{
			name:    "non-numeric connection pool is rejected",
			env:     map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "many"},
			wantErr: "parse GCS_MODULE_GRPC_CONN_POOL as int",
		},
		{
			name:     "unset transport keeps the config file value",
			start:    BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
		},
		{
			name:     "empty transport keeps the config file value",
			start:    BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
			env:      map[string]string{"GCS_MODULE_TRANSPORT": ""},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
		},
		{
			name:     "a config file pinned to http stays on http",
			start:    BackupGCS{UseGRPC: new(false), GRPCConnPool: 32},
			expected: BackupGCS{UseGRPC: new(false), GRPCConnPool: 32},
		},
		{
			name:     "http overrides the config file transport",
			start:    BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "http"},
			expected: BackupGCS{UseGRPC: new(false), GRPCConnPool: 32},
		},
		{
			name:     "grpc overrides the config file transport",
			start:    BackupGCS{UseGRPC: new(false), GRPCConnPool: 32},
			env:      map[string]string{"GCS_MODULE_TRANSPORT": "grpc"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
		},
		{
			name:     "connection pool overrides the config file value",
			start:    BackupGCS{UseGRPC: new(true), GRPCConnPool: 32},
			env:      map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "16"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 16},
		},
		{
			name:     "config file connection pool out of range is left for validation",
			start:    BackupGCS{UseGRPC: new(true), GRPCConnPool: 100},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 100},
		},
		{
			name:     "connection pool overrides an out of range config file value",
			start:    BackupGCS{UseGRPC: new(true), GRPCConnPool: 100},
			env:      map[string]string{"GCS_MODULE_GRPC_CONN_POOL": "8"},
			expected: BackupGCS{UseGRPC: new(true), GRPCConnPool: 8},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, key := range []string{"GCS_MODULE_TRANSPORT", "GCS_MODULE_GRPC_CONN_POOL"} {
				t.Setenv(key, tt.env[key])
			}

			conf := Config{BackupGCS: tt.start}
			err := FromEnv(&conf)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expected, conf.BackupGCS)
		})
	}
}

func TestEnvironmentLazyLoadShardSizeThreshold(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		expected    float64
		expectError bool
	}{
		{"custom value", "50.5", 50.5, false},
		{"default when not set", "", DefaultLazyLoadShardSizeThresholdGB, false},
		{"invalid string", "not-a-number", 0, true},
		{"negative rejected", "-1", 0, true},
		{"zero is valid", "0", 0, false},
		{"large value", "1000", 1000.0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Ensure hermetic behavior regardless of outer environment
			t.Setenv("LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB", "")

			if tt.value != "" {
				t.Setenv("LAZY_LOAD_SHARD_SIZE_THRESHOLD_GB", tt.value)
			}

			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, conf.LazyLoadShardSizeThresholdGB)
			}
		})
	}
}

func TestEnvironmentLazyLoadShardWarmupMinObjects(t *testing.T) {
	tests := []struct {
		name string
		// preset mirrors a value coming from the config file, which is parsed
		// before FromEnv runs.
		preset      int64
		value       string
		expected    int64
		expectedErr bool
	}{
		{name: "unset keeps the zero value", value: "", expected: 0},
		{name: "negative turns the sweep off", value: "-1", expected: -1},
		{name: "zero sweeps every non-empty shard", value: "0", expected: 0},
		{name: "positive sets a threshold", value: "1000", expected: 1000},
		{name: "unparsable value is rejected", value: "not-an-int", expectedErr: true},
		{name: "config file value survives an unset env var", preset: 500, value: "", expected: 500},
		{name: "env var overrides the config file", preset: 500, value: "-1", expected: -1},
		{name: "zero overrides a config-file threshold", preset: 500, value: "0", expected: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Ensure hermetic behavior regardless of outer environment
			t.Setenv("LAZY_LOAD_SHARD_WARMUP_MIN_OBJECTS", "")

			if tt.value != "" {
				t.Setenv("LAZY_LOAD_SHARD_WARMUP_MIN_OBJECTS", tt.value)
			}

			conf := Config{LazyLoadShardWarmupMinObjects: tt.preset}
			err := FromEnv(&conf)
			if tt.expectedErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expected, conf.LazyLoadShardWarmupMinObjects)
		})
	}
}

func TestEnvironmentHaltForTransferTimeout(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		expected    time.Duration
		expectedErr bool
	}{
		{name: "default", expected: DefaultHaltForTransferTimeout},
		{name: "configured", value: "30m", expected: 30 * time.Minute},
		{name: "invalid", value: "not-a-duration", expectedErr: true},
		{name: "zero", value: "0s", expectedErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("HALT_FOR_TRANSFER_TIMEOUT", tt.value)

			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.expected, conf.HaltForTransferTimeout)
		})
	}
}

func TestEnvironmentShutdownLog(t *testing.T) {
	after := func(c Config) any { return c.ShutdownLog.HeartbeatAfter }
	interval := func(c Config) any { return c.ShutdownLog.HeartbeatInterval }
	drain := func(c Config) any { return c.ShutdownLog.Thresholds.ClientDrain }
	internalClose := func(c Config) any { return c.ShutdownLog.Thresholds.InternalClose }
	db := func(c Config) any { return c.ShutdownLog.Thresholds.DB }
	total := func(c Config) any { return c.ShutdownLog.Thresholds.Total }
	tests := []struct {
		env         map[string]string
		get         func(Config) any
		expected    any
		expectedErr bool
	}{
		{env: map[string]string{"SHUTDOWN_HEARTBEAT_AFTER": ""}, get: after, expected: 15 * time.Second},
		{env: map[string]string{"SHUTDOWN_HEARTBEAT_AFTER": "0s"}, get: after, expected: time.Duration(0)},
		{env: map[string]string{"SHUTDOWN_HEARTBEAT_AFTER": "-1s"}, expectedErr: true},
		{env: map[string]string{"SHUTDOWN_HEARTBEAT_INTERVAL": ""}, get: interval, expected: 10 * time.Second},
		{env: map[string]string{"SHUTDOWN_HEARTBEAT_INTERVAL": "1s"}, get: interval, expected: time.Second},
		{env: map[string]string{"SHUTDOWN_HEARTBEAT_INTERVAL": "999ms"}, expectedErr: true},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_CLIENT_DRAIN_THRESHOLD": ""}, get: drain, expected: 15 * time.Second},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_CLIENT_DRAIN_THRESHOLD": "0s"}, expectedErr: true},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_INTERNAL_CLOSE_THRESHOLD": ""}, get: internalClose, expected: 10 * time.Second},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_INTERNAL_CLOSE_THRESHOLD": "0s"}, expectedErr: true},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_DB_THRESHOLD": ""}, get: db, expected: 30 * time.Second},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_DB_THRESHOLD": "0s"}, expectedErr: true},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_TOTAL_THRESHOLD": ""}, get: total, expected: 30 * time.Second},
		{env: map[string]string{"SHUTDOWN_SLOW_LOG_TOTAL_THRESHOLD": "0s"}, expectedErr: true},
		{
			env: map[string]string{
				"SHUTDOWN_HEARTBEAT_AFTER":                   "1s",
				"SHUTDOWN_HEARTBEAT_INTERVAL":                "2s",
				"SHUTDOWN_SLOW_LOG_CLIENT_DRAIN_THRESHOLD":   "3s",
				"SHUTDOWN_SLOW_LOG_INTERNAL_CLOSE_THRESHOLD": "4s",
				"SHUTDOWN_SLOW_LOG_DB_THRESHOLD":             "5s",
				"SHUTDOWN_SLOW_LOG_TOTAL_THRESHOLD":          "6s",
			},
			get: func(c Config) any {
				return []any{c.ShutdownLog.HeartbeatAfter, c.ShutdownLog.HeartbeatInterval, c.ShutdownLog.Thresholds}
			},
			expected: []any{1 * time.Second, 2 * time.Second, shutdownreport.Thresholds{
				ClientDrain:   3 * time.Second,
				InternalClose: 4 * time.Second,
				DB:            5 * time.Second,
				Total:         6 * time.Second,
			}},
		},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.env), func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}

			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, tt.get(conf))
		})
	}
}

func TestEnvironmentParseClusterConfig(t *testing.T) {
	hostname, _ := os.Hostname()
	// SendOnly is always a non-nil runtime value, so the overrides key can set it.
	noCreds := cluster.AuthConfig{BasicAuth: cluster.BasicAuth{SendOnly: configRuntime.NewDynamicValue(false)}}
	tests := []struct {
		name           string
		envVars        map[string]string
		expectedResult cluster.Config
		expectedErr    error
	}{
		{
			name: "valid cluster config - ports and advertiseaddr provided",
			envVars: map[string]string{
				"CLUSTER_GOSSIP_BIND_PORT": "7100",
				"CLUSTER_DATA_BIND_PORT":   "7101",
				"CLUSTER_ADVERTISE_ADDR":   "193.0.0.1",
				"CLUSTER_ADVERTISE_PORT":   "9999",
			},
			expectedResult: cluster.Config{
				Hostname:         hostname,
				GossipBindPort:   7100,
				DataBindPort:     7101,
				AdvertiseAddr:    "193.0.0.1",
				AdvertisePort:    9999,
				AuthConfig:       noCreds,
				MaintenanceNodes: make([]string, 0),
			},
		},
		{
			name: "valid cluster config - no ports and advertiseaddr provided",
			expectedResult: cluster.Config{
				Hostname:         hostname,
				GossipBindPort:   DefaultGossipBindPort,
				DataBindPort:     DefaultGossipBindPort + 1,
				AdvertiseAddr:    "",
				AuthConfig:       noCreds,
				MaintenanceNodes: make([]string, 0),
			},
		},
		{
			name: "valid cluster config - only gossip bind port provided",
			envVars: map[string]string{
				"CLUSTER_GOSSIP_BIND_PORT": "7777",
			},
			expectedResult: cluster.Config{
				Hostname:         hostname,
				GossipBindPort:   7777,
				DataBindPort:     7778,
				AuthConfig:       noCreds,
				MaintenanceNodes: make([]string, 0),
			},
		},
		{
			name: "valid cluster config - all ports provided",
			envVars: map[string]string{
				"CLUSTER_GOSSIP_BIND_PORT": "7100",
				"CLUSTER_DATA_BIND_PORT":   "7111",
			},
			expectedResult: cluster.Config{
				Hostname:         hostname,
				GossipBindPort:   7100,
				DataBindPort:     7111,
				AuthConfig:       noCreds,
				MaintenanceNodes: make([]string, 0),
			},
		},
		{
			name: "basic auth credentials verify by default",
			envVars: map[string]string{
				"CLUSTER_BASIC_AUTH_USERNAME": "user",
				"CLUSTER_BASIC_AUTH_PASSWORD": "pass",
			},
			expectedResult: cluster.Config{
				Hostname:         hostname,
				GossipBindPort:   7946,
				DataBindPort:     7947,
				AuthConfig:       cluster.AuthConfig{BasicAuth: cluster.BasicAuth{Username: "user", Password: "pass", SendOnly: configRuntime.NewDynamicValue(false)}},
				MaintenanceNodes: make([]string, 0),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for k, v := range test.envVars {
				t.Setenv(k, v)
			}
			cfg, err := parseClusterConfig()
			if test.expectedErr != nil {
				assert.EqualError(t, err, test.expectedErr.Error(),
					"expected err: %v, got: %v", test.expectedErr, err)
			} else {
				assert.Nil(t, err, "expected nil, got: %v", err)
				assert.EqualValues(t, test.expectedResult, cfg)
				// with a nil pointer, the runtime override would do nothing and report no error
				require.NotNil(t, cfg.AuthConfig.BasicAuth.SendOnly)
				assert.False(t, cfg.AuthConfig.BasicAuth.SendOnly.Get())
			}
		})
	}
}

func TestEnvironmentSetDefaultVectorDistanceMetric(t *testing.T) {
	t.Run("DefaultVectorDistanceMetricIsEmpty", func(t *testing.T) {
		os.Clearenv()
		conf := Config{}
		FromEnv(&conf)
		require.Equal(t, "", conf.DefaultVectorDistanceMetric)
	})

	t.Run("NonEmptyDefaultVectorDistanceMetric", func(t *testing.T) {
		os.Clearenv()
		t.Setenv("DEFAULT_VECTOR_DISTANCE_METRIC", "l2-squared")
		conf := Config{}
		FromEnv(&conf)
		require.Equal(t, "l2-squared", conf.DefaultVectorDistanceMetric)
	})
}

func TestEnvironmentDebugEndpointsEnabled(t *testing.T) {
	tests := []struct {
		name     string
		envSet   bool
		envValue string
		initial  *configRuntime.DynamicValue[bool] // value from config file
		expected bool
	}{
		{name: "env true overrides unset", envSet: true, envValue: "true", expected: true},
		{name: "env false overrides unset", envSet: true, envValue: "false", expected: false},
		{name: "env true overrides config file false", envSet: true, envValue: "true", initial: configRuntime.NewDynamicValue(false), expected: true},
		{name: "env false overrides config file true", envSet: true, envValue: "false", initial: configRuntime.NewDynamicValue(true), expected: false},
		{name: "env unset preserves config file true", envSet: false, initial: configRuntime.NewDynamicValue(true), expected: true},
		{name: "env unset preserves config file false", envSet: false, initial: configRuntime.NewDynamicValue(false), expected: false},
		{name: "env unset and no config file defaults to false", envSet: false, expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			if tt.envSet {
				t.Setenv("DEBUG_ENDPOINTS_ENABLED", tt.envValue)
			}
			conf := Config{}
			conf.Profiling.DebugEndpointsEnabled = tt.initial
			require.NoError(t, FromEnv(&conf))
			require.NotNil(t, conf.Profiling.DebugEndpointsEnabled)
			require.Equal(t, tt.expected, conf.Profiling.DebugEndpointsEnabled.Get())
		})
	}
}

func TestEnvironmentMaxConcurrentGetRequests(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"100"}, 100, false},
		{"not given", []string{}, DefaultMaxConcurrentGetRequests, false},
		{"unlimited", []string{"-1"}, -1, false},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("MAXIMUM_CONCURRENT_GET_REQUESTS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.MaximumConcurrentGetRequests)
			}
		})
	}
}

func TestEnvironmentCORS_Origin(t *testing.T) {
	factors := []struct {
		name           string
		authentication Authentication
		allowOrigin    []string
		expected       []string
		expectedErr    bool
	}{
		{
			name:        "provided in env",
			allowOrigin: []string{"http://foo.com"},
			expected:    []string{"http://foo.com"},
			expectedErr: false,
		},
		{
			name: "provided in env anonymous",
			authentication: Authentication{
				AnonymousAccess: AnonymousAccess{
					Enabled: true,
				},
			},
			allowOrigin: []string{"http://foo.com"},
			expected:    []string{"http://foo.com"},
			expectedErr: false,
		},
		{
			name: "not provided in env",
			authentication: Authentication{
				APIKey: StaticAPIKey{
					Enabled:     true,
					AllowedKeys: []string{"xxx"},
				},
			},
			allowOrigin: []string{},
			expected:    DefaultCORSAllowOrigin,
			expectedErr: false,
		},
		{
			name: "not provided in env anonymous",
			authentication: Authentication{
				AnonymousAccess: AnonymousAccess{
					Enabled: true,
				},
			},
			allowOrigin: []string{},
			expected:    []string{""},
			expectedErr: false,
		},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			if len(tt.allowOrigin) > 0 {
				os.Setenv("CORS_ALLOW_ORIGIN", tt.allowOrigin[0])
			}
			conf := Config{Authentication: tt.authentication}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.CORS.Options().AllowedOrigins)
			}
		})
	}
}

func TestEnvironmentGRPCPort(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"50052"}, 50052, false},
		{"not given", []string{}, DefaultGRPCPort, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"zero factor", []string{"0"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("GRPC_PORT", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.GRPC.Port)
			}
		})
	}
}

func TestEnvironmentAllowHosts(t *testing.T) {
	for _, tt := range []struct {
		name string
		conf string         // Initial value in Config.AllowHosts.
		env  string         // Value of ALLOW_HOSTS environment variable.
		auth Authentication // Configured Authentication.
		want string         // Expected value in Config.AllowHosts.
	}{
		{
			name: "from config file",
			conf: "example.com",
			want: "example.com",
		},
		{
			name: "from environment",
			conf: "example.com",
			env:  "other.com",
			want: "other.com",
		},
		{
			name: "default value with authentication",
			auth: Authentication{
				APIKey: StaticAPIKey{
					Enabled: true,
				},
			},
			want: "*",
		},
		{
			name: "default with anonymous access",
			auth: Authentication{
				AnonymousAccess: AnonymousAccess{
					Enabled: true,
				},
			},
			want: "localhost,127.0.0.1,::1",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("ALLOW_HOSTS", tt.env)
			conf := Config{
				AllowHosts:     tt.conf,
				Authentication: tt.auth,
			}
			require.NoError(t, FromEnv(&conf))
			require.Equal(t, tt.want, conf.AllowHosts)
		})
	}
}

// TestEnvironmentGRPCWebEnabledDefaultsTrue pins that grpc-web is on by default
// on every construction path now that the enable env var is gone: FromEnv seeds a
// non-nil DynamicValue(true) (so the runtime override has a live value to flip),
// and a bare Config resolves true via the nil-safe accessor (nil.Get() would
// otherwise be false and silently disable the default).
func TestEnvironmentGRPCWebEnabledDefaultsTrue(t *testing.T) {
	t.Run("bare Config resolves true via accessor", func(t *testing.T) {
		require.True(t, Config{}.GRPC.GrpcWebEnabledOrDefault())
	})

	// The config file is parsed into GRPC.GrpcWebEnabled before FromEnv runs, so
	// FromEnv must only default when nothing set the value. Anything already there
	// (an operator's grpc.grpcWebEnabled off-switch, in particular) has to survive.
	preset := []struct {
		name string
		seed *configRuntime.DynamicValue[bool]
		want bool
	}{
		{name: "nil is seeded to default true", seed: nil, want: true},
		{name: "file-set false survives", seed: configRuntime.NewDynamicValue(false), want: false},
		{name: "file-set true survives", seed: configRuntime.NewDynamicValue(true), want: true},
	}
	for _, tt := range preset {
		t.Run("FromEnv preserves file value: "+tt.name, func(t *testing.T) {
			conf := Config{}
			conf.GRPC.GrpcWebEnabled = tt.seed
			require.NoError(t, FromEnv(&conf))
			require.NotNil(t, conf.GRPC.GrpcWebEnabled, "runtime override needs a live value to toggle")
			require.Equal(t, tt.want, conf.GRPC.GrpcWebEnabled.Get())
			require.Equal(t, tt.want, conf.GRPC.GrpcWebEnabledOrDefault())
		})
	}
}

func TestEnvironmentCORS_Methods(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    []string
		expectedErr bool
	}{
		{"Valid", []string{"POST"}, []string{"POST"}, false},
		{"not given", []string{}, DefaultCORSAllowMethods, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			if len(tt.value) == 1 {
				os.Setenv("CORS_ALLOW_METHODS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.CORS.AllowMethods)
			}
		})
	}
}

func TestEnvironmentDisableGraphQL(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    bool
		expectedErr bool
	}{
		{"Valid: true", []string{"true"}, true, false},
		{"Valid: false", []string{"false"}, false, false},
		{"Valid: 1", []string{"1"}, true, false},
		{"Valid: 0", []string{"0"}, false, false},
		{"Valid: on", []string{"on"}, true, false},
		{"Valid: off", []string{"off"}, false, false},
		{"not given", []string{}, false, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("DISABLE_GRAPHQL", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.DisableGraphQL.Get())
			}
		})
	}
}

func TestEnvironmentRedactInternals(t *testing.T) {
	tests := []struct {
		name     string
		value    []string
		fromFile bool
		expected bool
	}{
		{name: "env true", value: []string{"true"}, expected: true},
		{name: "env on", value: []string{"on"}, expected: true},
		{name: "file on, env not given", fromFile: true, expected: true},
		{name: "file on, env false", value: []string{"false"}, fromFile: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("REDACT_INTERNALS", tt.value[0])
			}
			conf := Config{RedactInternals: tt.fromFile}
			require.NoError(t, FromEnv(&conf))
			require.Equal(t, tt.expected, conf.RedactInternals)
		})
	}
}

func TestEnvironmentWeaviateLicense(t *testing.T) {
	t.Run("well-formed key enables the license gate", func(t *testing.T) {
		t.Setenv("LICENSE_KEY", wellFormedLicenseKey())
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.True(t, conf.WeaviateLicense)
		require.Equal(t, license.StatusValid, conf.License.Status)
		require.Equal(t, "lic_01ARZ3NDEKTSV4RRFFQ69G5FAV", conf.License.LicenseID)
	})

	t.Run("malformed key disables the gate and logs a warning", func(t *testing.T) {
		hook := logrustest.NewGlobal()
		defer hook.Reset()

		t.Setenv("LICENSE_KEY", "not-a-license-key")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.False(t, conf.WeaviateLicense)
		require.Equal(t, license.StatusUnlicensed, conf.License.Status)
		require.Empty(t, conf.License.LicenseID)
		entry := hook.LastEntry()
		require.NotNil(t, entry)
		require.Equal(t, logrus.WarnLevel, entry.Level)
		require.Contains(t, entry.Message, "LICENSE_KEY")
		require.NotContains(t, entry.Message, "not-a-license-key",
			"the warning must never contain the key itself")
	})

	t.Run("unset key disables the gate without a warning", func(t *testing.T) {
		hook := logrustest.NewGlobal()
		defer hook.Reset()

		// Explicitly empty so the test is hermetic even when the process
		// environment has LICENSE_KEY set; os.Getenv sees the same branch.
		t.Setenv("LICENSE_KEY", "")

		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.False(t, conf.WeaviateLicense)
		require.Equal(t, license.StatusUnlicensed, conf.License.Status)
		for _, entry := range hook.AllEntries() {
			require.NotContains(t, entry.Message, "LICENSE_KEY")
		}
	})
}

func TestEnvironmentSelfRecoveryEnabledWithoutLicense(t *testing.T) {
	t.Setenv("SELF_RECOVERY_ENABLED", "true")
	t.Setenv("REPLICA_MOVEMENT_ENABLED", "true")
	t.Setenv("LICENSE_KEY", "")
	t.Setenv("LICENSE_KEY_FILE", "")
	conf := Config{}
	require.NoError(t, FromEnv(&conf))

	require.True(t, conf.Replication.SelfRecoveryEnabled)
	require.False(t, conf.WeaviateLicense)
}

func TestEnvironmentLicenseKeyFile(t *testing.T) {
	writeKeyFile := func(t *testing.T, contents string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "license-key")
		require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
		return path
	}

	t.Run("file with well-formed key enables the gate", func(t *testing.T) {
		t.Setenv("LICENSE_KEY", "")
		t.Setenv("LICENSE_KEY_FILE", writeKeyFile(t, wellFormedLicenseKey()))
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.True(t, conf.WeaviateLicense)
		require.Equal(t, license.StatusValid, conf.License.Status)
		require.Equal(t, "lic_01ARZ3NDEKTSV4RRFFQ69G5FAV", conf.License.LicenseID)
	})

	t.Run("surrounding whitespace in the file is ignored", func(t *testing.T) {
		t.Setenv("LICENSE_KEY", "")
		t.Setenv("LICENSE_KEY_FILE", writeKeyFile(t, " "+wellFormedLicenseKey()+"\r\n"))
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.True(t, conf.WeaviateLicense)
	})

	t.Run("surrounding whitespace in LICENSE_KEY is ignored", func(t *testing.T) {
		hook := logrustest.NewGlobal()
		defer hook.Reset()

		t.Setenv("LICENSE_KEY", " "+wellFormedLicenseKey()+"\r\n")
		t.Setenv("LICENSE_KEY_FILE", "")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.True(t, conf.WeaviateLicense)
		for _, entry := range hook.AllEntries() {
			require.NotContains(t, entry.Message, "LICENSE_KEY")
		}
	})

	t.Run("both LICENSE_KEY and LICENSE_KEY_FILE set is a startup error", func(t *testing.T) {
		// A whitespace-only LICENSE_KEY still counts as set.
		for _, envKey := range []string{wellFormedLicenseKey(), "  "} {
			t.Setenv("LICENSE_KEY", envKey)
			t.Setenv("LICENSE_KEY_FILE", writeKeyFile(t, wellFormedLicenseKey()))
			conf := Config{}
			require.ErrorContains(t, FromEnv(&conf), "mutually exclusive", "LICENSE_KEY=%q", envKey)
		}
	})

	t.Run("unreadable file is a startup error that leaves out the path", func(t *testing.T) {
		// An operator may paste the key itself into LICENSE_KEY_FILE.
		for _, keyFile := range []string{wellFormedLicenseKey(), filepath.Join(t.TempDir(), "does-not-exist")} {
			t.Setenv("LICENSE_KEY", "")
			t.Setenv("LICENSE_KEY_FILE", keyFile)
			conf := Config{}
			err := FromEnv(&conf)
			require.ErrorContains(t, err, "LICENSE_KEY_FILE")
			require.NotContains(t, err.Error(), keyFile)
		}
	})

	t.Run("file with malformed key disables the gate and logs a warning", func(t *testing.T) {
		hook := logrustest.NewGlobal()
		defer hook.Reset()

		t.Setenv("LICENSE_KEY", "")
		t.Setenv("LICENSE_KEY_FILE", writeKeyFile(t, "not-a-license-key"))
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.False(t, conf.WeaviateLicense)
		entry := hook.LastEntry()
		require.NotNil(t, entry)
		require.Equal(t, logrus.WarnLevel, entry.Level)
		require.NotContains(t, entry.Message, "not-a-license-key",
			"the warning must never contain the key itself")
	})

	t.Run("empty file disables the gate and logs a warning", func(t *testing.T) {
		hook := logrustest.NewGlobal()
		defer hook.Reset()

		t.Setenv("LICENSE_KEY", "")
		t.Setenv("LICENSE_KEY_FILE", writeKeyFile(t, ""))
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.False(t, conf.WeaviateLicense)
		entry := hook.LastEntry()
		require.NotNil(t, entry)
		require.Contains(t, entry.Message, "LICENSE_KEY_FILE")
	})

	t.Run("whitespace-only LICENSE_KEY disables the gate and logs one warning", func(t *testing.T) {
		hook := logrustest.NewGlobal()
		defer hook.Reset()

		t.Setenv("LICENSE_KEY", "  ")
		t.Setenv("LICENSE_KEY_FILE", "")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))

		require.False(t, conf.WeaviateLicense)
		var licenseEntries []*logrus.Entry
		for _, entry := range hook.AllEntries() {
			if strings.Contains(entry.Message, "LICENSE_KEY") {
				licenseEntries = append(licenseEntries, entry)
			}
		}
		require.Len(t, licenseEntries, 1)
		require.Equal(t, logrus.WarnLevel, licenseEntries[0].Level)
		require.Contains(t, licenseEntries[0].Message, "LICENSE_KEY is set but contains no key")
	})
}

func TestEnvironmentCORS_Headers(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    []string
		expectedErr bool
	}{
		{"Valid", []string{"Authorization"}, []string{"Authorization"}, false},
		{"not given", []string{}, DefaultCORSAllowHeaders, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			if len(tt.value) == 1 {
				os.Setenv("CORS_ALLOW_HEADERS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.CORS.AllowHeaders)
			}
		})
	}
}

func TestEnvironmentPrometheusGroupClasses_OldName(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    bool
		expectedErr bool
	}{
		{"Valid: true", []string{"true"}, true, false},
		{"Valid: false", []string{"false"}, false, false},
		{"Valid: 1", []string{"1"}, true, false},
		{"Valid: 0", []string{"0"}, false, false},
		{"Valid: on", []string{"on"}, true, false},
		{"Valid: off", []string{"off"}, false, false},
		{"not given", []string{}, false, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PROMETHEUS_MONITORING_ENABLED", "true")
			if len(tt.value) == 1 {
				t.Setenv("PROMETHEUS_MONITORING_GROUP_CLASSES", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Monitoring.Group)
			}
		})
	}
}

func TestEnvironmentPrometheusGroupClasses_NewName(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    bool
		expectedErr bool
	}{
		{"Valid: true", []string{"true"}, true, false},
		{"Valid: false", []string{"false"}, false, false},
		{"Valid: 1", []string{"1"}, true, false},
		{"Valid: 0", []string{"0"}, false, false},
		{"Valid: on", []string{"on"}, true, false},
		{"Valid: off", []string{"off"}, false, false},
		{"not given", []string{}, false, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PROMETHEUS_MONITORING_ENABLED", "true")
			if len(tt.value) == 1 {
				t.Setenv("PROMETHEUS_MONITORING_GROUP", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Monitoring.Group)
			}
		})
	}
}

func TestEnvironmentMinimumReplicationFactor(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"3"}, 3, false},
		{"not given", []string{}, DefaultMinimumReplicationFactor, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"zero factor", []string{"0"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("REPLICATION_MINIMUM_FACTOR", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Replication.MinimumFactor)
			}
		})
	}
}

func TestEnvironmentQueryDefaults_Limit(t *testing.T) {
	factors := []struct {
		name     string
		value    []string
		config   Config
		expected int64
	}{
		{
			name:     "Valid",
			value:    []string{"3"},
			config:   Config{},
			expected: 3,
		},
		{
			name:  "Valid with config already set",
			value: []string{"3"},
			config: Config{
				QueryDefaults: QueryDefaults{
					Limit: 20,
				},
			},
			expected: 3,
		},
		{
			name:  "not given with config set",
			value: []string{},
			config: Config{
				QueryDefaults: QueryDefaults{
					Limit: 20,
				},
			},
			expected: 20,
		},
		{
			name:     "not given with config set",
			value:    []string{},
			config:   Config{},
			expected: DefaultQueryDefaultsLimit,
		},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("QUERY_DEFAULTS_LIMIT", tt.value[0])
			}
			conf := tt.config
			err := FromEnv(&conf)

			require.Nil(t, err)
			require.Equal(t, tt.expected, conf.QueryDefaults.Limit)
		})
	}
}

func TestEnvironmentAuthentication(t *testing.T) {
	factors := []struct {
		name         string
		auth_env_var []string
		expected     Authentication
	}{
		{
			name:         "Valid API Key",
			auth_env_var: []string{"AUTHENTICATION_APIKEY_ENABLED"},
			expected: Authentication{
				APIKey: StaticAPIKey{
					Enabled: true,
				},
			},
		},
		{
			name:         "Valid Anonymous Access",
			auth_env_var: []string{"AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED"},
			expected: Authentication{
				AnonymousAccess: AnonymousAccess{
					Enabled: true,
				},
			},
		},
		{
			name:         "Valid OIDC Auth",
			auth_env_var: []string{"AUTHENTICATION_OIDC_ENABLED"},
			expected: Authentication{
				OIDC: OIDC{
					Enabled:              true,
					Issuer:               configRuntime.NewDynamicValue(""),
					ClientID:             configRuntime.NewDynamicValue(""),
					SkipClientIDCheck:    configRuntime.NewDynamicValue(false),
					UsernameClaim:        configRuntime.NewDynamicValue(""),
					GroupsClaim:          configRuntime.NewDynamicValue(""),
					NamespaceClaim:       configRuntime.NewDynamicValue(""),
					GlobalPrincipalClaim: configRuntime.NewDynamicValue(""),
					Scopes:               configRuntime.NewDynamicValue([]string(nil)),
					Certificate:          configRuntime.NewDynamicValue(""),
					JWKSUrl:              configRuntime.NewDynamicValue(""),
					SkipTLSVerify:        configRuntime.NewDynamicValue(false),
				},
			},
		},
		{
			name:         "Valid OIDC Auth with SkipTLSVerify",
			auth_env_var: []string{"AUTHENTICATION_OIDC_ENABLED", "AUTHENTICATION_OIDC_INSECURE_SKIP_TLS_VERIFY"},
			expected: Authentication{
				OIDC: OIDC{
					Enabled:              true,
					Issuer:               configRuntime.NewDynamicValue(""),
					ClientID:             configRuntime.NewDynamicValue(""),
					SkipClientIDCheck:    configRuntime.NewDynamicValue(false),
					UsernameClaim:        configRuntime.NewDynamicValue(""),
					GroupsClaim:          configRuntime.NewDynamicValue(""),
					NamespaceClaim:       configRuntime.NewDynamicValue(""),
					GlobalPrincipalClaim: configRuntime.NewDynamicValue(""),
					Scopes:               configRuntime.NewDynamicValue([]string(nil)),
					Certificate:          configRuntime.NewDynamicValue(""),
					JWKSUrl:              configRuntime.NewDynamicValue(""),
					SkipTLSVerify:        configRuntime.NewDynamicValue(true),
				},
			},
		},
		{
			name:         "Enabled db user",
			auth_env_var: []string{"AUTHENTICATION_DB_USERS_ENABLED"},
			expected: Authentication{
				DBUsers: DbUsers{Enabled: true},
			},
		},
		{
			name:         "not given",
			auth_env_var: []string{},
			expected: Authentication{
				AnonymousAccess: AnonymousAccess{
					Enabled: true,
				},
			},
		},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			for _, envVar := range tt.auth_env_var {
				t.Setenv(envVar, "true")
			}
			conf := Config{}
			err := FromEnv(&conf)
			require.Nil(t, err)
			require.Equal(t, tt.expected, conf.Authentication)
		})
	}
}

func TestEnvironmentHNSWMaxLogSize(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int64
		expectedErr bool
	}{
		{"Valid no unit", []string{"3"}, 3, false},
		{"Valid IEC unit", []string{"3KB"}, 3000, false},
		{"Valid SI unit", []string{"3KiB"}, 3 * 1024, false},
		{"not given", []string{}, DefaultPersistenceHNSWMaxLogSize, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_HNSW_MAX_LOG_SIZE", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Persistence.HNSWMaxLogSize)
			}
		})
	}
}

func TestEnvironmentHNSWWaitForPrefill(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    bool
		expectedErr bool
	}{
		{"Valid: true", []string{"true"}, true, false},
		{"Valid: false", []string{"false"}, false, false},
		{"Valid: 1", []string{"1"}, true, false},
		{"Valid: 0", []string{"0"}, false, false},
		{"Valid: on", []string{"on"}, true, false},
		{"Valid: off", []string{"off"}, false, false},
		{"not given", []string{}, true, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			if len(tt.value) == 1 {
				t.Setenv("HNSW_STARTUP_WAIT_FOR_VECTOR_CACHE", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.HNSWStartupWaitForVectorCache)
			}
		})
	}
}

func TestEnvironmentHNSWVisitedListPoolMaxSize(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"3"}, 3, false},
		{"not given", []string{}, DefaultHNSWVisitedListPoolSize, false},
		{"valid negative", []string{"-1"}, -1, false},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("HNSW_VISITED_LIST_POOL_MAX_SIZE", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.HNSWVisitedListPoolMaxSize)
			}
		})
	}
}

func TestEnvironmentHNSWFlatSearchConcurrency(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"3"}, 3, false},
		{"not given", []string{}, DefaultHNSWFlatSearchConcurrency, false},
		{"valid negative", []string{"-1"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("HNSW_FLAT_SEARCH_CONCURRENCY", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.HNSWFlatSearchConcurrency)
			}
		})
	}
}

func TestEnvironmentHNSWAcornFilterRatio(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    float64
		expectedErr bool
	}{
		{"Valid", []string{"0.5"}, 0.5, false},
		{"not given", []string{}, 0.4, false},
		{"max", []string{"0.0"}, 0.0, false},
		{"min", []string{"1.0"}, 1.0, false},
		{"negative", []string{"-1.2"}, -1.0, true},
		{"too large", []string{"1.2"}, -1.0, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("HNSW_ACORN_FILTER_RATIO", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.HNSWAcornFilterRatio)
			}
		})
	}
}

// A posting-edge index heals with 8 goroutines unless POSTINGEDGE_HEAL_WORKERS
// says how many; zero, a negative number or anything that is not a number is
// refused.
func TestEnvironmentPostingEdgeHealWorkers(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"not given", []string{}, 8, false},
		{"empty", []string{""}, 8, false},
		{"one", []string{"1"}, 1, false},
		{"four", []string{"4"}, 4, false},
		{"thirty-two", []string{"32"}, 32, false},
		{"zero", []string{"0"}, 0, true},
		{"negative", []string{"-2"}, 0, true},
		{"not a number", []string{"eight"}, 0, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("POSTINGEDGE_HEAL_WORKERS", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.ErrorContains(t, err, "POSTINGEDGE_HEAL_WORKERS")
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, conf.PostingEdgeHealWorkers)
			}
		})
	}
}

// The posting-edge indexes heal by blocks unless POSTINGEDGE_BLOCK_HEAL turns
// it off; a value that is neither on nor off is refused, not taken for
// either.
func TestEnvironmentPostingEdgeBlockHeal(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    bool
		expectedErr bool
	}{
		{"not given", []string{}, true, false},
		{"empty", []string{""}, true, false},
		{"false", []string{"false"}, false, false},
		{"FALSE", []string{"FALSE"}, false, false},
		{"0", []string{"0"}, false, false},
		{"off", []string{"off"}, false, false},
		{"disabled", []string{"disabled"}, false, false},
		{"true", []string{"true"}, true, false},
		{"1", []string{"1"}, true, false},
		{"on", []string{" on "}, true, false},
		{"enabled", []string{"enabled"}, true, false},
		{"a typo", []string{"flase"}, false, true},
		{"a number", []string{"2"}, false, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("POSTINGEDGE_BLOCK_HEAL", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.ErrorContains(t, err, "POSTINGEDGE_BLOCK_HEAL")
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, conf.PostingEdgeBlockHeal)
			}
		})
	}
}

func TestParseCollectionPropsTenants(t *testing.T) {
	type testCase struct {
		env            string
		expected       []CollectionPropsTenants
		expectedErrMsg string
	}

	p := newCollectionPropsTenantsParser()

	testCases := []testCase{
		{
			env:      "",
			expected: []CollectionPropsTenants{},
		},

		// collections
		{
			env: "Collection1",
			expected: []CollectionPropsTenants{
				{Collection: "Collection1"},
			},
		},
		{
			env: "Collection1; Collection2; ;",
			expected: []CollectionPropsTenants{
				{Collection: "Collection1"},
				{Collection: "Collection2"},
			},
		},
		{
			env: "Collection1:; Collection2::; ;",
			expected: []CollectionPropsTenants{
				{Collection: "Collection1"},
				{Collection: "Collection2"},
			},
		},

		// collections + props
		{
			env: "Collection1:prop1,prop2",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{"prop1", "prop2"},
				},
			},
		},
		{
			env: "Collection1:prop1, prop2;Collection2:prop3: ;",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{"prop1", "prop2"},
				},
				{
					Collection: "Collection2",
					Props:      []string{"prop3"},
				},
			},
		},

		// collections + tenants
		{
			env: "Collection1::tenant1,tenant2",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Tenants:    []string{"tenant1", "tenant2"},
				},
			},
		},
		{
			env: "Collection1::tenant1, tenant2;Collection2::tenant3",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Tenants:    []string{"tenant1", "tenant2"},
				},
				{
					Collection: "Collection2",
					Tenants:    []string{"tenant3"},
				},
			},
		},

		// collections + props + tenants
		{
			env: "Collection1:prop1:tenant1,tenant2",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{"prop1"},
					Tenants:    []string{"tenant1", "tenant2"},
				},
			},
		},
		{
			env: "Collection1:prop1 :tenant1, tenant2;Collection2:prop2,prop3 :tenant3 ; ",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{"prop1"},
					Tenants:    []string{"tenant1", "tenant2"},
				},
				{
					Collection: "Collection2",
					Props:      []string{"prop2", "prop3"},
					Tenants:    []string{"tenant3"},
				},
			},
		},

		// namespaced collections, in every form an unqualified one takes
		{
			env: "acme:Collection1;ns-2:Collection2:prop1;acme:Collection3:prop2:tenant1;acme:Collection4::tenant2",
			expected: []CollectionPropsTenants{
				{Collection: "acme:Collection1"},
				{Collection: "ns-2:Collection2", Props: []string{"prop1"}},
				{Collection: "acme:Collection3", Props: []string{"prop2"}, Tenants: []string{"tenant1"}},
				{Collection: "acme:Collection4", Tenants: []string{"tenant2"}},
			},
		},
		{
			// whitespace around a namespace is trimmed
			env:      "acme :Collection1:prop1",
			expected: []CollectionPropsTenants{{Collection: "acme:Collection1", Props: []string{"prop1"}}},
		},
		{
			// a collection starts with an uppercase letter, so this is not a namespace
			env: "Collection1:prop1:tenant1",
			expected: []CollectionPropsTenants{
				{Collection: "Collection1", Props: []string{"prop1"}, Tenants: []string{"tenant1"}},
			},
		},
		{
			// a lowercase collection reads as a namespace, and the error says so
			env:            "movies:title",
			expectedErrMsg: "'movies' read as a namespace, since a collection starts with an uppercase letter: invalid collection name 'title'",
		},
		{
			env:            "acme:Collection1;acme:Collection1:prop1",
			expected:       []CollectionPropsTenants{{Collection: "acme:Collection1"}},
			expectedErrMsg: "both with and without a property list",
		},

		// every property
		{
			env: "Collection1:*",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{AllProperties},
				},
			},
		},
		{
			// no property can be named "*", so it never collides with one
			env: "Collection1:prop1,*;Collection2:*,prop2",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{"prop1", AllProperties},
				},
				{
					Collection: "Collection2",
					Props:      []string{AllProperties, "prop2"},
				},
			},
		},
		{
			env: "Collection1:*:tenant1",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{AllProperties},
					Tenants:    []string{"tenant1"},
				},
			},
		},

		// unique / merged
		{
			env: "Collection1:prop1,prop2:tenant1,tenant2;Collection2:propX;Collection1:prop2,prop3;Collection3::tenantY;Collection1:prop4:tenant2,tenant3",
			expected: []CollectionPropsTenants{
				{
					Collection: "Collection1",
					Props:      []string{"prop1", "prop2", "prop3", "prop4"},
					Tenants:    []string{"tenant1", "tenant2", "tenant3"},
				},
				{
					Collection: "Collection2",
					Props:      []string{"propX"},
				},
				{
					Collection: "Collection3",
					Tenants:    []string{"tenantY"},
				},
			},
		},

		// errors
		{
			// merging would drop the bare segment, leaving a value that asks
			// for two different property sets reading as one of them. The
			// partial result stands beside the error, as every error case here
			env:            "Collection1:prop1;Collection1",
			expected:       []CollectionPropsTenants{{Collection: "Collection1", Props: []string{"prop1"}}},
			expectedErrMsg: "both with and without a property list",
		},
		{
			env:            "Collection1;Collection1:prop1",
			expected:       []CollectionPropsTenants{{Collection: "Collection1"}},
			expectedErrMsg: "both with and without a property list",
		},
		{
			env:            "lowerCaseCollectionName",
			expectedErrMsg: "invalid collection name",
		},
		{
			env:            "InvalidChars#",
			expectedErrMsg: "invalid collection name",
		},
		{
			env:            "Collection1:InvalidChars#",
			expectedErrMsg: "invalid property name",
		},
		{
			env:            "Collection1::InvalidChars#",
			expectedErrMsg: "invalid tenant/shard name",
		},
		{
			// the tenant position is not widened
			env:            "Collection1:prop1:*",
			expectedErrMsg: "invalid tenant/shard name",
		},
		{
			env:            "*:prop1",
			expectedErrMsg: "invalid collection name",
		},
		{
			env:            ":prop",
			expectedErrMsg: "missing collection name",
		},
		{
			env:            "::tenant",
			expectedErrMsg: "missing collection name",
		},
		{
			env:            ":prop:tenant",
			expectedErrMsg: "missing collection name",
		},
		{
			env:            "Collection1:::",
			expectedErrMsg: "too many parts",
		},
		{
			env:            "Collection1:prop:tenant:",
			expectedErrMsg: "too many parts",
		},
		{
			env:            "Collection1:prop:tenant:something",
			expectedErrMsg: "too many parts",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.env, func(t *testing.T) {
			cpts, err := p.parse(tc.env)

			if tc.expectedErrMsg != "" {
				assert.ErrorContains(t, err, tc.expectedErrMsg)
			} else {
				assert.NoError(t, err)
			}

			assert.ElementsMatch(t, tc.expected, cpts)
		})
	}
}

func TestEnvironmentPersistenceMinMMapSize(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int64
		expectedErr bool
	}{
		{"Valid no unit", []string{"3"}, 3, false},
		{"Valid IEC unit", []string{"3KB"}, 3000, false},
		{"Valid SI unit", []string{"3KiB"}, 3 * 1024, false},
		{"not given", []string{}, DefaultPersistenceMinMMapSize, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_MIN_MMAP_SIZE", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Persistence.MinMMapSize)
			}
		})
	}
}

func TestEnvironmentPersistenceLSMMaxSegmentSize(t *testing.T) {
	tests := []struct {
		name       string
		value      []string
		configFile string
		want       configRuntime.ByteSize
		wantErr    bool
	}{
		{"with unit", []string{"5GiB"}, "", 5 << 30, false},
		{"zero means no limit", []string{"0"}, "", 0, false},
		{"not given", []string{}, "", math.MaxInt64, false},
		{"unknown unit", []string{"10XB"}, "", 0, true},
		{"config file only", []string{}, "10GiB", 10 << 30, false},
		{"config file plain number", []string{}, "1024", 1024, false},
		{"env overrides config file", []string{"5GiB"}, "10GiB", 5 << 30, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_LSM_MAX_SEGMENT_SIZE", tt.value[0])
			}
			conf := Config{}
			if tt.configFile != "" {
				var err error
				conf, err = (&WeaviateConfig{}).parseConfigFile(
					[]byte("persistence:\n  lsmMaxSegmentSize: "+tt.configFile+"\n"), "config.yaml")
				require.NoError(t, err)
			}
			err := FromEnv(&conf)
			if tt.wantErr {
				require.ErrorContains(t, err, "PERSISTENCE_LSM_MAX_SEGMENT_SIZE")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, conf.Persistence.LSMMaxSegmentSize.Get())
		})
	}
}

func TestEnvironmentPersistenceMaxReuseWalSize(t *testing.T) {
	factors := []struct {
		name        string
		value       []string
		expected    int64
		expectedErr bool
	}{
		{"Valid no unit", []string{"3"}, 3, false},
		{"Valid IEC unit", []string{"3KB"}, 3000, false},
		{"Valid SI unit", []string{"3KiB"}, 3 * 1024, false},
		{"not given", []string{}, DefaultPersistenceMaxReuseWalSize, false},
		{"invalid factor", []string{"-1"}, -1, true},
		{"not parsable", []string{"I'm not a number"}, -1, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("PERSISTENCE_MAX_REUSE_WAL_SIZE", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Equal(t, tt.expected, conf.Persistence.MaxReuseWalSize)
			}
		})
	}
}

func TestParsePositiveFloat(t *testing.T) {
	tests := []struct {
		name         string
		envName      string
		envValue     string
		defaultValue float64
		expected     float64
		expectError  bool
	}{
		{
			name:         "valid positive float",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "1.5",
			defaultValue: 2.0,
			expected:     1.5,
			expectError:  false,
		},
		{
			name:         "valid integer as float",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "2",
			defaultValue: 1.0,
			expected:     2.0,
			expectError:  false,
		},
		{
			name:         "use default when env not set",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "",
			defaultValue: 3.0,
			expected:     3.0,
			expectError:  false,
		},
		{
			name:         "zero value should error",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "0",
			defaultValue: 1.0,
			expected:     0,
			expectError:  true,
		},
		{
			name:         "negative value should error",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "-1.5",
			defaultValue: 1.0,
			expected:     0,
			expectError:  true,
		},
		{
			name:         "invalid float should error",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "not-a-float",
			defaultValue: 1.0,
			expected:     0,
			expectError:  true,
		},
		{
			name:         "very small positive float",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "0.0000001",
			defaultValue: 1.0,
			expected:     0.0000001,
			expectError:  false,
		},
		{
			name:         "very large positive float",
			envName:      "TEST_POSITIVE_FLOAT",
			envValue:     "999999.999999",
			defaultValue: 1.0,
			expected:     999999.999999,
			expectError:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Set up environment
			if tt.envValue != "" {
				t.Setenv(tt.envName, tt.envValue)
			} else {
				os.Unsetenv(tt.envName)
			}

			// Create a variable to store the result
			var result float64

			// Call the function
			err := parsePositiveFloat(tt.envName, func(val float64) {
				result = val
			}, tt.defaultValue)

			// Check error
			if tt.expectError {
				assert.Error(t, err)
				if tt.envValue != "" {
					assert.Contains(t, err.Error(), tt.envName)
				}
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expected, result)
			}
		})
	}
}

func TestParsePositiveDuration(t *testing.T) {
	tests := []struct {
		name         string
		envValue     string
		defaultValue time.Duration
		expected     time.Duration
		expectError  bool
	}{
		{
			name:         "valid duration",
			envValue:     "5s",
			defaultValue: 1 * time.Second,
			expected:     5 * time.Second,
			expectError:  false,
		},
		{
			name:         "valid duration with milliseconds",
			envValue:     "500ms",
			defaultValue: 1 * time.Second,
			expected:     500 * time.Millisecond,
			expectError:  false,
		},
		{
			name:         "valid duration with minutes",
			envValue:     "2m",
			defaultValue: 1 * time.Second,
			expected:     2 * time.Minute,
			expectError:  false,
		},
		{
			name:         "empty env uses default",
			envValue:     "",
			defaultValue: 3 * time.Second,
			expected:     3 * time.Second,
			expectError:  false,
		},
		{
			name:         "invalid duration format",
			envValue:     "invalid",
			defaultValue: 1 * time.Second,
			expected:     0,
			expectError:  true,
		},
		{
			name:         "zero duration not allowed",
			envValue:     "0s",
			defaultValue: 1 * time.Second,
			expected:     0,
			expectError:  true,
		},
		{
			name:         "negative duration not allowed",
			envValue:     "-1s",
			defaultValue: 1 * time.Second,
			expected:     0,
			expectError:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Set environment variable
			if tt.envValue != "" {
				t.Setenv("TEST_DURATION", tt.envValue)
			} else {
				t.Setenv("TEST_DURATION", "")
			}

			var result time.Duration
			err := parsePositiveDuration("TEST_DURATION", func(val time.Duration) {
				result = val
			}, tt.defaultValue)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expected, result)
			}
		})
	}
}

func TestEnvironmentExportDefaultPath(t *testing.T) {
	tests := []struct {
		name     string
		envValue []string
		// preset simulates a value coming from the startup config file
		// (YAML/JSON), which is parsed into Config before FromEnv runs.
		preset   *string
		expected string
	}{
		{
			name:     "env set",
			envValue: []string{"custom/prefix"},
			expected: "custom/prefix",
		},
		{
			name:     "env set with whitespace trimmed",
			envValue: []string{"  some/path  "},
			expected: "some/path",
		},
		{
			name:     "env set to empty string",
			envValue: []string{""},
			expected: "",
		},
		{
			name:     "not set defaults to empty",
			envValue: []string{},
			expected: "",
		},
		{
			name:     "preset via startup config is preserved",
			envValue: []string{},
			preset:   stringPtr("from/config/file"),
			expected: "from/config/file",
		},
		{
			name:     "preset via startup config with empty string is preserved",
			envValue: []string{},
			preset:   stringPtr(""),
			expected: "",
		},
		{
			name:     "env overrides preset from startup config",
			envValue: []string{"from/env"},
			preset:   stringPtr("from/config/file"),
			expected: "from/env",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.envValue) == 1 {
				t.Setenv("EXPORT_DEFAULT_PATH", tt.envValue[0])
			}
			conf := Config{}
			if tt.preset != nil {
				conf.Export.DefaultPath = configRuntime.NewDynamicValue(*tt.preset)
			}
			err := FromEnv(&conf)
			require.Nil(t, err)
			require.Equal(t, tt.expected, conf.Export.DefaultPath.Get())
		})
	}
}

func stringPtr(s string) *string { return &s }

func TestEnvironmentExportDefaultBucket(t *testing.T) {
	tests := []struct {
		name     string
		envValue []string
		expected string
	}{
		{
			name:     "set",
			envValue: []string{"my-bucket"},
			expected: "my-bucket",
		},
		{
			name:     "set with whitespace trimmed",
			envValue: []string{"  my-bucket  "},
			expected: "my-bucket",
		},
		{
			name:     "not set defaults to empty",
			envValue: []string{},
			expected: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.envValue) == 1 {
				t.Setenv("EXPORT_DEFAULT_BUCKET", tt.envValue[0])
			}
			conf := Config{}
			err := FromEnv(&conf)
			require.Nil(t, err)
			require.Equal(t, tt.expected, conf.Export.DefaultBucket.Get())
		})
	}
}

func TestEnvironmentDefaultVectorIndex(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		expected    string
		expectedErr string
	}{
		{"not set", "", "", ""},
		{"hnsw", "hnsw", "hnsw", ""},
		{"flat", "flat", "flat", ""},
		{"dynamic", "dynamic", "dynamic", ""},
		{"hfresh", "hfresh", "hfresh", ""},
		{"uppercase FLAT", "FLAT", "flat", ""},
		{"mixed case Hnsw", "Hnsw", "hnsw", ""},
		{"invalid value", "invalid", "", `invalid DEFAULT_VECTOR_INDEX "invalid"`},
		{"none sentinel rejected", "none", "", `invalid DEFAULT_VECTOR_INDEX "none"`},
		{"noop sentinel rejected", "noop", "", `invalid DEFAULT_VECTOR_INDEX "noop"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.value != "" {
				t.Setenv("DEFAULT_VECTOR_INDEX", tt.value)
			}
			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectedErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, conf.DefaultVectorIndexType.Get())
			}
		})
	}
}

func TestEnvironmentAsyncIndexing(t *testing.T) {
	factors := []struct {
		name     string
		value    []string
		expected bool
	}{
		{"Valid: true", []string{"true"}, true},
		{"Valid: false", []string{"false"}, false},
		{"Valid: 1", []string{"1"}, true},
		{"Valid: 0", []string{"0"}, false},
		{"Valid: on", []string{"on"}, true},
		{"Valid: off", []string{"off"}, false},
		{"not given", []string{}, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.value) == 1 {
				t.Setenv("ASYNC_INDEXING", tt.value[0])
			}
			conf := Config{}
			err := FromEnv(&conf)

			require.Nil(t, err)
			require.Equal(t, tt.expected, conf.AsyncIndexingEnabled)
		})
	}
}

func TestEnvironmentReplicaMovementCleanup(t *testing.T) {
	tests := []struct {
		name                 string
		env                  map[string]string
		errContains          string
		wantEnabled          bool
		wantMaxAge           time.Duration
		wantInterval         time.Duration
		wantIncludeCancelled bool
	}{
		{
			name:         "defaults: off, 7 days, hourly, READY only",
			wantEnabled:  false,
			wantMaxAge:   DefaultReplicaMovementCleanupMaxAge,
			wantInterval: DefaultReplicaMovementCleanupInterval,
		},
		{
			name: "explicit values are parsed",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_ENABLED":           "true",
				"REPLICA_MOVEMENT_CLEANUP_MAX_AGE":           "24h",
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL":          "5m",
				"REPLICA_MOVEMENT_CLEANUP_INCLUDE_CANCELLED": "true",
			},
			wantEnabled:          true,
			wantMaxAge:           24 * time.Hour,
			wantInterval:         5 * time.Minute,
			wantIncludeCancelled: true,
		},
		{
			// Zero passes the >= 0 validator and is the only disable sentinel.
			// The sweeper reads it as "off", never as "delete every READY op".
			name: "zero max age is accepted and handled downstream",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_MAX_AGE": "0s",
			},
			wantMaxAge:   0,
			wantInterval: DefaultReplicaMovementCleanupInterval,
		},
		{
			name: "zero interval is accepted and handled downstream",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL": "0s",
			},
			wantMaxAge:   DefaultReplicaMovementCleanupMaxAge,
			wantInterval: 0,
		},
		{
			// A negative duration fails startup rather than coercing to zero.
			// Both rows go red if the parse-time validators are dropped.
			name: "negative max age fails startup, naming the variable",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_MAX_AGE": "-1h",
			},
			errContains: "REPLICA_MOVEMENT_CLEANUP_MAX_AGE",
		},
		{
			name: "negative interval fails startup, naming the variable",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL": "-1s",
			},
			errContains: "REPLICA_MOVEMENT_CLEANUP_INTERVAL",
		},
		{
			// Below the floor a sweep hammers the leader with full-FSM scans.
			name: "interval below the 1m floor fails startup",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL": "1ms",
			},
			errContains: "REPLICA_MOVEMENT_CLEANUP_INTERVAL",
		},
		{
			// Above the ceiling the sweep silently never runs; 0 is the only
			// sanctioned way to disable it.
			name: "interval above the 168h ceiling fails startup",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL": "169h",
			},
			errContains: "REPLICA_MOVEMENT_CLEANUP_INTERVAL",
		},
		{
			name: "interval bounds are inclusive",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL": "1m",
			},
			wantMaxAge:   DefaultReplicaMovementCleanupMaxAge,
			wantInterval: time.Minute,
		},
		{
			name: "interval ceiling is inclusive",
			env: map[string]string{
				"REPLICA_MOVEMENT_CLEANUP_INTERVAL": "168h",
			},
			wantMaxAge:   DefaultReplicaMovementCleanupMaxAge,
			wantInterval: 168 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			conf := Config{}
			err := FromEnv(&conf)
			if tt.errContains != "" {
				require.ErrorContains(t, err, tt.errContains,
					"a rejected value must tell the operator which variable to fix")
				return
			}
			require.NoError(t, err)

			require.Equal(t, tt.wantEnabled, conf.Replication.ReplicaMovementCleanupEnabled.Get())
			require.Equal(t, tt.wantMaxAge, conf.Replication.ReplicaMovementCleanupMaxAge.Get())
			require.Equal(t, tt.wantInterval, conf.Replication.ReplicaMovementCleanupInterval.Get())
			require.Equal(t, tt.wantIncludeCancelled, conf.Replication.ReplicaMovementCleanupIncludeCancelled.Get())
		})
	}
}

// TestEnvironmentRuntimeReindexEnabled pins the kill switch's precedence:
// the env var wins when set, and an absent one leaves a config-file value
// alone. Getting the absent case wrong silently forces every
// file-configured cluster back to off.
func TestEnvironmentRuntimeReindexEnabled(t *testing.T) {
	tests := []struct {
		name     string
		envValue []string
		fromFile bool
		expected bool
	}{
		{name: "absent env keeps file default off"},
		{name: "absent env keeps file value on", fromFile: true, expected: true},
		{name: "env true enables", envValue: []string{"true"}, expected: true},
		{name: "env false disables", envValue: []string{"false"}},
		{name: "env false overrides file on", envValue: []string{"false"}, fromFile: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			if len(tt.envValue) == 1 {
				t.Setenv("RUNTIME_REINDEX_ENABLED", tt.envValue[0])
			}
			conf := Config{RuntimeReindexEnabled: tt.fromFile}
			require.NoError(t, FromEnv(&conf))
			require.Equal(t, tt.expected, conf.RuntimeReindexEnabled)
		})
	}
}

func TestEnvironmentAsyncReplicationGlobalSentinels(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantHeight  int
		wantFreq    time.Duration
		expectedErr bool
	}{
		{name: "unset means zero sentinel (per-class or code defaults apply)"},
		{name: "explicit height", env: map[string]string{"ASYNC_REPLICATION_HASHTREE_HEIGHT": "12"}, wantHeight: 12},
		{name: "explicit frequency", env: map[string]string{"ASYNC_REPLICATION_FREQUENCY": "7s"}, wantFreq: 7 * time.Second},
		{name: "negative height rejected", env: map[string]string{"ASYNC_REPLICATION_HASHTREE_HEIGHT": "-1"}, expectedErr: true},
		{name: "non-numeric height rejected", env: map[string]string{"ASYNC_REPLICATION_HASHTREE_HEIGHT": "tall"}, expectedErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			conf := Config{}
			err := FromEnv(&conf)
			if tt.expectedErr {
				require.NotNil(t, err)
				return
			}
			require.Nil(t, err)
			require.Equal(t, tt.wantHeight, conf.Replication.AsyncReplicationHashtreeHeight.Get())
			require.Equal(t, tt.wantFreq, conf.Replication.AsyncReplicationFrequency.Get())
		})
	}
}

func TestEnvironmentAsyncReplicationInMaintenanceEnabled(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		set      bool
		expected bool
	}{
		{name: "unset defaults to off", expected: false},
		{name: "true", value: "true", set: true, expected: true},
		{name: "1", value: "1", set: true, expected: true},
		{name: "on", value: "on", set: true, expected: true},
		{name: "false", value: "false", set: true, expected: false},
		{name: "0", value: "0", set: true, expected: false},
		{name: "garbage", value: "maybe", set: true, expected: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.set {
				t.Setenv("ASYNC_REPLICATION_IN_MAINTENANCE_ENABLED", tt.value)
			}
			conf := Config{}
			require.NoError(t, FromEnv(&conf))
			require.NotNil(t, conf.Replication.AsyncReplicationInMaintenanceEnabled)
			require.Equal(t, tt.expected, conf.Replication.AsyncReplicationInMaintenanceEnabled.Get())
		})
	}
}

func TestNamespaceIntervalValidation(t *testing.T) {
	// Neither knob is gated on NAMESPACES_ENABLED, so both parse with it off.
	t.Setenv("NAMESPACES_ENABLED", "false")
	knobs := []struct {
		env        string
		defaultGet time.Duration
		interval   func(Config) *configRuntime.DynamicValue[time.Duration]
	}{
		{
			env: "NAMESPACE_CLEANUP_INTERVAL", defaultGet: DefaultNamespaceCleanupInterval,
			interval: func(c Config) *configRuntime.DynamicValue[time.Duration] {
				return c.Namespaces.CleanupInterval
			},
		},
		{
			env: "SUSPEND_RECONCILE_INTERVAL", defaultGet: DefaultSuspendReconcileInterval,
			interval: func(c Config) *configRuntime.DynamicValue[time.Duration] {
				return c.Namespaces.SuspendReconcileInterval
			},
		},
	}
	for _, knob := range knobs {
		tests := []struct {
			name    string
			env     string
			wantErr bool
			wantGet time.Duration
		}{
			{name: "a sub-second interval fails the boot", env: "500ms", wantErr: true},
			{name: "unset yields the default", wantGet: knob.defaultGet},
		}
		for _, tt := range tests {
			t.Run(knob.env+"/"+tt.name, func(t *testing.T) {
				if tt.env != "" {
					t.Setenv(knob.env, tt.env)
				}
				var conf Config

				err := FromEnv(&conf)

				if tt.wantErr {
					require.ErrorContains(t, err, knob.env)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tt.wantGet, knob.interval(conf).Get())
			})
		}
	}
}

func TestNamespaceSuspendedMessageFromEnv(t *testing.T) {
	t.Setenv("NAMESPACE_SUSPENDED_MESSAGE", "  paused\n")
	var conf Config

	require.NoError(t, FromEnv(&conf))

	assert.Equal(t, "paused", conf.Namespaces.SuspendedMessage)
}

func TestBatchStreamFromEnv(t *testing.T) {
	names := []string{
		"BATCH_STREAM_GATE_RATIO",
		"BATCH_STREAM_ENGAGE_RATIO",
		"BATCH_STREAM_MAX_ACK_DELAY",
		"BATCH_STREAM_HOLD_SECONDS",
	}
	unsetAll := func(t *testing.T) {
		for _, name := range names {
			t.Setenv(name, "")
		}
	}

	t.Run("config-file values survive unset variables", func(t *testing.T) {
		unsetAll(t)

		configFileName := "config.yaml"
		configYaml := `batch_stream:
  gate_ratio: 0.8
  engage_ratio: 0.4
  max_ack_delay: 1500ms
  hold_seconds: 12
`
		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		require.NoError(t, os.WriteFile(filepath, []byte(configYaml), 0o600))

		file, err := os.ReadFile(filepath)
		require.NoError(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.NoError(t, err)

		expected := BatchStream{
			gateRatio:   new(0.8),
			engageRatio: new(0.4),
			maxAckDelay: new(1500 * time.Millisecond),
			holdSeconds: new(12),
		}
		require.Equal(t, expected, config.BatchStream)

		// LoadConfig reads the file before the environment, so an unset variable
		// has to leave the parsed value alone.
		require.NoError(t, FromEnv(&config))
		require.Equal(t, expected, config.BatchStream)
	})

	t.Run("a json config file loads the same fields", func(t *testing.T) {
		configJSON := `{"batch_stream": {"gate_ratio": 0.8, "engage_ratio": 0.4, "max_ack_delay": 1500000000, "hold_seconds": 12}}`
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile([]byte(configJSON), "config.json")
		require.NoError(t, err)
		require.Equal(t, BatchStream{
			gateRatio:   new(0.8),
			engageRatio: new(0.4),
			maxAckDelay: new(1500 * time.Millisecond),
			holdSeconds: new(12),
		}, config.BatchStream)
	})

	t.Run("each variable overrides its field", func(t *testing.T) {
		t.Setenv("BATCH_STREAM_GATE_RATIO", "0.6")
		t.Setenv("BATCH_STREAM_ENGAGE_RATIO", "0.2")
		t.Setenv("BATCH_STREAM_MAX_ACK_DELAY", "750ms")
		t.Setenv("BATCH_STREAM_HOLD_SECONDS", "7")

		config := Config{BatchStream: BatchStream{
			gateRatio:   new(0.99),
			engageRatio: new(0.98),
			maxAckDelay: new(time.Minute),
			holdSeconds: new(99),
		}}
		require.NoError(t, FromEnv(&config))
		require.Equal(t, BatchStream{
			gateRatio:   new(0.6),
			engageRatio: new(0.2),
			maxAckDelay: new(750 * time.Millisecond),
			holdSeconds: new(7),
		}, config.BatchStream)
	})

	t.Run("a ratio outside 0..1 is rejected", func(t *testing.T) {
		for _, name := range []string{"BATCH_STREAM_GATE_RATIO", "BATCH_STREAM_ENGAGE_RATIO"} {
			unsetAll(t)
			t.Setenv(name, "1.5")
			config := Config{}
			require.ErrorContains(t, FromEnv(&config), name)
		}
	})

	t.Run("a gate at or below the engage ratio is rejected", func(t *testing.T) {
		for _, gate := range []string{"0.5", "0.4", "0"} {
			unsetAll(t)
			// engage stays at its 0.5 default
			t.Setenv("BATCH_STREAM_GATE_RATIO", gate)
			config := Config{}
			require.ErrorContains(t, FromEnv(&config), "BATCH_STREAM_GATE_RATIO")
		}
	})

	t.Run("an explicit zero is kept", func(t *testing.T) {
		unsetAll(t)
		t.Setenv("BATCH_STREAM_ENGAGE_RATIO", "0")
		t.Setenv("BATCH_STREAM_MAX_ACK_DELAY", "0s")
		t.Setenv("BATCH_STREAM_HOLD_SECONDS", "0")
		config := Config{}
		require.NoError(t, FromEnv(&config))
		require.Equal(t, BatchStream{
			engageRatio: new(0.0),
			maxAckDelay: new(time.Duration(0)),
			holdSeconds: new(0),
		}, config.BatchStream)
		require.Equal(t, DefaultBatchStreamGateRatio, config.BatchStream.GateRatio())
	})

	t.Run("a negative hold or delay is rejected", func(t *testing.T) {
		for name, value := range map[string]string{
			"BATCH_STREAM_HOLD_SECONDS":  "-1",
			"BATCH_STREAM_MAX_ACK_DELAY": "-1s",
		} {
			unsetAll(t)
			t.Setenv(name, value)
			config := Config{}
			require.ErrorContains(t, FromEnv(&config), name)
		}
	})
}

func TestEnvironmentQueryAdmissionBudget(t *testing.T) {
	assertNonNegativeIntEnv(t, "QUERY_ADMISSION_BUDGET",
		func(c *Config) int { return c.QueryAdmissionBudget })
}

func TestEnvironmentQueryAdmissionMaxQueue(t *testing.T) {
	assertNonNegativeIntEnv(t, "QUERY_ADMISSION_MAX_QUEUE",
		func(c *Config) int { return c.QueryAdmissionMaxQueue })
}

// assertNonNegativeIntEnv checks: positive value taken, unset/0 means "auto",
// negative/garbage rejected.
func assertNonNegativeIntEnv(t *testing.T, envName string, get func(*Config) int) {
	t.Helper()
	factors := []struct {
		name        string
		value       []string
		expected    int
		expectedErr bool
	}{
		{"Valid", []string{"512"}, 512, false},
		{"not given defaults to auto", []string{}, 0, false},
		{"explicit zero means auto", []string{"0"}, 0, false},
		{"negative rejected", []string{"-1"}, 0, true},
		{"not parsable", []string{"nope"}, 0, true},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := setEnvAndParse(t, envName, tt.value)
			if tt.expectedErr {
				require.NotNil(t, err)
			} else {
				require.Nil(t, err)
				require.Equal(t, tt.expected, get(&conf))
			}
		})
	}
}

// setEnvAndParse sets envName when value has exactly one element (empty/nil
// models "unset"), then parses a fresh Config and returns it with any error.
func setEnvAndParse(t *testing.T, envName string, value []string) (Config, error) {
	t.Helper()
	if len(value) == 1 {
		t.Setenv(envName, value[0])
	}
	conf := Config{}
	return conf, FromEnv(&conf)
}

func TestEnvironmentQueryAdmissionControlDisabled(t *testing.T) {
	factors := []struct {
		name     string
		value    []string
		expected bool
	}{
		{"Valid: true", []string{"true"}, true},
		{"Valid: false", []string{"false"}, false},
		{"Valid: 1", []string{"1"}, true},
		{"Valid: 0", []string{"0"}, false},
		{"not given defaults to enabled (not disabled)", []string{}, false},
	}
	for _, tt := range factors {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := setEnvAndParse(t, "QUERY_ADMISSION_CONTROL_DISABLED", tt.value)
			require.Nil(t, err)
			require.NotNil(t, conf.QueryAdmissionControlDisabled)
			require.Equal(t, tt.expected, conf.QueryAdmissionControlDisabled.Get())
		})
	}
}

type indexCollectionPropsCase struct {
	name          string
	env           string
	expectedProps map[string][]string
	errMsg        string
}

// A value both variables share must parse alike, and an error must name the variable that failed.
func TestEnvironmentIndexCollectionProps(t *testing.T) {
	everything := map[string][]string{AllCollections: {AllProperties}}

	shared := []indexCollectionPropsCase{
		{
			// the config file's value stands, which is why every other row
			// starts from a pre-set value
			name:          "unset leaves the config file's value alone",
			expectedProps: everything,
		},
		{
			name:          "* covers every property of every collection",
			env:           "*",
			expectedProps: everything,
		},
		{
			name:          "surrounding spaces are trimmed, not parsed",
			env:           "  Foo:prop1  ",
			expectedProps: map[string][]string{"Foo": {"prop1"}},
		},
		{
			name:          "one property",
			env:           "Foo:prop1",
			expectedProps: map[string][]string{"Foo": {"prop1"}},
		},
		{
			name:          "several properties over several collections",
			env:           "Foo:prop1,prop2;Bar:prop3",
			expectedProps: map[string][]string{"Foo": {"prop1", "prop2"}, "Bar": {"prop3"}},
		},
		{
			name:          "every property of a collection",
			env:           "Foo:*",
			expectedProps: map[string][]string{"Foo": {"*"}},
		},
		{
			name:          "a namespaced collection",
			env:           "acme:Foo:prop1;Bar:prop2",
			expectedProps: map[string][]string{"acme:Foo": {"prop1"}, "Bar": {"prop2"}},
		},
		{
			name:   "a namespaced collection with a tenant is refused",
			env:    "acme:Foo:prop1:tenantA",
			errMsg: "takes no tenants",
		},
		{
			name:   "a namespaced collection with no properties is refused",
			env:    "acme:Foo:",
			errMsg: "with no properties",
		},
		{
			name:   "a property starting with an uppercase letter is refused",
			env:    "Foo:prop1,Prop2",
			errMsg: `property "Prop2" starts with an uppercase letter`,
		},
		{
			name:          "an internal property is taken as written",
			env:           "Foo:_id",
			expectedProps: map[string][]string{"Foo": {"_id"}},
		},
		{
			name:   "* is not a collection beside properties",
			env:    "*:prop1",
			errMsg: "invalid collection name '*'",
		},
		{
			// the same string means no properties to REINDEX_INDEXES_AT_STARTUP,
			// which shares this parser
			name:   "a collection with no properties is refused",
			env:    "Foo",
			errMsg: "with no properties",
		},
		{
			name:   "a collection with an empty property list is refused",
			env:    "Foo:",
			errMsg: "with no properties",
		},
		{
			name:   "a bare collection beside a listed one is refused too",
			env:    "Foo:prop1;Foo",
			errMsg: "both with and without a property list",
		},
		{
			name:   "a tenant is refused, not ignored",
			env:    "Foo:prop1:tenantA",
			errMsg: "takes no tenants",
		},
		{
			name:   "a tenant is refused even without properties",
			env:    "Foo::tenantA",
			errMsg: "takes no tenants",
		},
		{
			name:   "an unparseable value fails",
			env:    "foo:prop1",
			errMsg: "parse",
		},
	}

	envs := []struct {
		name  string
		props func(*Persistence) *map[string][]string
		cases []indexCollectionPropsCase
	}{
		{
			name:  "INDEX_RANGEABLE_IN_MEMORY",
			props: func(p *Persistence) *map[string][]string { return &p.IndexRangeableInMemoryProps },
			// only this variable takes a boolean
			cases: []indexCollectionPropsCase{
				{name: "true covers everything", env: "true", expectedProps: everything},
				{name: "1 covers everything", env: "1", expectedProps: everything},
				{name: "on covers everything", env: "on", expectedProps: everything},
				{name: "enabled covers everything", env: "enabled", expectedProps: everything},
				// "True" matches ClassNameRegexCore, so a parse-first order would
				// read it as a collection of that name
				{name: "True covers everything", env: "True", expectedProps: everything},
				// a ConfigMap written as a "|" block scalar delivers this
				{name: "a trailing newline is trimmed, not parsed", env: "true\n", expectedProps: everything},
				{name: "false covers nothing", env: "false"},
				{name: "off covers nothing", env: "off"},
				{name: "0 covers nothing", env: "0"},
				{name: "no covers nothing rather than failing", env: "no"},
			},
		},
		{
			name:  "INDEX_FILTERABLE_MMAP",
			props: func(p *Persistence) *map[string][]string { return &p.IndexFilterableMMapProps },
			// "*" is its only way to say everything
			cases: []indexCollectionPropsCase{
				{name: "true is refused", env: "true", errMsg: "invalid collection name"},
				{name: "True is refused", env: "True", errMsg: "with no properties"},
				{name: "false is refused", env: "false", errMsg: "invalid collection name"},
				{name: "1 is refused", env: "1", errMsg: "invalid collection name"},
			},
		},
	}

	for _, env := range envs {
		for _, tt := range append(slices.Clone(shared), env.cases...) {
			t.Run(env.name+"/"+tt.name, func(t *testing.T) {
				// spelled out rather than taken from the constant, because this
				// is what an operator types
				t.Setenv(env.name, tt.env)

				// pre-set the way a config file would, so a value is seen to
				// replace it rather than add to it
				conf := Config{}
				*env.props(&conf.Persistence) = everything
				err := FromEnv(&conf)
				if tt.errMsg != "" {
					require.ErrorContains(t, err, tt.errMsg)
					require.ErrorContains(t, err, env.name, "the error names the variable that failed")
					return
				}
				require.NoError(t, err)
				require.Equal(t, tt.expectedProps, *env.props(&conf.Persistence))
			})
		}
	}
}

// A reindex matches a property by name, so "*" would reindex nothing and say
// so only at Debug level.
func TestEnvironmentReindexIndexesAtStartupRejectsAllProperties(t *testing.T) {
	tests := []struct {
		name   string
		env    string
		errMsg string
	}{
		{name: "named properties are reindexed", env: "Foo:prop1,prop2"},
		{name: "every property is refused", env: "Foo:*", errMsg: "takes no"},
		{name: "every property is refused beside a named one", env: "Foo:prop1,*", errMsg: "takes no"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("REINDEX_INDEXES_AT_STARTUP", tt.env)

			conf := Config{}
			err := FromEnv(&conf)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestEnvironmentReindexVectorDimensions(t *testing.T) {
	tests := []struct {
		name                 string
		env                  map[string]string
		expectedReindex      bool
		expectedToRoaringSet bool
	}{
		{name: "not given", env: nil},
		{
			name:            "reindex",
			env:             map[string]string{"REINDEX_VECTOR_DIMENSIONS_AT_STARTUP": "true"},
			expectedReindex: true,
		},
		{
			name:                 "to roaring set",
			env:                  map[string]string{"REINDEX_VECTOR_DIMENSIONS_TO_ROARINGSET_AT_STARTUP": "true"},
			expectedToRoaringSet: true,
		},
		{
			name: "to roaring set disabled",
			env:  map[string]string{"REINDEX_VECTOR_DIMENSIONS_TO_ROARINGSET_AT_STARTUP": "false"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}
			conf := Config{}
			require.NoError(t, FromEnv(&conf))
			require.Equal(t, tt.expectedReindex, conf.ReindexVectorDimensionsAtStartup)
			require.Equal(t, tt.expectedToRoaringSet, conf.ReindexVectorDimensionsToRoaringsetAtStartup)
		})
	}
}

func TestEnvironmentBackupDedupeEnabled(t *testing.T) {
	strPtr := func(v string) *string { return &v }
	boolPtr := func(v bool) *bool { return &v }
	tests := []struct {
		name     string
		env      *string
		fromFile *bool
		expected bool
	}{
		{name: "unset defaults to off", expected: false},
		{name: "unset keeps the config file value", fromFile: boolPtr(true), expected: true},
		{name: "empty is off", env: strPtr(""), expected: false},
		{name: "false is off", env: strPtr("false"), expected: false},
		{name: "true is on", env: strPtr("true"), expected: true},
		{name: "on is on", env: strPtr("on"), expected: true},
		{name: "env overrides the config file value", env: strPtr("false"), fromFile: boolPtr(true), expected: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BACKUP_DEDUPE_ENABLED", "")
			if tc.env == nil {
				require.NoError(t, os.Unsetenv("BACKUP_DEDUPE_ENABLED"))
			} else {
				t.Setenv("BACKUP_DEDUPE_ENABLED", *tc.env)
			}

			conf := Config{}
			if tc.fromFile != nil {
				conf.Backup.DedupeEnabled = configRuntime.NewDynamicValue(*tc.fromFile)
			}
			require.NoError(t, FromEnv(&conf))
			assert.Equal(t, tc.expected, conf.Backup.DedupeEnabled.Get())
		})
	}
}

func TestEnvironmentBackupDedupeConvergenceTimeout(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		expected time.Duration
		wantErr  bool
	}{
		{name: "unset uses the default", value: "", expected: DefaultBackupDedupeConvergenceTimeout},
		{name: "valid value is parsed", value: "30s", expected: 30 * time.Second},
		{name: "API minimum is accepted", value: "1s", expected: time.Second},
		{name: "API maximum is accepted", value: "600s", expected: 600 * time.Second},
		{name: "below the API minimum is rejected", value: "500ms", wantErr: true},
		{name: "above the API maximum is rejected", value: "601s", wantErr: true},
		{name: "zero is rejected", value: "0s", wantErr: true},
		{name: "negative is rejected", value: "-5s", wantErr: true},
		{name: "unitless is rejected", value: "15", wantErr: true},
		{name: "non-duration is rejected", value: "soon", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BACKUP_DEDUPE_CONVERGENCE_TIMEOUT", tc.value)

			conf := Config{}
			err := FromEnv(&conf)
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "BACKUP_DEDUPE_CONVERGENCE_TIMEOUT")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expected, conf.Backup.DedupeConvergenceTimeout.Get())
		})
	}
}

func TestEnvironmentHNSWMaxSearchEF(t *testing.T) {
	tests := []struct {
		name          string
		maxResults    string
		maxEF         string
		fileMaxEF     int64 // hnsw_max_search_ef parsed from the config file
		expectedMaxEF int64
		expectErr     bool
	}{
		{name: "unset uses the cap's own default", expectedMaxEF: DefaultHNSWMaxSearchEF},
		// the cap is a beam width, QUERY_MAXIMUM_RESULTS a result count: a
		// deployment that lowers the latter keeps the ef its collections run at
		{name: "QUERY_MAXIMUM_RESULTS does not apply", maxResults: "100", expectedMaxEF: DefaultHNSWMaxSearchEF},
		{name: "explicit value wins", maxResults: "5000", maxEF: "20000", expectedMaxEF: 20000},
		{name: "zero falls back to the default", maxResults: "5000", maxEF: "0", expectedMaxEF: DefaultHNSWMaxSearchEF},
		{name: "negative rejected", maxEF: "-1", expectErr: true},
		{name: "not a number rejected", maxEF: "abc", expectErr: true},
		{name: "broken QUERY_MAXIMUM_RESULTS leaves the cap alone", maxResults: "0", expectedMaxEF: DefaultHNSWMaxSearchEF},
		{name: "config file value kept when env unset", maxResults: "5000", fileMaxEF: 777, expectedMaxEF: 777},
		{name: "env overrides config file value", fileMaxEF: 777, maxEF: "20000", expectedMaxEF: 20000},
		{name: "zero env falls back to config file value", fileMaxEF: 777, maxEF: "0", expectedMaxEF: 777},
		{name: "negative config file value rejected", fileMaxEF: -5, expectErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.maxResults != "" {
				t.Setenv("QUERY_MAXIMUM_RESULTS", tt.maxResults)
			}
			if tt.maxEF != "" {
				t.Setenv("HNSW_MAX_SEARCH_EF", tt.maxEF)
			}
			conf := Config{HNSWMaxSearchEF: tt.fileMaxEF}
			err := FromEnv(&conf)

			if tt.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expectedMaxEF, conf.HNSWMaxSearchEF)
		})
	}
}

func TestEnvironmentDefaultShardingCount(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		expected    int
		expectError bool
	}{
		{"default when unset", "", 0, false},
		{"zero", "0", 0, false},
		{"custom", "12", 12, false},
		{"at max", "512", 512, false},
		{"over max rejected", "513", 0, true},
		{"negative rejected", "-1", 0, true},
		{"unparseable rejected", "abc", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("DEFAULT_SHARDING_COUNT", tt.value)

			conf := Config{}
			err := FromEnv(&conf)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, conf.DefaultShardingCount.Get())
			}
		})
	}
}

func TestEnvironmentHFreshMaxSearchProbe(t *testing.T) {
	tests := []struct {
		name             string
		maxResults       string
		maxProbe         string
		fileMaxProbe     int64 // hfresh_max_search_probe parsed from the config file
		expectedMaxProbe int64
		expectErr        bool
	}{
		{name: "unset uses the cap's own default", expectedMaxProbe: DefaultHFreshMaxSearchProbe},
		{name: "QUERY_MAXIMUM_RESULTS does not apply", maxResults: "100", expectedMaxProbe: DefaultHFreshMaxSearchProbe},
		{name: "explicit value wins", maxResults: "5000", maxProbe: "20000", expectedMaxProbe: 20000},
		{name: "zero falls back to the default", maxResults: "5000", maxProbe: "0", expectedMaxProbe: DefaultHFreshMaxSearchProbe},
		{name: "negative rejected", maxProbe: "-1", expectErr: true},
		{name: "not a number rejected", maxProbe: "abc", expectErr: true},
		{name: "broken QUERY_MAXIMUM_RESULTS leaves the cap alone", maxResults: "0", expectedMaxProbe: DefaultHFreshMaxSearchProbe},
		{name: "config file value kept when env unset", maxResults: "5000", fileMaxProbe: 777, expectedMaxProbe: 777},
		{name: "env overrides config file value", fileMaxProbe: 777, maxProbe: "20000", expectedMaxProbe: 20000},
		{name: "zero env falls back to config file value", fileMaxProbe: 777, maxProbe: "0", expectedMaxProbe: 777},
		{name: "negative config file value rejected", fileMaxProbe: -5, expectErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.maxResults != "" {
				t.Setenv("QUERY_MAXIMUM_RESULTS", tt.maxResults)
			}
			if tt.maxProbe != "" {
				t.Setenv("HFRESH_MAX_SEARCH_PROBE", tt.maxProbe)
			}
			conf := Config{HFreshMaxSearchProbe: tt.fileMaxProbe}
			err := FromEnv(&conf)

			if tt.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expectedMaxProbe, conf.HFreshMaxSearchProbe)
		})
	}
}

func TestParseRAFTConfig_AuthSecret(t *testing.T) {
	const (
		secret = "valid-raft-auth-secret-0123456789"
		// short is one byte under the 32-byte minimum.
		short = "short-raft-auth-secret-01234567"
	)
	for _, tc := range []struct {
		name        string
		env         map[string]string
		wantSecret  string
		wantEnforce bool
		wantErr     string
	}{
		{
			name: "unset means disabled, and the setting defaults to false",
		},
		{
			name:       "secret only",
			env:        map[string]string{"RAFT_AUTH_SECRET": secret},
			wantSecret: secret,
		},
		{
			name:    "a short secret is an error",
			env:     map[string]string{"RAFT_AUTH_SECRET": short},
			wantErr: "RAFT_AUTH_SECRET must be at least 32 bytes long",
		},
		{
			name:       "a 32-byte secret is accepted",
			env:        map[string]string{"RAFT_AUTH_SECRET": short + "8"},
			wantSecret: short + "8",
		},
		{
			name:        "RAFT_AUTH_ENFORCE gives the setting's default",
			env:         map[string]string{"RAFT_AUTH_SECRET": secret, "RAFT_AUTH_ENFORCE": "true"},
			wantSecret:  secret,
			wantEnforce: true,
		},
		{
			name:    "RAFT_AUTH_ENFORCE without a secret is an error",
			env:     map[string]string{"RAFT_AUTH_ENFORCE": "true"},
			wantErr: "RAFT_AUTH_ENFORCE is true but RAFT_AUTH_SECRET is not set",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Clear these so the runner's environment cannot leak into a
			// case. The parser treats an empty value as unset.
			for _, k := range []string{"RAFT_AUTH_SECRET", "RAFT_AUTH_ENFORCE"} {
				t.Setenv(k, "")
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg, err := parseRAFTConfig("node1")
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantSecret, cfg.AuthSecret)
			require.NotNil(t, cfg.AuthEnforce)
			require.Equal(t, tc.wantEnforce, cfg.AuthEnforce.Get())
		})
	}
}

func TestDefaultShardingCountRuntimeValidation(t *testing.T) {
	t.Setenv("DEFAULT_SHARDING_COUNT", "12")
	conf := Config{}
	require.NoError(t, FromEnv(&conf))
	registered := BuildRegisteredRuntimeConfig(&conf)
	logger, _ := logrustest.NewNullLogger()

	apply := func(yaml string) {
		t.Helper()
		parsed, err := ParseRuntimeConfig([]byte(yaml))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(logger, registered, parsed, map[string]struct{}{}, nil))
	}

	apply("default_sharding_count: 8\n")
	assert.Equal(t, 8, conf.DefaultShardingCount.Get())

	apply("default_sharding_count: 513\n")
	assert.Equal(t, 8, conf.DefaultShardingCount.Get(), "an override above the max must not apply")

	apply("default_sharding_count: -1\n")
	assert.Equal(t, 8, conf.DefaultShardingCount.Get(), "a negative override must not apply")

	apply("default_sharding_count: 512\n")
	assert.Equal(t, 512, conf.DefaultShardingCount.Get())
}
