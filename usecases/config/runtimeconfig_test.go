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
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4/json"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config/parser"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestParseRuntimeConfig(t *testing.T) {
	// parser should not fail if any unknown fields exist in the file
	t.Run("parser should not fail if any unknown fields exist in the file", func(t *testing.T) {
		// rationale: in case of downgrade, the config file might contain
		// fields that are not known to the current version. We should ignore
		// them, not fail.

		// note: typo and unknown field should be ignored and known fields should be parsed correctly
		buf := []byte(`unknown_field: true
autoschema_enbaled: true
maximum_allowed_collections_count: 13
`)
		cfg, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)
		// typo should be ignored, default value should be returned
		assert.Equal(t, false, cfg.AutoschemaEnabled.Get())
		// valid field should be parsed correctly
		assert.Equal(t, 13, cfg.MaximumAllowedCollectionsCount.Get())
	})

	t.Run("slice fields accept multiple YAML shapes", func(t *testing.T) {
		cases := []struct {
			name            string
			yaml            string
			wantVector      []string
			wantCompression []string
		}{
			{
				name: "empty-string scalar is equivalent to empty list",
				yaml: `allowed_vector_index_types: ""
allowed_compression_types: ""`,
			},
			{
				name: "comma-separated scalar splits into elements",
				yaml: `allowed_vector_index_types: "hfresh,hnsw,dynamic,flat"
allowed_compression_types: "pq,bq"`,
				wantVector:      []string{"hfresh", "hnsw", "dynamic", "flat"},
				wantCompression: []string{"pq", "bq"},
			},
			{
				name: "explicit YAML list decodes as-is",
				yaml: `allowed_vector_index_types: ["hfresh", "hnsw", "dynamic", "flat"]
allowed_compression_types: ["pq", "bq"]`,
				wantVector:      []string{"hfresh", "hnsw", "dynamic", "flat"},
				wantCompression: []string{"pq", "bq"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfg, err := ParseRuntimeConfig([]byte(tc.yaml))
				require.NoError(t, err)
				assert.Equal(t, tc.wantVector, cfg.AllowedVectorIndexTypes.Get())
				assert.Equal(t, tc.wantCompression, cfg.AllowedCompressionTypes.Get())
			})
		}
	})

	t.Run("a malformed field is skipped and reported, valid fields still apply", func(t *testing.T) {
		// empty-string into an int field cannot decode; it must be skipped and
		// reported, while the other valid keys in the same document are applied.
		in := []byte(`maximum_allowed_collections_count: ""
maximum_allowed_objects_count: 42
autoschema_enabled: true`)

		cfg, fieldErrs, err := ParseRuntimeConfigPartial(in)
		require.NoError(t, err)

		require.Len(t, fieldErrs, 1)
		assert.Equal(t, "maximum_allowed_collections_count", fieldErrs[0].Field)

		// bad field left unset (nil pointer → Get() returns zero value)
		assert.Equal(t, 0, cfg.MaximumAllowedCollectionsCount.Get())
		// sibling valid fields still applied
		assert.Equal(t, 42, cfg.MaximumAllowedObjectsCount.Get())
		assert.Equal(t, true, cfg.AutoschemaEnabled.Get())

		// back-compat wrapper drops field errors and does not fail the load
		_, werr := ParseRuntimeConfig(in)
		require.NoError(t, werr)
	})

	t.Run("malformed document is still a fatal error", func(t *testing.T) {
		// a top-level scalar (no mapping) can't be decoded field-by-field
		_, _, err := ParseRuntimeConfigPartial([]byte(`maximum_allowed_collections_count=13`))
		require.Error(t, err)
	})

	t.Run("YAML tag should be lower_snake_case", func(t *testing.T) {
		var r WeaviateRuntimeConfig

		jd, err := json.Marshal(r)
		require.NoError(t, err)

		var vv map[string]any
		require.NoError(t, json.Unmarshal(jd, &vv))

		for k := range vv {
			// check if all the keys lower_snake_case.
			assertConfigKey(t, k)
		}
	})

	t.Run("JSON tag should be lower_snake_case in the runtime config", func(t *testing.T) {
		var r WeaviateRuntimeConfig

		yd, err := yaml.Marshal(r)
		require.NoError(t, err)

		var vv map[string]any
		require.NoError(t, yaml.Unmarshal(yd, &vv))

		for k := range vv {
			// check if all the keys lower_snake_case.
			assertConfigKey(t, k)
		}
	})
}

func TestDisableGraphQLRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	t.Run("parses disable_graphql from the overrides file", func(t *testing.T) {
		cfg, err := ParseRuntimeConfig([]byte("disable_graphql: true"))
		require.NoError(t, err)
		assert.Equal(t, true, cfg.DisableGraphQL.Get())
	})

	t.Run("override wins over the env default, then removal reverts (env default false)", func(t *testing.T) {
		source := &WeaviateRuntimeConfig{
			DisableGraphQL: runtime.NewDynamicValue(false),
		}

		parsed, err := ParseRuntimeConfig([]byte("disable_graphql: true"))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, true, source.DisableGraphQL.Get())

		parsed, err = ParseRuntimeConfig([]byte(""))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, false, source.DisableGraphQL.Get())
	})

	t.Run("removal reverts to the env default, not a hardcoded false", func(t *testing.T) {
		// Seed def=true (the DISABLE_GRAPHQL=true-at-boot operator). This is the case
		// that discriminates a correct Reset() — which reverts to def — from one that
		// zeroes the value: pushing a transient disable_graphql=false and then removing
		// the key must land back on true, not false.
		source := &WeaviateRuntimeConfig{
			DisableGraphQL: runtime.NewDynamicValue(true),
		}

		parsed, err := ParseRuntimeConfig([]byte("disable_graphql: false"))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, false, source.DisableGraphQL.Get())

		parsed, err = ParseRuntimeConfig([]byte(""))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, true, source.DisableGraphQL.Get())
	})

	t.Run("hook keyed on the DisableGraphQL field fires only on change", func(t *testing.T) {
		// The lazy GraphQL rebuild relies on this hook firing when the flag flips;
		// the key must match the struct field name, and a no-op reload must not fire.
		source := &WeaviateRuntimeConfig{DisableGraphQL: runtime.NewDynamicValue(false)}
		var calls int
		hooks := map[string]func() error{"DisableGraphQL": func() error { calls++; return nil }}

		apply := func(yaml string) {
			parsed, err := ParseRuntimeConfig([]byte(yaml))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, hooks))
		}

		apply("disable_graphql: true")
		assert.Equal(t, 1, calls)
		apply("disable_graphql: true") // unchanged
		assert.Equal(t, 1, calls)
		apply("disable_graphql: false")
		assert.Equal(t, 2, calls)
	})
}

// The env var sets the default, the overrides file changes it through the
// registered config, and removing the key restores the env value.
func TestDisableEndpointsWithoutClassConfig(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	flags := []struct {
		env   string
		key   string
		value func(Config) *runtime.DynamicValue[bool]
	}{
		{
			env: "DISABLE_OBJECT_ID_ENDPOINTS_WITHOUT_CLASS", key: "disable_object_id_endpoints_without_class",
			value: func(c Config) *runtime.DynamicValue[bool] { return c.DisableObjectIDEndpointsWithoutClass },
		},
		{
			env: "DISABLE_OBJECTS_LIST_WITHOUT_CLASS", key: "disable_objects_list_without_class",
			value: func(c Config) *runtime.DynamicValue[bool] { return c.DisableObjectsListWithoutClass },
		},
		{
			env: "DISABLE_MULTI_TARGET_REFERENCES_WITHOUT_CLASS", key: "disable_multi_target_references_without_class",
			value: func(c Config) *runtime.DynamicValue[bool] { return c.DisableMultiTargetReferencesWithoutClass },
		},
	}
	for _, f := range flags {
		for _, envSet := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s=%t", f.env, envSet), func(t *testing.T) {
				if envSet {
					t.Setenv(f.env, "true")
				}
				conf := Config{}
				require.NoError(t, FromEnv(&conf))
				require.Equal(t, envSet, f.value(conf).Get())

				registered := BuildRegisteredRuntimeConfig(&conf)
				apply := func(overrides string) {
					parsed, err := ParseRuntimeConfig([]byte(overrides))
					require.NoError(t, err)
					require.NoError(t, UpdateRuntimeConfig(log, registered, parsed, nil, nil))
				}

				apply(fmt.Sprintf("%s: %t", f.key, !envSet))
				assert.Equal(t, !envSet, f.value(conf).Get())

				apply("")
				assert.Equal(t, envSet, f.value(conf).Get())
			})
		}
	}
}

func TestBackupMaxIndividualFilesRuntimeOverride(t *testing.T) {
	// ParseRuntimeConfig ignores unknown keys, so only an explicit assertion catches a
	// renamed or misspelled yaml tag.
	t.Run("yaml key is parsed", func(t *testing.T) {
		cfg, err := ParseRuntimeConfig([]byte(`backup_max_individual_files: 250`))
		require.NoError(t, err)
		assert.Equal(t, 250, cfg.BackupMaxIndividualFiles.Get())
	})

	t.Run("override applies to the env-registered value and rejects non-positive", func(t *testing.T) {
		t.Setenv("BACKUP_MAX_INDIVIDUAL_FILES", "40")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		require.Equal(t, 40, conf.Backup.MaxIndividualFiles.Get())

		require.NoError(t, conf.Backup.MaxIndividualFiles.SetValue(250))
		assert.Equal(t, 250, conf.Backup.MaxIndividualFiles.Get())

		// The validator is attached to the value, so it guards the runtime path too.
		require.Error(t, conf.Backup.MaxIndividualFiles.SetValue(0))
		assert.Equal(t, 250, conf.Backup.MaxIndividualFiles.Get())

		// Removing the key from the overrides file restores the env-supplied value.
		conf.Backup.MaxIndividualFiles.Reset()
		assert.Equal(t, 40, conf.Backup.MaxIndividualFiles.Get())
	})
}

// An invalid lsm_max_segment_size leaves the last valid limit in place, and removing the key restores the value FromEnv set.
func TestLSMMaxSegmentSizeRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	t.Setenv("PERSISTENCE_LSM_MAX_SEGMENT_SIZE", "5GiB")
	conf := Config{}
	require.NoError(t, FromEnv(&conf))
	require.Error(t, conf.Persistence.LSMMaxSegmentSize.SetValue(-1), "the validator also guards values set at runtime")

	reg := BuildRegisteredRuntimeConfig(&conf)
	require.Same(t, conf.Persistence.LSMMaxSegmentSize, reg.LSMMaxSegmentSize)
	parse := NewRuntimeConfigParser(log)

	steps := []struct {
		name           string
		yaml           string
		wantSkipped    bool
		wantSize       runtime.ByteSize
		wantAutoschema bool
	}{
		{"set", "lsm_max_segment_size: 10GiB\nautoschema_enabled: true", false, 10 << 30, true},
		{"unknown unit", "lsm_max_segment_size: 10XB\nautoschema_enabled: false", true, 10 << 30, false},
		{"negative", "lsm_max_segment_size: -1\nautoschema_enabled: true", true, 10 << 30, true},
		{"zero means unlimited", "lsm_max_segment_size: 0\nautoschema_enabled: true", false, 0, true},
		{"key removed restores the env value", "autoschema_enabled: true", false, 5 << 30, true},
	}
	for _, step := range steps {
		skipped := map[string]struct{}{}
		parsed, err := parse([]byte(step.yaml), skipped)
		require.NoError(t, err, step.name)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, skipped, nil), step.name)

		_, gotSkipped := skipped["lsm_max_segment_size"]
		assert.Equal(t, step.wantSkipped, gotSkipped, step.name)
		assert.Equal(t, step.wantSize, conf.Persistence.LSMMaxSegmentSize.Get(), step.name)
		assert.Equal(t, step.wantAutoschema, conf.AutoSchema.Enabled.Get(), step.name)
	}
}

func TestRuntimeConfigQueryAdmissionControlDisabled(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	// Default (server flag) is enabled, i.e. not disabled.
	source := &WeaviateRuntimeConfig{
		QueryAdmissionControlDisabled: runtime.NewDynamicValue(false),
	}
	require.False(t, source.QueryAdmissionControlDisabled.Get())

	// A runtime override flips the kill switch on live.
	parsed, err := ParseRuntimeConfig([]byte("query_admission_control_disabled: true"))
	require.NoError(t, err)
	require.NotNil(t, parsed.QueryAdmissionControlDisabled)
	require.True(t, parsed.QueryAdmissionControlDisabled.Get())

	require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
	require.True(t, source.QueryAdmissionControlDisabled.Get())

	// Removing the override reverts to the default (enabled).
	parsed, err = ParseRuntimeConfig([]byte(""))
	require.NoError(t, err)
	require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
	require.False(t, source.QueryAdmissionControlDisabled.Get())
}

func TestDisableDimensionMetricsRuntimeOverride(t *testing.T) {
	// ParseRuntimeConfig ignores unknown keys, so only an explicit assertion catches a
	// renamed or misspelled yaml tag.
	t.Run("yaml key is parsed", func(t *testing.T) {
		cfg, err := ParseRuntimeConfig([]byte(`disable_dimension_metrics: true`))
		require.NoError(t, err)
		assert.Equal(t, true, cfg.DisableDimensionMetrics.Get())
	})

	t.Run("override applies to the env-registered value and removal restores it", func(t *testing.T) {
		log := logrus.New()
		log.SetOutput(io.Discard)

		t.Setenv("DIMENSION_METRICS_DISABLED", "true")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		require.Equal(t, true, conf.DisableDimensionMetrics.Get())

		reg := &WeaviateRuntimeConfig{DisableDimensionMetrics: conf.DisableDimensionMetrics}

		parsed, err := ParseRuntimeConfig([]byte(`disable_dimension_metrics: false`))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, false, conf.DisableDimensionMetrics.Get())

		// Removing the key from the overrides file restores the env-supplied value.
		parsed, err = ParseRuntimeConfig(nil)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, true, conf.DisableDimensionMetrics.Get())
	})
}

func TestHookKeyMatchesAnyField(t *testing.T) {
	tests := []struct {
		name    string
		hookKey string
		want    bool
	}{
		{name: "a whole field name", hookKey: "DisableGraphQL", want: true},
		{name: "a prefix of a field name", hookKey: "OIDC", want: true},
		{
			// NamespaceCleanupInterval is the field. The rule is a prefix
			// match, so naming its tail names nothing.
			name:    "a substring that is not a prefix",
			hookKey: "CleanupInterval",
		},
		{name: "a name no field carries", hookKey: "NoSuchKnob"},
		{name: "the empty key, which names every field", hookKey: "", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, HookKeyMatchesAnyField(tt.hookKey))
		})
	}
}

func TestUpdateRuntimeConfig(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	t.Run("updating should reflect changes in registered configs", func(t *testing.T) {
		var (
			colCount                 runtime.DynamicValue[int]
			autoSchema               runtime.DynamicValue[bool]
			asyncRep                 runtime.DynamicValue[bool]
			readLogLevel             runtime.DynamicValue[string]
			writeLogLevel            runtime.DynamicValue[string]
			revectorizeCheckDisabled runtime.DynamicValue[bool]
			raftDrainSleep           runtime.DynamicValue[time.Duration]
			raftTimeoutsMultiplier   runtime.DynamicValue[int]
		)

		reg := &WeaviateRuntimeConfig{
			MaximumAllowedCollectionsCount: &colCount,
			AutoschemaEnabled:              &autoSchema,
			AsyncReplicationDisabled:       &asyncRep,
			TenantActivityReadLogLevel:     &readLogLevel,
			TenantActivityWriteLogLevel:    &writeLogLevel,
			RevectorizeCheckDisabled:       &revectorizeCheckDisabled,
			RaftDrainSleep:                 &raftDrainSleep,
			RaftTimoutsMultiplier:          &raftTimeoutsMultiplier,
		}

		// parsed from yaml configs for example
		buf := []byte(`autoschema_enabled: true
maximum_allowed_collections_count: 13`)
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)

		// before update (zero values)
		assert.Equal(t, false, autoSchema.Get())
		assert.Equal(t, 0, colCount.Get())

		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))

		// after update (reflect from parsed values)
		assert.Equal(t, true, autoSchema.Get())
		assert.Equal(t, 13, colCount.Get())
	})

	t.Run("a malformed field keeps the previously-applied value", func(t *testing.T) {
		var (
			colCount   runtime.DynamicValue[int]  // default 0
			autoSchema runtime.DynamicValue[bool] // default false
		)
		reg := &WeaviateRuntimeConfig{
			MaximumAllowedCollectionsCount: &colCount,
			AutoschemaEnabled:              &autoSchema,
		}

		// 1. apply a valid override (13 differs from the default 0)
		parsed, err := ParseRuntimeConfig([]byte(`maximum_allowed_collections_count: 13`))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 13, colCount.Get())

		// 2. reload where that same field is malformed, alongside a valid sibling
		parsed, fieldErrs, err := ParseRuntimeConfigPartial([]byte(`maximum_allowed_collections_count: "not-an-int"
autoschema_enabled: true`))
		require.NoError(t, err)
		require.Len(t, fieldErrs, 1)
		assert.Equal(t, "maximum_allowed_collections_count", fieldErrs[0].Field)

		skipped := map[string]struct{}{fieldErrs[0].Field: {}}
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, skipped, nil))

		// malformed field keeps the previously-applied 13: not reset to the
		// default 0, and not the bad value
		assert.Equal(t, 13, colCount.Get())
		// the valid sibling field still applies
		assert.Equal(t, true, autoSchema.Get())
	})

	t.Run("Add and remove workflow", func(t *testing.T) {
		// 1. We start with empty overrides and see it doesn't change the .Get() value of source configs.
		// 2. We add some overrides. Check .Get() value
		// 3. Remove the overrides. check .Get() value goes back to default

		source := &WeaviateRuntimeConfig{
			MaximumAllowedCollectionsCount: runtime.NewDynamicValue(10),
			AutoschemaEnabled:              runtime.NewDynamicValue(true),
			AsyncReplicationDisabled:       runtime.NewDynamicValue(true),
			TenantActivityReadLogLevel:     runtime.NewDynamicValue("INFO"),
			TenantActivityWriteLogLevel:    runtime.NewDynamicValue("INFO"),
			RevectorizeCheckDisabled:       runtime.NewDynamicValue(true),
		}

		assert.Equal(t, 10, source.MaximumAllowedCollectionsCount.Get())
		assert.Equal(t, true, source.AutoschemaEnabled.Get())
		assert.Equal(t, true, source.AsyncReplicationDisabled.Get())
		assert.Equal(t, "INFO", source.TenantActivityReadLogLevel.Get())
		assert.Equal(t, "INFO", source.TenantActivityWriteLogLevel.Get())
		assert.Equal(t, true, source.RevectorizeCheckDisabled.Get())

		// Empty Parsing
		buf := []byte("")
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)

		assert.Nil(t, parsed.AsyncReplicationDisabled)
		assert.Nil(t, parsed.MaximumAllowedCollectionsCount)
		assert.Nil(t, parsed.AutoschemaEnabled)
		assert.Nil(t, parsed.TenantActivityReadLogLevel)
		assert.Nil(t, parsed.TenantActivityWriteLogLevel)
		assert.Nil(t, parsed.RevectorizeCheckDisabled)

		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, 10, source.MaximumAllowedCollectionsCount.Get())
		assert.Equal(t, true, source.AutoschemaEnabled.Get())
		assert.Equal(t, true, source.AsyncReplicationDisabled.Get())
		assert.Equal(t, "INFO", source.TenantActivityReadLogLevel.Get())
		assert.Equal(t, "INFO", source.TenantActivityWriteLogLevel.Get())
		assert.Equal(t, true, source.RevectorizeCheckDisabled.Get())

		// Non-empty parsing
		buf = []byte(`autoschema_enabled: false
maximum_allowed_collections_count: 13`) // leaving out `asyncRep` config
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)

		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, 13, source.MaximumAllowedCollectionsCount.Get()) // changed
		assert.Equal(t, false, source.AutoschemaEnabled.Get())           // changed
		assert.Equal(t, true, source.AsyncReplicationDisabled.Get())
		assert.Equal(t, "INFO", source.TenantActivityReadLogLevel.Get())
		assert.Equal(t, "INFO", source.TenantActivityWriteLogLevel.Get())
		assert.Equal(t, true, source.RevectorizeCheckDisabled.Get())

		// Empty parsing again. Should go back to default values
		buf = []byte("")
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)

		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, 10, source.MaximumAllowedCollectionsCount.Get())
		assert.Equal(t, true, source.AutoschemaEnabled.Get())
		assert.Equal(t, true, source.AsyncReplicationDisabled.Get())
		assert.Equal(t, "INFO", source.TenantActivityReadLogLevel.Get())
		assert.Equal(t, "INFO", source.TenantActivityWriteLogLevel.Get())
		assert.Equal(t, true, source.RevectorizeCheckDisabled.Get())
	})

	t.Run("Reset() of non-exist config values in parsed yaml shouldn't panic", func(t *testing.T) {
		var (
			colCount   runtime.DynamicValue[int]
			autoSchema runtime.DynamicValue[bool]
			// leaving out `asyncRep` config
		)

		reg := &WeaviateRuntimeConfig{
			MaximumAllowedCollectionsCount: &colCount,
			AutoschemaEnabled:              &autoSchema,
			// leaving out `asyncRep` config
		}

		// parsed from yaml configs for example
		buf := []byte(`autoschema_enabled: true
maximum_allowed_collections_count: 13`) // leaving out `asyncRep` config
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)

		// before update (zero values)
		assert.Equal(t, false, autoSchema.Get())
		assert.Equal(t, 0, colCount.Get())

		require.NotPanics(t, func() { UpdateRuntimeConfig(log, reg, parsed, nil, nil) })

		// after update (reflect from parsed values)
		assert.Equal(t, true, autoSchema.Get())
		assert.Equal(t, 13, colCount.Get())
	})

	t.Run("updating config should split out corresponding log lines", func(t *testing.T) {
		log := logrus.New()
		logs := bytes.Buffer{}
		log.SetOutput(&logs)

		var (
			colCount   = runtime.NewDynamicValue(7)
			autoSchema runtime.DynamicValue[bool]
		)

		reg := &WeaviateRuntimeConfig{
			MaximumAllowedCollectionsCount: colCount,
			AutoschemaEnabled:              &autoSchema,
		}

		// parsed from yaml configs for example
		buf := []byte(`autoschema_enabled: true
maximum_allowed_collections_count: 13`) // leaving out `asyncRep` config
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)

		// before update (zero values)
		assert.Equal(t, false, autoSchema.Get())
		assert.Equal(t, 7, colCount.Get())

		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Contains(t, logs.String(), `level=info msg="runtime overrides: config 'MaximumAllowedCollectionsCount' changed from '7' to '13'" action=runtime_overrides_changed field=MaximumAllowedCollectionsCount new_value=13 old_value=7`)
		assert.Contains(t, logs.String(), `level=info msg="runtime overrides: config 'AutoschemaEnabled' changed from 'false' to 'true'" action=runtime_overrides_changed field=AutoschemaEnabled new_value=true old_value=false`)
		logs.Reset()

		// change configs
		buf = []byte(`autoschema_enabled: false
maximum_allowed_collections_count: 10`)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)

		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Contains(t, logs.String(), `level=info msg="runtime overrides: config 'MaximumAllowedCollectionsCount' changed from '13' to '10'" action=runtime_overrides_changed field=MaximumAllowedCollectionsCount new_value=10 old_value=13`)
		assert.Contains(t, logs.String(), `level=info msg="runtime overrides: config 'AutoschemaEnabled' changed from 'true' to 'false'" action=runtime_overrides_changed field=AutoschemaEnabled new_value=false old_value=true`)
		logs.Reset()

		// remove configs (`maximum_allowed_collections_count`)
		buf = []byte(`autoschema_enabled: false`)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)

		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Contains(t, logs.String(), `level=info msg="runtime overrides: config 'MaximumAllowedCollectionsCount' changed from '10' to '7'" action=runtime_overrides_changed field=MaximumAllowedCollectionsCount new_value=7 old_value=10`)
	})

	t.Run("updating priorities", func(t *testing.T) {
		// invariants:
		// 1. If field doesn't exist, should return default value
		// 2. If field exist, but removed next time, should return default value not the old value.

		var (
			colCount                 runtime.DynamicValue[int]
			autoSchema               runtime.DynamicValue[bool]
			asyncRep                 runtime.DynamicValue[bool]
			readLogLevel             runtime.DynamicValue[string]
			writeLogLevel            runtime.DynamicValue[string]
			revectorizeCheckDisabled runtime.DynamicValue[bool]
		)

		reg := &WeaviateRuntimeConfig{
			MaximumAllowedCollectionsCount: &colCount,
			AutoschemaEnabled:              &autoSchema,
			AsyncReplicationDisabled:       &asyncRep,
			TenantActivityReadLogLevel:     &readLogLevel,
			TenantActivityWriteLogLevel:    &writeLogLevel,
			RevectorizeCheckDisabled:       &revectorizeCheckDisabled,
		}

		// parsed from yaml configs for example
		buf := []byte(`autoschema_enabled: true
maximum_allowed_collections_count: 13`)
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)

		// before update (zero values)
		assert.Equal(t, false, autoSchema.Get())
		assert.Equal(t, 0, colCount.Get())
		assert.Equal(t, false, asyncRep.Get()) // this field doesn't exist in original config file.

		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))

		// after update (reflect from parsed values)
		assert.Equal(t, true, autoSchema.Get())
		assert.Equal(t, 13, colCount.Get())
		assert.Equal(t, false, asyncRep.Get()) // this field doesn't exist in original config file, should return default value.

		// removing `maximum_allowed_collection_count` from config
		buf = []byte(`autoschema_enabled: false`)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)

		// before update. Should have old values
		assert.Equal(t, true, autoSchema.Get())
		assert.Equal(t, 13, colCount.Get())
		assert.Equal(t, false, asyncRep.Get()) // this field doesn't exist in original config file, should return default value.

		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))

		// after update.
		assert.Equal(t, false, autoSchema.Get())
		assert.Equal(t, 0, colCount.Get())     // this should still return `default` value. not old value
		assert.Equal(t, false, asyncRep.Get()) // this field doesn't exist in original config file, should return default value.
	})

	t.Run("updating raft_drain_sleep", func(t *testing.T) {
		var raftDrainSleep runtime.DynamicValue[time.Duration]

		reg := &WeaviateRuntimeConfig{
			RaftDrainSleep: &raftDrainSleep,
		}

		// initial default
		assert.Equal(t, 0*time.Second, raftDrainSleep.Get())

		// set to 5s
		buf := []byte(`raft_drain_sleep: 5s`)
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 5*time.Second, raftDrainSleep.Get())

		// update to 10s
		buf = []byte(`raft_drain_sleep: 10s`)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 10*time.Second, raftDrainSleep.Get())

		// remove -> back to default
		buf = []byte(``)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 0*time.Second, raftDrainSleep.Get())
	})

	t.Run("updating grpc_web_enabled (default true)", func(t *testing.T) {
		// registered default is true (grpc-web on by default); pin that the
		// snake_case key toggles it off and that removing the override restores
		// the default rather than sticking at false.
		reg := &WeaviateRuntimeConfig{
			GRPCWebEnabled: runtime.NewDynamicValue(true),
		}
		assert.Equal(t, true, reg.GRPCWebEnabled.Get())

		parsed, err := ParseRuntimeConfig([]byte(`grpc_web_enabled: false`))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, false, reg.GRPCWebEnabled.Get())

		parsed, err = ParseRuntimeConfig([]byte(``))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, true, reg.GRPCWebEnabled.Get())
	})

	t.Run("updating raft_timeouts_multiplier", func(t *testing.T) {
		var raftTimeoutsMultiplier runtime.DynamicValue[int]

		reg := &WeaviateRuntimeConfig{
			RaftTimoutsMultiplier: &raftTimeoutsMultiplier,
		}

		// initial default
		assert.Equal(t, 0, raftTimeoutsMultiplier.Get())

		// set to 2
		buf := []byte(`raft_timeouts_multiplier: 2`)
		parsed, err := ParseRuntimeConfig(buf)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 2, raftTimeoutsMultiplier.Get())

		// update to 3
		buf = []byte(`raft_timeouts_multiplier: 3`)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 3, raftTimeoutsMultiplier.Get())

		// remove -> back to default
		buf = []byte(``)
		parsed, err = ParseRuntimeConfig(buf)
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
		assert.Equal(t, 0, raftTimeoutsMultiplier.Get())
	})

	t.Run("updating objects ttl", func(t *testing.T) {
		deleteSchedule, _ := runtime.NewDynamicValueWithValidation("@every 1h", parser.ValidateGocronSchedule)
		batchSize, _ := runtime.NewDynamicValueWithValidation(DefaultObjectsTTLBatchSize, parser.ValidateIntGreaterThanEqual0)
		pauseEveryNoBatches, _ := runtime.NewDynamicValueWithValidation(DefaultObjectsTTLPauseEveryNoBatches, parser.ValidateIntGreaterThanEqual0)
		pauseDuration, _ := runtime.NewDynamicValueWithValidation(DefaultObjectsTTLPauseDuration, parser.ValidateDurationGreaterThanEqual0)
		concurrencyFactor, _ := runtime.NewDynamicValueWithValidation(DefaultObjectsTTLConcurrencyFactor, parser.ValidateFloatGreaterThan0)

		emptyBuf := []byte("")
		reg := &WeaviateRuntimeConfig{
			ObjectsTTLDeleteSchedule:      deleteSchedule,
			ObjectsTTLBatchSize:           batchSize,
			ObjectsTTLPauseEveryNoBatches: pauseEveryNoBatches,
			ObjectsTTLPauseDuration:       pauseDuration,
			ObjectsTTLConcurrencyFactor:   concurrencyFactor,
		}

		t.Run("delete schedule", func(t *testing.T) {
			buf := func(val string) []byte {
				return fmt.Appendf(nil, "objects_ttl_delete_schedule: %q", val)
			}

			// initial default
			assert.Equal(t, "@every 1h", deleteSchedule.Get())

			// set to 2h (without seconds)
			parsed, err := ParseRuntimeConfig(buf("0 */2 * * *"))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, "0 */2 * * *", deleteSchedule.Get())

			// try set invalid value
			parsed, err = ParseRuntimeConfig(buf("* * * *"))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, "0 */2 * * *", deleteSchedule.Get())

			// update to 3h (with seconds)
			parsed, err = ParseRuntimeConfig(buf("0 0 */3 * * *"))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, "0 0 */3 * * *", deleteSchedule.Get())

			// remove -> back to default
			parsed, err = ParseRuntimeConfig(emptyBuf)
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, "@every 1h", deleteSchedule.Get())
		})

		t.Run("batch size", func(t *testing.T) {
			buf := func(val int) []byte {
				return fmt.Appendf(nil, "objects_ttl_batch_size: %d", val)
			}

			// initial default
			assert.Equal(t, DefaultObjectsTTLBatchSize, batchSize.Get())

			// set to 20k
			parsed, err := ParseRuntimeConfig(buf(20_000))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 20_000, batchSize.Get())

			// try set invalid value
			parsed, err = ParseRuntimeConfig(buf(-10_000))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 20_000, batchSize.Get())

			// update to 30k
			parsed, err = ParseRuntimeConfig(buf(30_000))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 30_000, batchSize.Get())

			// remove -> back to default
			parsed, err = ParseRuntimeConfig(emptyBuf)
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, DefaultObjectsTTLBatchSize, batchSize.Get())
		})

		t.Run("pause every number batches", func(t *testing.T) {
			buf := func(val int) []byte {
				return fmt.Appendf(nil, "objects_ttl_pause_every_no_batches: %d", val)
			}

			// initial default
			assert.Equal(t, DefaultObjectsTTLPauseEveryNoBatches, pauseEveryNoBatches.Get())

			// set to 20
			parsed, err := ParseRuntimeConfig(buf(20))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 20, pauseEveryNoBatches.Get())

			// try set invalid value
			parsed, err = ParseRuntimeConfig(buf(-10))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 20, pauseEveryNoBatches.Get())

			// update to 30
			parsed, err = ParseRuntimeConfig(buf(30))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 30, pauseEveryNoBatches.Get())

			// remove -> back to default
			parsed, err = ParseRuntimeConfig(emptyBuf)
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, DefaultObjectsTTLPauseEveryNoBatches, pauseEveryNoBatches.Get())
		})

		t.Run("pause duration", func(t *testing.T) {
			buf := func(val string) []byte {
				return fmt.Appendf(nil, "objects_ttl_pause_duration: %s", val)
			}

			// initial default
			assert.Equal(t, DefaultObjectsTTLPauseDuration, pauseDuration.Get())

			// set to 2 mins
			parsed, err := ParseRuntimeConfig(buf("2m"))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 2*time.Minute, pauseDuration.Get())

			// try set invalid value
			parsed, err = ParseRuntimeConfig(buf("-1h"))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 2*time.Minute, pauseDuration.Get())

			// update to 3 hours
			parsed, err = ParseRuntimeConfig(buf("3h"))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 3*time.Hour, pauseDuration.Get())

			// remove -> back to default
			parsed, err = ParseRuntimeConfig(emptyBuf)
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, DefaultObjectsTTLPauseDuration, pauseDuration.Get())
		})

		t.Run("concurrency factor", func(t *testing.T) {
			buf := func(val float64) []byte {
				return fmt.Appendf(nil, "objects_ttl_concurrency_factor: %f", val)
			}

			// initial default
			assert.Equal(t, float64(DefaultObjectsTTLConcurrencyFactor), concurrencyFactor.Get())

			// set to 2
			parsed, err := ParseRuntimeConfig(buf(2))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 2., concurrencyFactor.Get())

			// try set invalid value
			parsed, err = ParseRuntimeConfig(buf(-1))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 2., concurrencyFactor.Get())

			// update to 3
			parsed, err = ParseRuntimeConfig(buf(3))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, 3., concurrencyFactor.Get())

			// remove -> back to default
			parsed, err = ParseRuntimeConfig(emptyBuf)
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, reg, parsed, nil, nil))
			assert.Equal(t, float64(DefaultObjectsTTLConcurrencyFactor), concurrencyFactor.Get())
		})
	})

	t.Run("a refused value logs why in the message an operator reads", func(t *testing.T) {
		refusingLog, hook := test.NewNullLogger()
		interval, err := runtime.NewDynamicValueWithValidation(time.Minute,
			func(d time.Duration) error {
				if d < time.Second {
					return fmt.Errorf("interval %s is below the one second floor", d)
				}
				return nil
			})
		require.NoError(t, err)
		// A second field the same push accepts, so the refusal is one record of
		// two rather than the whole batch.
		var autoSchema runtime.DynamicValue[bool]
		reg := &WeaviateRuntimeConfig{
			NamespaceCleanupInterval: interval,
			AutoschemaEnabled:        &autoSchema,
		}

		parsed, err := ParseRuntimeConfig([]byte("namespace_cleanup_interval: 500ms\nautoschema_enabled: true"))
		require.NoError(t, err)

		require.NoError(t, UpdateRuntimeConfig(refusingLog, reg, parsed, nil, nil))

		atLevel := func(level logrus.Level) []*logrus.Entry {
			var got []*logrus.Entry
			for _, entry := range hook.AllEntries() {
				if entry.Level == level {
					got = append(got, entry)
				}
			}
			return got
		}

		refused := atLevel(logrus.ErrorLevel)
		require.Len(t, refused, 1, "only the refused field logs an error")
		assert.Contains(t, refused[0].Message, "interval 500ms is below the one second floor",
			"the reason a push was refused belongs in the message, not beside it")
		assert.NotContains(t, refused[0].Data, logrus.ErrorKey)
		assert.Equal(t, time.Minute, interval.Get(), "a refused field keeps its previous value")
		assert.Len(t, atLevel(logrus.InfoLevel), 1,
			"the accepted field still reports its change")
		assert.True(t, autoSchema.Get(), "one refused field must not hold back the rest of the push")
	})

	t.Run("ByteSize values are set and reset", func(t *testing.T) {
		type sizes struct {
			Size *runtime.DynamicValue[runtime.ByteSize] `yaml:"size"`
		}
		source := sizes{Size: runtime.NewDynamicValue(runtime.ByteSize(1 << 30))}

		calls := 0
		hooks := map[string]func() error{
			"Size": func() error { calls++; return nil },
		}

		steps := []struct {
			name      string
			yaml      string
			wantSize  runtime.ByteSize
			wantCalls int
		}{
			{"set", "size: 10GiB", 10 << 30, 1},
			{"unchanged", "size: 10GiB", 10 << 30, 1},
			{"key removed", "", 1 << 30, 2},
		}
		for _, step := range steps {
			var parsed sizes
			require.NoError(t, yaml.Unmarshal([]byte(step.yaml), &parsed), step.name)
			updateRuntimeConfig(log, reflect.ValueOf(source), reflect.ValueOf(parsed), nil, hooks)
			assert.Equal(t, step.wantSize, source.Size.Get(), step.name)
			assert.Equal(t, step.wantCalls, calls, step.name)
		}
	})
}

// TestExportDefaultPathRuntimeOverride verifies that runtime config overrides
// correctly update Export.DefaultPath.
func TestExportDefaultPathRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	tests := []struct {
		name          string
		initialPath   string // startup value for source.ExportDefaultPath
		runtimeConfig string // YAML applied via UpdateRuntimeConfig
		expectedPath  string
	}{
		{
			name:          "override from empty to non-empty path",
			initialPath:   "",
			runtimeConfig: `export_default_path: "from/runtime"`,
			expectedPath:  "from/runtime",
		},
		{
			name:          "override switching non-empty path to another non-empty path",
			initialPath:   "initial/path",
			runtimeConfig: `export_default_path: "new/path"`,
			expectedPath:  "new/path",
		},
		{
			name:          "override from non-empty to empty string",
			initialPath:   "initial/path",
			runtimeConfig: `export_default_path: ""`,
			expectedPath:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defaultPath := runtime.NewDynamicValue(tt.initialPath)
			source := &WeaviateRuntimeConfig{
				ExportDefaultPath: defaultPath,
			}

			parsed, err := ParseRuntimeConfig([]byte(tt.runtimeConfig))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))

			assert.Equal(t, tt.expectedPath, defaultPath.Get())
		})
	}
}

// TestUpdateRuntimeConfig_DefaultVectorIndex mirrors
// TestEnvironmentDefaultVectorIndex but exercises the runtime YAML override
// path. The validator attached at construction time must apply the same
// allow-list at SetValue time — accepted values replace the prior one,
// rejected values (including the "none" sentinel reserved for dropped
// indexes) leave it in place. UpdateRuntimeConfig logs SetValue errors
// rather than surfacing them, so the only observable signal is the
// post-update Get() value.
func TestUpdateRuntimeConfig_DefaultVectorIndex(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	const initial = "hnsw"
	tests := []struct {
		name        string
		value       string // YAML scalar; "" means the field is omitted entirely
		expected    string // Get() after UpdateRuntimeConfig
		expectedErr string // substring of the direct SetValue error; "" means no error expected
	}{
		{"not set keeps initial", "", initial, ""},
		{"hnsw", "hnsw", "hnsw", ""},
		{"flat", "flat", "flat", ""},
		{"dynamic", "dynamic", "dynamic", ""},
		{"hfresh", "hfresh", "hfresh", ""},
		{"invalid value rejected", "invalid", initial, `invalid DEFAULT_VECTOR_INDEX "invalid"`},
		{"none sentinel rejected", "none", initial, `invalid DEFAULT_VECTOR_INDEX "none"`},
		{"noop sentinel rejected", "noop", initial, `invalid DEFAULT_VECTOR_INDEX "noop"`},
		// Strict validator: runtime YAML must already be lowercase + trimmed.
		// SetValue stores verbatim and downstream parsers compare case-
		// sensitively, so mixed case is rejected rather than silently stored.
		{"uppercase HNSW rejected", "HNSW", initial, `invalid DEFAULT_VECTOR_INDEX "HNSW"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Mirror FromEnv: validator attached at construction time so
			// runtime YAML overrides go through the same gate as env vars.
			defaultVectorIndexWithValidation, err := runtime.NewDynamicValueWithValidation(
				initial, NewDefaultVectorIndexValidator())
			require.NoError(t, err)

			// Direct SetValue: explicit assertion on the validator error
			// (UpdateRuntimeConfig swallows SetValue errors into a log line,
			// so a direct call is the only way to observe the error itself).
			if tt.value != "" {
				err := defaultVectorIndexWithValidation.SetValue(tt.value)
				if tt.expectedErr != "" {
					require.Error(t, err, "validator must reject %q", tt.value)
					assert.Contains(t, err.Error(), tt.expectedErr)
				} else {
					require.NoError(t, err)
				}
			}

			source := &WeaviateRuntimeConfig{
				DefaultVectorIndexType: defaultVectorIndexWithValidation,
			}
			yaml := ""
			if tt.value != "" {
				yaml = "default_vector_index: " + tt.value
			}
			parsed, err := ParseRuntimeConfig([]byte(yaml))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))

			assert.Equal(t, tt.expected, source.DefaultVectorIndexType.Get())
		})
	}
}

// helpers
// assertConfigKey asserts if the `yaml` key is standard `lower_snake_case` (e.g: not `UPPER_CASE`)
func assertConfigKey(t *testing.T, key string) {
	t.Helper()

	re := regexp.MustCompile(`^[a-z0-9]+(_[a-z0-9]+)*$`)
	if !re.MatchString(key) {
		t.Fatalf("given key %v is not lower snake case. The json/yaml tag for runtime config should be all lower snake case (e.g my_key, not MY_KEY)", key)
	}
}

func TestReplicaMovementCleanupRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	t.Run("keys round-trip through parse and update, then revert on removal", func(t *testing.T) {
		source := &WeaviateRuntimeConfig{
			ReplicaMovementEnabled:                 runtime.NewDynamicValue(false),
			ReplicaRebalanceEnabled:                runtime.NewDynamicValue(false),
			ReplicaMovementCleanupEnabled:          runtime.NewDynamicValue(false),
			ReplicaMovementCleanupMaxAge:           runtime.NewDynamicValue(168 * time.Hour),
			ReplicaMovementCleanupInterval:         runtime.NewDynamicValue(time.Hour),
			ReplicaMovementCleanupIncludeCancelled: runtime.NewDynamicValue(false),
		}

		parsed, err := ParseRuntimeConfig([]byte(`replica_movement_enabled: true
replica_rebalance_enabled: true
replica_movement_cleanup_enabled: true
replica_movement_cleanup_max_age: 24h
replica_movement_cleanup_interval: 5m
replica_movement_cleanup_include_cancelled: true
`))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, true, source.ReplicaMovementEnabled.Get())
		assert.Equal(t, true, source.ReplicaRebalanceEnabled.Get())
		assert.Equal(t, true, source.ReplicaMovementCleanupEnabled.Get())
		assert.Equal(t, 24*time.Hour, source.ReplicaMovementCleanupMaxAge.Get())
		assert.Equal(t, 5*time.Minute, source.ReplicaMovementCleanupInterval.Get())
		assert.Equal(t, true, source.ReplicaMovementCleanupIncludeCancelled.Get())

		parsed, err = ParseRuntimeConfig([]byte(""))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
		assert.Equal(t, false, source.ReplicaMovementEnabled.Get())
		assert.Equal(t, false, source.ReplicaRebalanceEnabled.Get())
		assert.Equal(t, false, source.ReplicaMovementCleanupEnabled.Get(), "the emergency brake must revert to the env default")
		assert.Equal(t, 168*time.Hour, source.ReplicaMovementCleanupMaxAge.Get())
		assert.Equal(t, time.Hour, source.ReplicaMovementCleanupInterval.Get())
		assert.Equal(t, false, source.ReplicaMovementCleanupIncludeCancelled.Get())
	})
}

// A missing registration line leaves a nil *DynamicValue whose Get() returns the
// zero value, so the runtime override would be accepted and ignored with every
// other test still green.
func TestBuildRegisteredRuntimeConfig(t *testing.T) {
	cfg := &Config{}
	cfg.Replication.ReplicaMovementEnabled = runtime.NewDynamicValue(true)
	cfg.Replication.ReplicaRebalanceEnabled = runtime.NewDynamicValue(true)
	cfg.Replication.ReplicaMovementCleanupEnabled = runtime.NewDynamicValue(true)
	cfg.Replication.ReplicaMovementCleanupMaxAge = runtime.NewDynamicValue(time.Hour)
	cfg.Replication.ReplicaMovementCleanupInterval = runtime.NewDynamicValue(time.Minute)
	cfg.Replication.ReplicaMovementCleanupIncludeCancelled = runtime.NewDynamicValue(true)
	cfg.Namespaces.SuspendReconcileInterval = runtime.NewDynamicValue(time.Minute)
	cfg.Cluster.AuthConfig.BasicAuth.SendOnly = runtime.NewDynamicValue(true)
	cfg.Raft.AuthEnforce = runtime.NewDynamicValue(true)

	registered := BuildRegisteredRuntimeConfig(cfg)

	require.Same(t, cfg.Replication.ReplicaMovementEnabled, registered.ReplicaMovementEnabled)
	require.Same(t, cfg.Replication.ReplicaRebalanceEnabled, registered.ReplicaRebalanceEnabled)
	require.Same(t, cfg.Replication.ReplicaMovementCleanupEnabled, registered.ReplicaMovementCleanupEnabled)
	require.Same(t, cfg.Replication.ReplicaMovementCleanupMaxAge, registered.ReplicaMovementCleanupMaxAge)
	require.Same(t, cfg.Replication.ReplicaMovementCleanupInterval, registered.ReplicaMovementCleanupInterval)
	require.Same(t, cfg.Replication.ReplicaMovementCleanupIncludeCancelled, registered.ReplicaMovementCleanupIncludeCancelled)
	require.Same(t, cfg.Namespaces.SuspendReconcileInterval, registered.SuspendReconcileInterval)
	require.Same(t, cfg.Cluster.AuthConfig.BasicAuth.SendOnly, registered.ClusterBasicAuthSendOnly)
	require.Same(t, cfg.Raft.AuthEnforce, registered.RaftAuthEnforce)
}

func TestBackupDedupeConvergenceTimeoutRuntimeOverride(t *testing.T) {
	t.Run("yaml key is parsed", func(t *testing.T) {
		cfg, err := ParseRuntimeConfig([]byte(`backup_dedupe_convergence_timeout: 40s`))
		require.NoError(t, err)
		assert.Equal(t, 40*time.Second, cfg.BackupDedupeConvergenceTimeout.Get())
	})

	t.Run("override applies to the env-registered value and rejects out-of-range", func(t *testing.T) {
		t.Setenv("BACKUP_DEDUPE_CONVERGENCE_TIMEOUT", "20s")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		require.Equal(t, 20*time.Second, conf.Backup.DedupeConvergenceTimeout.Get())

		registered := &WeaviateRuntimeConfig{}
		parsed, err := ParseRuntimeConfig([]byte(`backup_dedupe_convergence_timeout: 40s`))
		require.NoError(t, err)
		registered.BackupDedupeConvergenceTimeout = conf.Backup.DedupeConvergenceTimeout
		require.NoError(t, UpdateRuntimeConfig(logrus.New(), registered, parsed, nil, nil))
		assert.Equal(t, 40*time.Second, conf.Backup.DedupeConvergenceTimeout.Get())

		require.Error(t, conf.Backup.DedupeConvergenceTimeout.SetValue(0))
		require.Error(t, conf.Backup.DedupeConvergenceTimeout.SetValue(601*time.Second))
		assert.Equal(t, 40*time.Second, conf.Backup.DedupeConvergenceTimeout.Get())

		conf.Backup.DedupeConvergenceTimeout.Reset()
		assert.Equal(t, 20*time.Second, conf.Backup.DedupeConvergenceTimeout.Get())
	})
}

func TestBackupDedupeEnabledRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	tests := []struct {
		name     string
		env      string
		override string
		expected bool
	}{
		{name: "override turns an off env on", env: "false", override: "backup_dedupe_enabled: true", expected: true},
		{name: "override turns an on env off", env: "true", override: "backup_dedupe_enabled: false", expected: false},
		{name: "absent key keeps an on env", env: "true", override: "autoschema_enabled: true", expected: true},
		{name: "absent key keeps an off env", env: "false", override: "autoschema_enabled: true", expected: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BACKUP_DEDUPE_ENABLED", tc.env)
			conf := Config{}
			require.NoError(t, FromEnv(&conf))

			registered := BuildRegisteredRuntimeConfig(&conf)
			require.Same(t, conf.Backup.DedupeEnabled, registered.BackupDedupeEnabled)

			parsed, err := ParseRuntimeConfig([]byte(tc.override))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, registered, parsed, nil, nil))
			assert.Equal(t, tc.expected, conf.Backup.DedupeEnabled.Get())
		})
	}

	t.Run("removing the key falls back to the env value", func(t *testing.T) {
		t.Setenv("BACKUP_DEDUPE_ENABLED", "false")
		conf := Config{}
		require.NoError(t, FromEnv(&conf))
		registered := BuildRegisteredRuntimeConfig(&conf)

		on, err := ParseRuntimeConfig([]byte("backup_dedupe_enabled: true"))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, registered, on, nil, nil))
		require.True(t, conf.Backup.DedupeEnabled.Get())

		without, err := ParseRuntimeConfig([]byte("autoschema_enabled: true"))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, registered, without, nil, nil))
		assert.False(t, conf.Backup.DedupeEnabled.Get())
	})
}

func TestAsyncReplicationInMaintenanceEnabledRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	tests := []struct {
		name       string
		envDefault bool
		yamls      []string
		want       []bool
	}{
		{
			name:       "set on over default off, then cleared",
			envDefault: false,
			yamls:      []string{"async_replication_in_maintenance_enabled: true\n", ""},
			want:       []bool{true, false},
		},
		{
			name:       "set off over default on, then cleared",
			envDefault: true,
			yamls:      []string{"async_replication_in_maintenance_enabled: false\n", ""},
			want:       []bool{false, true},
		},
		{
			name:       "toggled on, off, on",
			envDefault: false,
			yamls: []string{
				"async_replication_in_maintenance_enabled: true\n",
				"async_replication_in_maintenance_enabled: false\n",
				"async_replication_in_maintenance_enabled: true\n",
			},
			want: []bool{true, false, true},
		},
		{
			name:       "unrelated key leaves default",
			envDefault: false,
			yamls:      []string{"async_replication_disabled: true\n"},
			want:       []bool{false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := &WeaviateRuntimeConfig{
				AsyncReplicationInMaintenanceEnabled: runtime.NewDynamicValue(tt.envDefault),
				AsyncReplicationDisabled:             runtime.NewDynamicValue(false),
			}
			for i, y := range tt.yamls {
				parsed, err := ParseRuntimeConfig([]byte(y))
				require.NoError(t, err)
				require.NoError(t, UpdateRuntimeConfig(log, source, parsed, nil, nil))
				assert.Equal(t, tt.want[i], source.AsyncReplicationInMaintenanceEnabled.Get(), "step %d", i)
			}
		})
	}
}

func TestBuildRegisteredRuntimeConfig_RegistersAsyncReplicationInMaintenanceEnabled(t *testing.T) {
	cfg := &Config{}
	cfg.Replication.AsyncReplicationInMaintenanceEnabled = runtime.NewDynamicValue(false)

	registered := BuildRegisteredRuntimeConfig(cfg)

	require.Same(t, cfg.Replication.AsyncReplicationInMaintenanceEnabled, registered.AsyncReplicationInMaintenanceEnabled)
}

func TestClusterBasicAuthSendOnlyRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	cfg := &Config{}
	cfg.Cluster.AuthConfig.BasicAuth = cluster.BasicAuth{
		Username: "user",
		Password: "pass",
		SendOnly: runtime.NewDynamicValue(false),
	}
	registered := BuildRegisteredRuntimeConfig(cfg)
	basicAuth := cfg.Cluster.AuthConfig.BasicAuth

	steps := []struct {
		yaml       string
		wantVerify bool
	}{
		{yaml: "cluster_basic_auth_send_only: true\n", wantVerify: false},
		{yaml: "cluster_basic_auth_send_only: false\n", wantVerify: true},
		{yaml: "cluster_basic_auth_send_only: true\n", wantVerify: false},
		{yaml: "", wantVerify: true}, // an absent key resets to the default
	}
	for i, step := range steps {
		parsed, err := ParseRuntimeConfig([]byte(step.yaml))
		require.NoError(t, err)
		require.NoError(t, UpdateRuntimeConfig(log, registered, parsed, nil, nil))
		assert.Equal(t, step.wantVerify, basicAuth.VerifyEnabled(), "step %d", i)
	}
}

func TestRaftAuthEnforceRuntimeOverride(t *testing.T) {
	log := logrus.New()
	log.SetOutput(io.Discard)

	// newSetting parses the raft auth environment with both variables unset.
	// It returns the resulting setting and the registered config that holds it.
	newSetting := func(t *testing.T) (*runtime.DynamicValue[bool], *WeaviateRuntimeConfig) {
		t.Setenv("RAFT_AUTH_SECRET", "")
		t.Setenv("RAFT_AUTH_ENFORCE", "")
		cfg := &Config{}
		require.NoError(t, parseRaftAuthConfig(&cfg.Raft))
		return cfg.Raft.AuthEnforce, BuildRegisteredRuntimeConfig(cfg)
	}

	t.Run("a file that sets the key makes the setting true as soon as NewConfigManager returns", func(t *testing.T) {
		setting, registered := newSetting(t)
		path := filepath.Join(t.TempDir(), "overrides.yaml")
		require.NoError(t, os.WriteFile(path, []byte("raft_auth_enforce: true\n"), 0o600))

		_, err := runtime.NewConfigManager(path, NewRuntimeConfigParser(log), UpdateRuntimeConfig, registered, time.Hour, log, prometheus.NewPedanticRegistry())
		require.NoError(t, err)
		assert.True(t, setting.Get())
	})

	t.Run("the file sets and clears the setting, and an absent key restores the default", func(t *testing.T) {
		setting, registered := newSetting(t)
		for i, step := range []struct {
			yaml string
			want bool
		}{
			{yaml: "", want: false}, // the environment default
			{yaml: "raft_auth_enforce: true\n", want: true},
			{yaml: "raft_auth_enforce: false\n", want: false},
			{yaml: "raft_auth_enforce: true\n", want: true},
			{yaml: "", want: false}, // an absent key restores the default
		} {
			parsed, err := ParseRuntimeConfig([]byte(step.yaml))
			require.NoError(t, err)
			require.NoError(t, UpdateRuntimeConfig(log, registered, parsed, nil, nil))
			assert.Equal(t, step.want, setting.Get(), "step %d", i)
		}
	})
}
