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

package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func marshalState(t *testing.T, shardReplicas map[string][]string) []byte {
	t.Helper()
	state := sharding.State{Physical: map[string]sharding.Physical{}}
	for shard, nodes := range shardReplicas {
		state.Physical[shard] = sharding.Physical{Name: shard, BelongsToNodes: nodes}
	}
	raw, err := json.Marshal(state)
	require.NoError(t, err)
	return raw
}

type strictResolver struct{ *fakeNodeResolver }

func (r *strictResolver) NodeHostname(name string) (string, bool) {
	host, ok := r.hosts[name]
	return host, ok
}

func TestExpandParticipantsForDedupe(t *testing.T) {
	const class = "ClassA"

	newCoord := func(resolved ...string) (*coordinator, *Request, []backup.ClassDescriptor) {
		fc := newFakeCoordinator(&strictResolver{newFakeNodeResolver(resolved)})
		c := fc.coordinator()
		c.descriptor = &backup.DistributedBackupDescriptor{
			ID:             "1",
			DedupeReplicas: true,
			Nodes:          map[string]*backup.NodeDescriptor{"N1": {Classes: []string{class}}},
		}
		schema := []backup.ClassDescriptor{{
			Name:          class,
			ShardingState: marshalState(t, map[string][]string{"s1": {"N1", "N2", "N3"}}),
		}}
		return c, &Request{Method: OpRestore, ID: "1", Classes: []string{class}}, schema
	}

	t.Run("adds every replica as participant", func(t *testing.T) {
		c, req, schema := newCoord("N1", "N2", "N3")
		require.NoError(t, c.expandParticipantsForDedupe(req, schema))
		assert.Equal(t, []string{"N1"}, req.SourceNodes)
		assert.True(t, req.DedupeReplicas)
		require.Len(t, c.descriptor.Nodes, 3)
		for _, node := range []string{"N1", "N2", "N3"} {
			require.Contains(t, c.descriptor.Nodes, node)
			assert.Equal(t, []string{class}, c.descriptor.Nodes[node].Classes)
		}
	})

	t.Run("classes excluded from the restore are ignored", func(t *testing.T) {
		c, req, schema := newCoord("N1", "N2", "N3")
		schema = append(schema, backup.ClassDescriptor{
			Name:          "Class-B",
			ShardingState: marshalState(t, map[string][]string{"t1": {"N1", "NX"}}),
		})
		require.NoError(t, c.expandParticipantsForDedupe(req, schema))
		require.Len(t, c.descriptor.Nodes, 3)
		assert.NotContains(t, c.descriptor.Nodes, "NX")
		for _, nd := range c.descriptor.Nodes {
			assert.NotContains(t, nd.Classes, "Class-B")
		}
	})

	t.Run("non-injective node mapping refused", func(t *testing.T) {
		c, req, schema := newCoord("N1", "N2", "N3")
		c.descriptor.NodeMapping = map[string]string{"N2": "N1", "N3": "N1"}
		err := c.expandParticipantsForDedupe(req, schema)
		require.ErrorContains(t, err, "injective node_mapping")
	})

	t.Run("mapping onto an unmapped participant refused", func(t *testing.T) {
		c, req, schema := newCoord("N1", "N2", "N3")
		c.descriptor.NodeMapping = map[string]string{"N1": "N2"}
		err := c.expandParticipantsForDedupe(req, schema)
		require.ErrorContains(t, err, "itself an unmapped participant")
	})

	t.Run("unresolvable replica named with hint", func(t *testing.T) {
		c, req, schema := newCoord("N1", "N2")
		err := c.expandParticipantsForDedupe(req, schema)
		require.ErrorContains(t, err, "N3")
		require.ErrorContains(t, err, "node_mapping")
	})

	t.Run("corrupt sharding state refused", func(t *testing.T) {
		c, req, _ := newCoord("N1")
		err := c.expandParticipantsForDedupe(req, []backup.ClassDescriptor{{Name: class, ShardingState: []byte("{")}})
		require.ErrorContains(t, err, "sharding state")
	})

	t.Run("empty node descriptors are neither sources nor gated nor contacted", func(t *testing.T) {
		c, req, schema := newCoord("N1", "N2", "N3")
		c.descriptor.Nodes["NX"] = &backup.NodeDescriptor{}
		require.NoError(t, c.expandParticipantsForDedupe(req, schema))
		assert.Equal(t, []string{"N1"}, req.SourceNodes)
		assert.NotContains(t, c.descriptor.Nodes, "NX", "canCommit iterates descriptor nodes, so a kept empty node would still book a slot")
	})

	t.Run("selected class missing from schema source refused", func(t *testing.T) {
		c, req, _ := newCoord("N1", "N2", "N3")
		err := c.expandParticipantsForDedupe(req, []backup.ClassDescriptor{})
		require.ErrorContains(t, err, class)
		require.ErrorContains(t, err, "missing from the schema source")
	})
}

func TestValidateNodeMetaDedupeConsistency(t *testing.T) {
	newMeta := func(version string, dedupe bool) *backup.BackupDescriptor {
		return &backup.BackupDescriptor{
			StartedAt:      time.Now().UTC(),
			ID:             "1",
			Status:         backup.Success,
			Version:        version,
			ServerVersion:  "1.40.0",
			DedupeReplicas: dedupe,
		}
	}

	tests := []struct {
		name    string
		version string
		dedupe  bool
		wantErr string
	}{
		{name: "legacy flag off", version: "2.1", dedupe: false},
		{name: "compression-era flag off", version: "2.0", dedupe: false},
		{name: "deduped flag on", version: "3.0", dedupe: true},
		{name: "deduped version without flag", version: "3.0", dedupe: false, wantErr: "inconsistent with dedupeReplicas"},
		{name: "legacy version with flag", version: "2.1", dedupe: true, wantErr: "inconsistent with dedupeReplicas"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateNodeMeta(newMeta(tc.version, tc.dedupe), "dst", "1")
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestOriginalNodeName(t *testing.T) {
	mapping := map[string]string{"N1": "new-N1", "N2": "new-N2"}
	assert.Equal(t, "N1", originalNodeName("new-N1", mapping))
	assert.Equal(t, "N2", originalNodeName("new-N2", mapping))
	assert.Equal(t, "N3", originalNodeName("N3", mapping))
	assert.Equal(t, "N9", originalNodeName("N9", nil))
	assert.Equal(t, "A1", originalNodeName("shared", map[string]string{"B2": "shared", "A1": "shared"}),
		"non-injective legacy mapping must resolve deterministically")
}

func TestResolveShardSource(t *testing.T) {
	const class = "C"
	meta := func(node string, shards ...string) sourceMeta {
		cd := backup.ClassDescriptor{Name: class}
		for _, s := range shards {
			cd.Shards = append(cd.Shards, &backup.ShardDescriptor{Name: s, Node: node})
		}
		desc := &backup.BackupDescriptor{Classes: []backup.ClassDescriptor{cd}}
		return sourceMeta{node: node, meta: desc, shards: indexShardDescriptors(desc)}
	}

	n1, n2, n3 := meta("N1", "s1", "s2"), meta("N2", "s2"), meta("N3", "s2", "s3")
	metas := []sourceMeta{n1, n2, n3}

	t.Run("own copy preferred", func(t *testing.T) {
		src, ambiguous, err := resolveShardSource(metas, &n1, class, "s2")
		require.NoError(t, err)
		assert.Equal(t, "N1", src)
		assert.False(t, ambiguous)
	})

	t.Run("single foreign holder of a deduped shard", func(t *testing.T) {
		src, ambiguous, err := resolveShardSource(metas, &n2, class, "s1")
		require.NoError(t, err)
		assert.Equal(t, "N1", src)
		assert.False(t, ambiguous)
	})

	t.Run("no holder means nothing to restore", func(t *testing.T) {
		src, ambiguous, err := resolveShardSource(metas, &n1, class, "s9")
		require.NoError(t, err)
		assert.Empty(t, src)
		assert.False(t, ambiguous)
	})

	t.Run("multiple foreign holders pick the smallest deterministically", func(t *testing.T) {
		empty := meta("N4")
		src, ambiguous, err := resolveShardSource([]sourceMeta{n3, n1, empty}, &empty, class, "s2")
		require.NoError(t, err)
		assert.Equal(t, "N1", src)
		assert.True(t, ambiguous)
	})

	t.Run("shard claiming another node is inconsistent", func(t *testing.T) {
		bad := meta("N9", "s1")
		bad.node = "N1"
		_, _, err := resolveShardSource([]sourceMeta{bad}, nil, class, "s1")
		require.ErrorContains(t, err, "inconsistent backup")
	})
}

func TestFilterClassDescriptor(t *testing.T) {
	desc := &backup.ClassDescriptor{
		Name: "C",
		Shards: []*backup.ShardDescriptor{
			{Name: "s1", Node: "N1"},
			{Name: "s2", Node: "N1"},
		},
		Chunks: map[int32][]string{
			1: {"s1"},
			2: {"s2"},
			3: {"s1"},
		},
		Schema:        []byte("schema"),
		ShardingState: []byte("state"),
	}

	got := filterClassDescriptor(desc, []string{"s1"})
	require.Len(t, got.Shards, 1)
	assert.Equal(t, "s1", got.Shards[0].Name)
	assert.Equal(t, map[int32][]string{1: {"s1"}, 3: {"s1"}}, got.Chunks)
	assert.Equal(t, desc.Schema, got.Schema)
	require.Len(t, desc.Shards, 2)
	require.Len(t, desc.Chunks, 3)
}

func TestBuildFanoutPlan(t *testing.T) {
	const (
		backupID = "fanout-plan"
		class    = "ClassA"
	)
	ctx := context.Background()
	logger, _ := test.NewNullLogger()

	nodeMeta := func(node string, dedupe bool, shards ...string) []byte {
		cd := backup.ClassDescriptor{
			Name:          class,
			ShardingState: marshalState(t, map[string][]string{"s1": {"N1", "N2"}, "s2": {"N1", "N2"}}),
			Schema:        []byte("schema"),
		}
		for i, s := range shards {
			cd.Shards = append(cd.Shards, &backup.ShardDescriptor{Name: s, Node: node})
			cd.Chunks = map[int32][]string{int32(i + 1): {s}}
		}
		meta := backup.BackupDescriptor{
			ID:             backupID,
			StartedAt:      time.Now().UTC(),
			Status:         backup.Success,
			Version:        VersionDedupeReplicas,
			ServerVersion:  "1.35",
			DedupeReplicas: dedupe,
			Classes:        []backup.ClassDescriptor{cd},
		}
		if !dedupe {
			meta.Version = Version
		}
		raw, err := json.Marshal(meta)
		require.NoError(t, err)
		return raw
	}

	newRestorer := func(backend *fakeBackend) *restorer {
		provider := NewMockBackupBackendProvider(t)
		provider.EXPECT().BackupBackend("s3", mock.Anything).Return(backend, nil)
		return &restorer{node: "N2", logger: logger, backends: provider}
	}

	buildPlan := func(backend *fakeBackend, participant, schemaSource string) (*restorePlan, error) {
		return newRestorer(backend).buildFanoutPlan(ctx, participant, &Request{
			Method: OpRestore, ID: backupID, Backend: "s3", Classes: []string{class},
			DedupeReplicas: true, SourceNodes: []string{"N1", "N2"}, SchemaSourceNode: schemaSource,
		})
	}

	requireSingleSource := func(t *testing.T, plan *restorePlan, node string, shards int) {
		t.Helper()
		require.Len(t, plan.classes, 1)
		require.Len(t, plan.classes[0].sources, 1)
		assert.Equal(t, node, plan.classes[0].sources[0].node)
		assert.Len(t, plan.classes[0].sources[0].desc.Shards, shards)
	}

	t.Run("fan-out target restores deduped shards from the archiving node", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(nodeMeta("N1", true, "s1", "s2"), nil)

		r := newRestorer(backend)
		req := &Request{
			Method: OpRestore, ID: backupID, Backend: "s3", Classes: []string{class},
			DedupeReplicas: true, SourceNodes: []string{"N1"},
		}

		plan, err := r.buildFanoutPlan(ctx, "N2", req)
		require.NoError(t, err)
		requireSingleSource(t, plan, "N1", 2)
	})

	t.Run("node-mapped participant restores under its backup-time name", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(nodeMeta("N1", true, "s1", "s2"), nil)

		r := newRestorer(backend)
		req := &Request{
			Method: OpRestore, ID: backupID, Backend: "s3", Classes: []string{class},
			DedupeReplicas: true, SourceNodes: []string{"N1"},
			NodeMapping: map[string]string{"N1": "new-N1", "N2": "new-N2"},
		}

		plan, err := r.buildFanoutPlan(ctx, originalNodeName("new-N2", req.NodeMapping), req)
		require.NoError(t, err)
		requireSingleSource(t, plan, "N1", 2)
	})

	t.Run("not-deduped source descriptor refused", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(nodeMeta("N1", false, "s1"), nil)

		r := newRestorer(backend)
		req := &Request{
			Method: OpRestore, ID: backupID, Backend: "s3", Classes: []string{class},
			DedupeReplicas: true, SourceNodes: []string{"N1"},
		}

		_, err := r.buildFanoutPlan(ctx, "N2", req)
		require.ErrorContains(t, err, "not marked replica-deduped")
	})

	t.Run("missing source nodes refused", func(t *testing.T) {
		r := &restorer{node: "N2", logger: logger}
		_, err := r.buildFanoutPlan(ctx, "N2", &Request{DedupeReplicas: true})
		require.ErrorContains(t, err, "without source nodes")
	})

	nodeMetaWithState := func(node string, state map[string][]string, shards ...string) []byte {
		cd := backup.ClassDescriptor{
			Name:          class,
			ShardingState: marshalState(t, state),
			Schema:        []byte("schema"),
		}
		for i, s := range shards {
			cd.Shards = append(cd.Shards, &backup.ShardDescriptor{Name: s, Node: node})
			cd.Chunks = map[int32][]string{int32(i + 1): {s}}
		}
		meta := backup.BackupDescriptor{
			ID: backupID, StartedAt: time.Now().UTC(), Status: backup.Success,
			Version: VersionDedupeReplicas, ServerVersion: "1.35", DedupeReplicas: true,
			Classes: []backup.ClassDescriptor{cd},
		}
		raw, err := json.Marshal(meta)
		require.NoError(t, err)
		return raw
	}

	t.Run("stale own snapshot yields to the schema source", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).
			Return(nodeMetaWithState("N1", map[string][]string{"s1": {"N1", "N2"}, "s2": {"N1", "N2"}}, "s1", "s2"), nil)
		backend.On("GetObject", mock.Anything, backupID+"/N2", BackupFile).
			Return(nodeMetaWithState("N2", map[string][]string{"s1": {"N1"}, "s2": {"N1"}}), nil)

		plan, err := buildPlan(backend, "N2", "N1")
		require.NoError(t, err)
		requireSingleSource(t, plan, "N1", 2)
	})

	t.Run("expansion-enrolled participant follows the schema source, not the first prefix", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).
			Return(nodeMetaWithState("N1", map[string][]string{"s1": {"N1"}}, "s1"), nil)
		backend.On("GetObject", mock.Anything, backupID+"/N2", BackupFile).
			Return(nodeMetaWithState("N2", map[string][]string{"s1": {"N1", "N3"}}), nil)

		plan, err := buildPlan(backend, "N3", "N2")
		require.NoError(t, err)
		requireSingleSource(t, plan, "N1", 1)
	})

	classlessMeta := func() []byte {
		meta := backup.BackupDescriptor{
			ID: backupID, StartedAt: time.Now().UTC(), Status: backup.Success,
			Version: VersionDedupeReplicas, ServerVersion: "1.35", DedupeReplicas: true,
		}
		raw, err := json.Marshal(meta)
		require.NoError(t, err)
		return raw
	}

	t.Run("schema source lacking the class falls back to the own snapshot", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(classlessMeta(), nil)
		backend.On("GetObject", mock.Anything, backupID+"/N2", BackupFile).
			Return(nodeMetaWithState("N2", map[string][]string{"s1": {"N1", "N2"}}, "s1"), nil)

		plan, err := buildPlan(backend, "N2", "N1")
		require.NoError(t, err)
		requireSingleSource(t, plan, "N2", 1)
	})

	t.Run("schema source and own both lacking fall back to the first source with the class", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(classlessMeta(), nil)
		backend.On("GetObject", mock.Anything, backupID+"/N2", BackupFile).
			Return(nodeMetaWithState("N2", map[string][]string{"s1": {"N2", "N3"}}, "s1"), nil)

		plan, err := buildPlan(backend, "N3", "N1")
		require.NoError(t, err)
		requireSingleSource(t, plan, "N2", 1)
	})

	t.Run("shards without a source copy warn once per restore", func(t *testing.T) {
		state := make(map[string][]string, 50)
		for i := range 50 {
			state[fmt.Sprintf("tenant-%02d", i)] = []string{"N1", "N2"}
		}
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(nodeMetaWithState("N1", state), nil)
		r := newRestorer(backend)
		hookLogger, hook := test.NewNullLogger()
		r.logger = hookLogger

		plan, err := r.buildFanoutPlan(ctx, "N2", &Request{
			Method: OpRestore, ID: backupID, Backend: "s3", Classes: []string{class},
			DedupeReplicas: true, SourceNodes: []string{"N1"}, SchemaSourceNode: "N1",
		})
		require.NoError(t, err)
		require.Len(t, plan.classes, 1)
		var warns []string
		for _, e := range hook.AllEntries() {
			if e.Level <= logrus.WarnLevel {
				warns = append(warns, e.Message)
			}
		}
		require.Len(t, warns, 1)
		assert.Contains(t, warns[0], "for 50 shards")
		assert.Contains(t, warns[0], "+40 more]")
	})

	t.Run("class in no source descriptor refused", func(t *testing.T) {
		backend := newFakeBackend()
		backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/" + backupID)
		backend.On("GetObject", mock.Anything, backupID+"/N1", BackupFile).Return(classlessMeta(), nil)
		backend.On("GetObject", mock.Anything, backupID+"/N2", BackupFile).Return(classlessMeta(), nil)

		_, err := buildPlan(backend, "N2", "N1")
		require.ErrorContains(t, err, "not found in any source descriptor")
	})
}

func TestRestoreFanoutStagesFromMultipleSources(t *testing.T) {
	e := newIncrementalTestEnv(t, config.Backup{})
	idx := strings.ToLower(e.className)
	e.writeFile(idx+"/s1/segment-1.db", []byte("shard-one-data"))
	e.writeFile(idx+"/s2/segment-1.db", []byte("shard-two-data"))
	const backupID = "fanout-stage"

	upload := func(prefix string, sd *backup.ShardDescriptor) map[int32][]string {
		mockBackend := modulecapabilities.NewMockBackupBackend(t)
		mockBackend.EXPECT().SourceDataPath().Return(e.sourceDir)
		mockBackend.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(e.storeWriterFn(prefix))
		u := &uploader{
			cfg:       e.cfg,
			backend:   nodeStore{objectStore{backend: mockBackend, backupId: prefix}},
			zipConfig: zipConfig{Level: int(NoCompression), GoPoolSize: 1},
			log:       logrus.New(),
		}
		var lastChunk atomic.Int32
		chunks := map[int32][]string{}
		results, err := u.processShard(context.Background(), sd, e.className, &lastChunk, "", "", backup.NewTreeFileSource(u.backend.SourceDataPath()))
		require.NoError(t, err)
		for _, res := range results {
			chunks[res.chunk] = res.shards
		}
		return chunks
	}

	sdA := e.makeIndexShardDesc("s1", []string{idx + "/s1/segment-1.db"})
	sdA.Node = "nodeA"
	chunksA := upload(backupID+"/nodeA", sdA)
	sdB := e.makeIndexShardDesc("s2", []string{idx + "/s2/segment-1.db"})
	sdB.Node = "nodeB"
	chunksB := upload(backupID+"/nodeB", sdB)
	require.Contains(t, chunksA, int32(1))
	require.Contains(t, chunksB, int32(1))

	restoreDir := t.TempDir()
	restoreMock := modulecapabilities.NewMockBackupBackend(t)
	restoreMock.EXPECT().SourceDataPath().Return(restoreDir)
	restoreMock.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(e.serveReaderFn())

	mkSource := func(node string, sd *backup.ShardDescriptor, chunks map[int32][]string) classSource {
		return classSource{
			node:  node,
			store: nodeStore{objectStore{backend: restoreMock, backupId: backupID + "/" + node, node: node}},
			desc:  &backup.ClassDescriptor{Name: e.className, Shards: []*backup.ShardDescriptor{sd}, Chunks: chunks},
		}
	}
	cp := classPlan{name: e.className, sources: []classSource{
		mkSource("nodeA", sdA, chunksA),
		mkSource("nodeB", sdB, chunksB),
	}}

	logger, _ := test.NewNullLogger()
	r := &restorer{node: "nodeB", logger: logger, namespacesEnabled: true}
	ownStore := nodeStore{objectStore{backend: restoreMock, backupId: backupID + "/nodeB", node: "nodeB"}}
	require.NoError(t, r.restoreOneFanout(context.Background(), cp, ownStore, backup.CompressionNone, &Request{Compression: Compression{CPUPercentage: 1}}, &stagedDirs{}))

	classTempDir := filepath.Join(restoreDir, TempDirectory, e.className)
	e.verify(classTempDir, []string{idx + "/s1/segment-1.db", idx + "/s2/segment-1.db"})
}

func TestRestoreFanoutFetchesBaseChunksFromSourcePrefix(t *testing.T) {
	e := newIncrementalTestEnv(t, config.Backup{ChunkTargetSize: 512, MinChunkSize: 500, SplitFileSize: 256})
	idx := strings.ToLower(e.className)
	big, changed := idx+"/s1/big-segment.db", idx+"/s1/changed.db"
	e.writeFile(big, bytes.Repeat([]byte{'B'}, 600))
	e.writeFile(changed, []byte("v1"))
	const baseID = "fanout-incr-base"
	const incrID = "fanout-incr"

	upload := func(prefix string, sd *backup.ShardDescriptor) map[int32][]string {
		mockBackend := modulecapabilities.NewMockBackupBackend(t)
		mockBackend.EXPECT().SourceDataPath().Return(e.sourceDir)
		mockBackend.EXPECT().Write(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(e.storeWriterFn(prefix))
		u := &uploader{
			cfg:       e.cfg,
			backend:   nodeStore{objectStore{backend: mockBackend, backupId: prefix}},
			zipConfig: zipConfig{Level: int(NoCompression), GoPoolSize: 1},
			log:       logrus.New(),
		}
		var lastChunk atomic.Int32
		chunks := map[int32][]string{}
		results, err := u.processShard(context.Background(), sd, e.className, &lastChunk, "", "", backup.NewTreeFileSource(u.backend.SourceDataPath()))
		require.NoError(t, err)
		for _, res := range results {
			chunks[res.chunk] = res.shards
		}
		return chunks
	}

	baseSd := e.makeIndexShardDesc("s1", []string{big, changed})
	baseSd.Node = "nodeA"
	upload(baseID+"/nodeA", baseSd)
	require.Contains(t, baseSd.BigFilesChunk, big)

	e.writeFile(changed, []byte("v2-longer-content"))
	incrSd := e.makeIndexShardDesc("s1", nil)
	incrSd.Node = "nodeA"
	require.NoError(t, incrSd.FillFileInfo([]string{big, changed},
		[]backup.ShardAndID{{ShardDesc: &backup.BaseShardDescriptor{Name: baseSd.Name, BigFilesChunk: baseSd.BigFilesChunk}, BackupID: baseID}}, backup.NewTreeFileSource(e.sourceDir)))
	require.Equal(t, []string{changed}, incrSd.Files)
	require.NotEmpty(t, incrSd.IncrementalBackupInfo.FilesPerBackup[baseID])
	incrChunks := upload(incrID+"/nodeA", incrSd)

	restoreDir := t.TempDir()
	restoreMock := modulecapabilities.NewMockBackupBackend(t)
	restoreMock.EXPECT().SourceDataPath().Return(restoreDir)
	restoreMock.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(e.serveReaderFn())

	cp := classPlan{name: e.className, sources: []classSource{{
		node:  "nodeA",
		store: nodeStore{objectStore{backend: restoreMock, backupId: incrID + "/nodeA", node: "nodeA"}},
		desc:  &backup.ClassDescriptor{Name: e.className, Shards: []*backup.ShardDescriptor{incrSd}, Chunks: incrChunks},
	}}}

	logger, _ := test.NewNullLogger()
	r := &restorer{node: "nodeB", logger: logger, namespacesEnabled: true}
	ownStore := nodeStore{objectStore{backend: restoreMock, backupId: incrID + "/nodeB", node: "nodeB"}}
	require.NoError(t, r.restoreOneFanout(context.Background(), cp, ownStore, backup.CompressionNone, &Request{Compression: Compression{CPUPercentage: 1}}, &stagedDirs{}))

	classTempDir := filepath.Join(restoreDir, TempDirectory, e.className)
	e.verify(classTempDir, []string{big, changed})
}

func TestRestoreOneFanoutZeroShardsResetsStaging(t *testing.T) {
	restoreDir := t.TempDir()
	restoreMock := modulecapabilities.NewMockBackupBackend(t)
	restoreMock.EXPECT().SourceDataPath().Return(restoreDir)

	classTempDir := filepath.Join(restoreDir, TempDirectory, "ClassA")
	require.NoError(t, os.MkdirAll(classTempDir, 0o755))
	stale := filepath.Join(classTempDir, "stale-segment.db")
	require.NoError(t, os.WriteFile(stale, []byte("previous attempt"), 0o644))

	logger, _ := test.NewNullLogger()
	r := &restorer{node: "nodeB", logger: logger, namespacesEnabled: true}
	store := nodeStore{objectStore{backend: restoreMock, backupId: "zero/nodeB", node: "nodeB"}}
	staged := &stagedDirs{attemptID: "attempt-2"}
	cp := classPlan{name: "ClassA"}
	require.NoError(t, r.restoreOneFanout(context.Background(), cp, store, backup.CompressionNone, &Request{Compression: Compression{CPUPercentage: 1}}, staged))

	assert.NoFileExists(t, stale, "stale staging must be reset even when this participant stages nothing")
	marker, err := os.ReadFile(filepath.Join(classTempDir, stagingMarkerFile))
	require.NoError(t, err)
	assert.Equal(t, "attempt-2", string(marker))
	assert.Equal(t, []string{classTempDir}, staged.list())
}

func TestCoordinatedRestoreFanout(t *testing.T) {
	t.Parallel()
	const (
		backendName = "s3"
		backupID    = "fanout-coord"
		class       = "ClassA"
	)
	var (
		any   = mock.Anything
		ctx   = context.Background()
		nodes = []string{"N1", "N2", "N3"}
		now   = time.Now().UTC()
		sReq  = &StatusRequest{Method: OpRestore, ID: backupID, Backend: backendName}
		sresp = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
	)

	genDesc := func() *backup.DistributedBackupDescriptor {
		return &backup.DistributedBackupDescriptor{
			StartedAt:      now,
			ID:             backupID,
			Status:         backup.Success,
			Version:        VersionDedupeReplicas,
			ServerVersion:  "1.35",
			DedupeReplicas: true,
			Nodes: map[string]*backup.NodeDescriptor{
				"N1": {Classes: []string{class}, Status: backup.Success},
			},
		}
	}
	schema := []backup.ClassDescriptor{{
		Name:          class,
		ShardingState: marshalState(t, map[string][]string{"s1": {"N1", "N2", "N3"}}),
		Schema:        []byte("schema"),
	}}
	matchFanout := func(r *Request) bool {
		return r.Method == OpRestore && r.ID == backupID && r.DedupeReplicas &&
			assert.ObjectsAreEqual([]string{"N1"}, r.SourceNodes)
	}
	ack := &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(true), DedupeHonored: true}

	t.Run("every replica participates and schema applies once", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(newFakeNodeResolver(nodes))
		for _, n := range nodes {
			fc.client.On("CanCommit", any, n, mock.MatchedBy(matchFanout)).Return(ack, nil)
			fc.client.On("Commit", any, n, matchStatusReq(sReq)).Return(nil)
			fc.client.On("Status", any, n, matchStatusReq(sReq)).Return(sresp, nil)
		}
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil)

		coordinator := *fc.coordinator()
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
		req := newReq([]string{class}, backendName, backupID)
		req.Method = OpRestore

		require.NoError(t, coordinator.Restore(ctx, store, &req, genDesc(), schema, rolesAndUsersBlobs{}))
		<-fc.backend.doneChan
		assert.Equal(t, backup.Success, fc.backend.glMeta.Status)
		assert.Len(t, coordinator.descriptor.Nodes, 3)
		assert.Equal(t, int32(1), fc.schema.restoreClassCalls.Load())
	})

	t.Run("missing ack from old participant fails the restore", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(newFakeNodeResolver(nodes))
		fc.client.On("CanCommit", any, "N1", mock.MatchedBy(matchFanout)).Return(ack, nil).Maybe()
		fc.client.On("CanCommit", any, "N2", mock.MatchedBy(matchFanout)).Return(ack, nil).Maybe()
		fc.client.On("CanCommit", any, "N3", mock.MatchedBy(matchFanout)).
			Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}, nil)
		for _, n := range nodes {
			fc.client.On("Abort", any, n, any).Return(nil).Maybe()
		}
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})

		coordinator := *fc.coordinator()
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
		req := newReq([]string{class}, backendName, backupID)
		req.Method = OpRestore

		err := coordinator.Restore(ctx, store, &req, genDesc(), schema, rolesAndUsersBlobs{})
		require.ErrorContains(t, err, "does not support dedupeReplicas")
		assert.Equal(t, int32(0), fc.schema.restoreClassCalls.Load())
	})

	t.Run("one failed participant means schema is never applied", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(newFakeNodeResolver(nodes))
		failed := &StatusResponse{Status: backup.Failed, ID: backupID, Method: OpRestore, Err: "disk full"}
		for _, n := range nodes {
			fc.client.On("CanCommit", any, n, mock.MatchedBy(matchFanout)).Return(ack, nil)
			fc.client.On("Commit", any, n, matchStatusReq(sReq)).Return(nil)
		}
		fc.client.On("Status", any, "N1", matchStatusReq(sReq)).Return(sresp, nil)
		fc.client.On("Status", any, "N2", matchStatusReq(sReq)).Return(failed, nil)
		fc.client.On("Status", any, "N3", matchStatusReq(sReq)).Return(sresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil)

		coordinator := fc.coordinator()
		rec := &abortRecorder{c: coordinator}
		fc.client.On("Abort", any, any, any).Run(rec.record).Return(nil)
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
		req := newReq([]string{class}, backendName, backupID)
		req.Method = OpRestore

		require.NoError(t, coordinator.Restore(ctx, store, &req, genDesc(), schema, rolesAndUsersBlobs{}))
		<-fc.backend.doneChan
		assert.Equal(t, backup.Failed, fc.backend.glMeta.Status)
		assert.Equal(t, int32(0), fc.schema.restoreClassCalls.Load())
		want := "release-staging[" + class + "]@FAILED"
		rec.mu.Lock()
		defer rec.mu.Unlock()
		assert.Equal(t, map[string][]string{"N1": {want}, "N2": {want}, "N3": {want}}, rec.sent)
		assert.Equal(t, slices.Repeat([]string{req.AttemptID}, len(nodes)), rec.attempts)
	})
}

func TestRestorerStagingFileWriterCarriesAttemptAndStagingLock(t *testing.T) {
	restoreMock := modulecapabilities.NewMockBackupBackend(t)
	restoreMock.EXPECT().SourceDataPath().Return(t.TempDir())
	r := &restorer{logger: logrus.New()}
	staged := &stagedDirs{attemptID: "a1"}

	fw := r.stagingFileWriter(nodeStore{objectStore{backend: restoreMock}}, 1, staged)
	fw.stagedRecorder("ClassA")

	require.Same(t, &r.stagingMu, fw.stagingMu)
	require.Equal(t, "a1", fw.attemptID)
	require.Equal(t, []string{"ClassA"}, staged.list())
}

// TestNewAttemptKeepsStagingOfPendingRestore pins that a new attempt never wipes staging a committed, not yet applied RESTORE_CLASS still needs.
func TestNewAttemptKeepsStagingOfPendingRestore(t *testing.T) {
	staged := &backup.ClassDescriptor{Name: "Movies", Shards: []*backup.ShardDescriptor{{Name: "s1", Node: "nodeB"}}, Chunks: map[int32][]string{0: {"s1"}}}
	req := &Request{Compression: Compression{CPUPercentage: 1}}
	tests := []struct {
		name string
		run  func(r *restorer, store nodeStore, s *stagedDirs) error
	}{
		{name: "single source, class staged", run: func(r *restorer, store nodeStore, s *stagedDirs) error {
			return r.restoreOne(context.Background(), staged, backup.CompressionNone, 1, store, "", "", false, s)
		}},
		{name: "single source, no local shard", run: func(r *restorer, store nodeStore, s *stagedDirs) error {
			return r.restoreOne(context.Background(), &backup.ClassDescriptor{Name: "Movies"}, backup.CompressionNone, 1, store, "", "", false, s)
		}},
		{name: "fan-out, class staged", run: func(r *restorer, store nodeStore, s *stagedDirs) error {
			cp := classPlan{name: "Movies", sources: []classSource{{node: "nodeA", store: store, desc: staged}}}
			return r.restoreOneFanout(context.Background(), cp, store, backup.CompressionNone, req, s)
		}},
		{name: "fan-out, no local shard", run: func(r *restorer, store nodeStore, s *stagedDirs) error {
			return r.restoreOneFanout(context.Background(), classPlan{name: "Movies"}, store, backup.CompressionNone, req, s)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataPath := t.TempDir()
			pending := filepath.Join(dataPath, TempDirectory, "Movies")
			require.NoError(t, os.MkdirAll(filepath.Join(pending, "movies", "s1"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(pending, "movies", "s1", "seg.db"), []byte("pending"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(pending, stagingMarkerFile), []byte("a1"), 0o644))
			served := tarOfEntries(t, "movies/s1/other.db")
			mockBackend := modulecapabilities.NewMockBackupBackend(t)
			mockBackend.EXPECT().SourceDataPath().Return(dataPath)
			mockBackend.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(_ context.Context, _, _, _, _ string, w io.WriteCloser) (int64, error) {
					defer w.Close()
					return io.Copy(w, bytes.NewReader(served))
				}).Maybe()
			logger, _ := test.NewNullLogger()
			r := &restorer{node: "nodeB", logger: logger, sourcer: &fakeSourcer{}, namespacesEnabled: true}

			err := tc.run(r, nodeStore{objectStore{backend: mockBackend, backupId: "b2/nodeB", node: "nodeB"}}, &stagedDirs{attemptID: "a2"})

			require.NoError(t, RestoreClassDir(dataPath)("Movies"))
			got, rerr := os.ReadFile(filepath.Join(dataPath, "movies", "s1", "seg.db"))
			require.NoError(t, rerr, "attempt a2 wiped the staging the committed RESTORE_CLASS of a1 adopts (restore error: %v)", err)
			require.Equal(t, "pending", string(got))
		})
	}
}
