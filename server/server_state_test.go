package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

func TestRecoverAndPersistState_EmptyFilePreservesConfiguredID(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, stateFile)
	require.NoError(t, os.WriteFile(statePath, nil, 0600))

	cfg := NewDefaultConfig()
	cfg.DataDir = dir
	cfg.Clustering.ServerID = "configured-node-1"
	s := &Server{config: cfg}

	require.NoError(t, s.recoverAndPersistState())
	require.Equal(t, "configured-node-1", s.config.Clustering.ServerID)

	raw, err := os.ReadFile(statePath)
	require.NoError(t, err)
	var persisted proto.ServerState
	require.NoError(t, persisted.Unmarshal(raw))
	require.Equal(t, "configured-node-1", persisted.ServerID)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		require.False(t, strings.Contains(e.Name(), ".tmp-"), "leftover temp file: %s", e.Name())
	}
}

func TestRecoverAndPersistState_RecoversExistingID(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, stateFile)

	want := &proto.ServerState{ServerID: "persisted-node-1"}
	raw, err := want.Marshal()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(statePath, raw, 0600))

	cfg := NewDefaultConfig()
	cfg.DataDir = dir
	cfg.Clustering.ServerID = "different-id"
	s := &Server{config: cfg}

	require.NoError(t, s.recoverAndPersistState())
	require.Equal(t, "persisted-node-1", s.config.Clustering.ServerID)
}

func TestRecoverAndPersistState_FreshDirWritesValidState(t *testing.T) {
	dir := t.TempDir()

	cfg := NewDefaultConfig()
	cfg.DataDir = dir
	cfg.Clustering.ServerID = "fresh-node-1"
	s := &Server{config: cfg}

	require.NoError(t, s.recoverAndPersistState())
	require.Equal(t, "fresh-node-1", s.config.Clustering.ServerID)

	raw, err := os.ReadFile(filepath.Join(dir, stateFile))
	require.NoError(t, err)
	var persisted proto.ServerState
	require.NoError(t, persisted.Unmarshal(raw))
	require.Equal(t, "fresh-node-1", persisted.ServerID)
}
