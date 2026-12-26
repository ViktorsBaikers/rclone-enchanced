package vfs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/rclone/rclone/fs/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A sync of a file writes the changes in the cache to the disk, whatever handle
// is used, and an error reaches the caller.
func TestSyncReachesCache(t *testing.T) {
	// Other packages, which are tested at the same time, use the usual one
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "clean", "contents")
	_, err := v.ReadFile("clean")
	require.NoError(t, err)
	w, err := v.OpenFile("f", os.O_RDWR|os.O_CREATE, 0o600)
	require.NoError(t, err)
	_, err = w.WriteString("contents")
	require.NoError(t, err)
	reader, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	node, err := v.Stat("f")
	require.NoError(t, err)
	clean, err := v.Stat("clean")
	require.NoError(t, err)
	for _, s := range []interface{ Sync() error }{w, reader, node, clean} {
		assert.NoError(t, s.Sync())
	}

	_, err = w.WriteString(" more")
	require.NoError(t, err)
	// Without this directory the metadata can not be saved
	tmp := filepath.Join(config.GetCacheDir(), "vfsMeta", "#vfsMetaTmp")
	require.NoError(t, os.RemoveAll(tmp))
	require.NoError(t, os.WriteFile(tmp, nil, 0o600))
	for _, s := range []interface{ Sync() error }{w, reader, node} {
		assert.Error(t, s.Sync())
	}
	assert.NoError(t, clean.Sync())
	require.NoError(t, reader.Close())
	require.Error(t, w.Close())
	assert.Error(t, node.Sync(), "after the close")
	require.NoError(t, os.Remove(tmp))
	assert.NoError(t, node.Sync())
	require.NoError(t, node.Remove())
	assert.NoError(t, node.Sync())
}
