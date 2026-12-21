package vfscache

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeUnreadableEntry writes cached data whose metadata was truncated.
func writeUnreadableEntry(t *testing.T, c *Cache, name, data string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(c.root, 0o700))
	require.NoError(t, os.MkdirAll(c.metaRoot, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(c.root, name), []byte(data), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(c.metaRoot, name), []byte(`{"ModTime":"20`), 0o600))
}

func keptUnreadable(t *testing.T, c *Cache, name string) []string {
	t.Helper()
	kept, err := filepath.Glob(filepath.Join(c.root, name+unreadableMetaSuffix+"*"))
	require.NoError(t, err)
	return kept
}

// Unreadable metadata with an existing remote object: the local data is
// kept aside, the item is dropped and the file reads the remote bytes.
func TestItemUnreadableMetaRemoteExists(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	ctx := context.Background()
	r.WriteObject(ctx, "rem.txt", "remote bytes", time.Now())
	writeUnreadableEntry(t, c, "rem.txt", "local edit!!")
	require.NoError(t, c.reload(ctx))

	item, _ := c.get("rem.txt")
	assert.False(t, item.IsDirty())
	obj, err := r.Fremote.NewObject(ctx, "rem.txt")
	require.NoError(t, err)
	require.NoError(t, item.Open(obj))
	buf := make([]byte, 12)
	n, err := item.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, "remote bytes", string(buf[:n]))
	require.NoError(t, item.Close(nil))

	kept := keptUnreadable(t, c, "rem.txt")
	require.Len(t, kept, 1)
	got, err := os.ReadFile(kept[0])
	require.NoError(t, err)
	assert.Equal(t, "local edit!!", string(got))
	removed, _ := item.RemoveNotInUse(0, false)
	assert.True(t, removed)
	assert.Zero(t, f.puts)
	checkObject(t, r, "rem.txt", "remote bytes")

	// The kept file survives a restart's walk and is not loaded as an item.
	require.NoError(t, c.reload(ctx))
	assert.Len(t, keptUnreadable(t, c, "rem.txt"), 1)
}

// Unreadable metadata without a remote object: the local data is the only
// copy, so it is listed and uploaded complete.
func TestItemUnreadableMetaNoRemoteUploads(t *testing.T) {
	r, c, f := newOutageCache(t)
	f.restore()
	writeUnreadableEntry(t, c, "only.txt", "only local")
	require.NoError(t, c.reload(context.Background()))
	assert.Equal(t, []avInfo{{Remote: "only.txt", Size: 10}}, avInfos)
	item, _ := c.get("only.txt")
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "only.txt", "only local")
	assert.Empty(t, keptUnreadable(t, c, "only.txt"))
}

// Unreadable metadata whose lookup fails: nothing is decided or sent, the
// item stays retained and the lookup is retried.
func TestItemUnreadableMetaLookupErrorRetained(t *testing.T) {
	r, c, f := newOutageCache(t)
	writeUnreadableEntry(t, c, "wait.txt", "local bytes")
	require.NoError(t, c.reload(context.Background()))
	item, _ := c.get("wait.txt")
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.fails >= 3
	}, 20*time.Second, time.Millisecond)
	assert.True(t, item.IsDirty())
	f.mu.Lock()
	assert.Zero(t, f.puts)
	f.mu.Unlock()
	got, err := os.ReadFile(c.toOSPath("wait.txt"))
	require.NoError(t, err)
	assert.Equal(t, "local bytes", string(got))

	f.restore()
	require.Eventually(t, func() bool { return !item.IsDirty() }, 20*time.Second, 5*time.Millisecond)
	checkObject(t, r, "wait.txt", "local bytes")
}
