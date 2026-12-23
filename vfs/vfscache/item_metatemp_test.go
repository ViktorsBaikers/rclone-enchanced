package vfscache

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newMetaTempCache(t *testing.T) (*fstest.Run, *Cache) {
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	opt := vfscommon.Opt
	opt.CachePollInterval, opt.WriteBack, opt.HandleCaching = 0, 0, 0
	return newTestCacheOpt(t, opt)
}

const dirtyMeta = `{"Size":5,"Dirty":true}`

// A process killed inside _save by an older fork build left its temporary
// metadata file inside the mirrored tree. Reload must not turn it into a
// phantom cache item.
func TestItemReloadIgnoresOrphanMetadataTemp(t *testing.T) {
	_, c := newMetaTempCache(t)
	dir := filepath.Join(c.metaRoot, "sub")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	orphan := filepath.Join(dir, ".admission-123456")
	require.NoError(t, os.WriteFile(orphan, []byte(dirtyMeta), 0o600))

	require.NoError(t, c.reload(context.Background()))

	assert.Nil(t, c.DirtyItem("sub/.admission-123456"), "orphan metadata temp file became a dirty cache item")
	assert.NoFileExists(t, orphan)
}

// A real file whose name matches the temp pattern has a data file and loads normally.
func TestItemReloadKeepsUserFileNamedLikeMetadataTemp(t *testing.T) {
	r, c := newMetaTempCache(t)
	const name = "sub/.admission-123456"
	require.NoError(t, os.MkdirAll(filepath.Join(c.root, "sub"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(c.metaRoot, "sub"), 0o700))
	require.NoError(t, os.WriteFile(c.toOSPath(name), []byte("bytes"), 0o600))
	require.NoError(t, os.WriteFile(c.toOSPathMeta(name), []byte(dirtyMeta), 0o600))

	require.NoError(t, c.reload(context.Background()))

	assert.FileExists(t, c.toOSPathMeta(name))
	// Loaded as a dirty item and written back like any other file.
	checkObject(t, r, name, "bytes")
}

// Saves never create temporary files inside the mirrored metadata tree, and a
// kill between CreateTemp and Rename leaves nothing that a restart loads.
func TestItemMetadataTempOutsideMirroredTree(t *testing.T) {
	r, c := newMetaTempCache(t)
	item, _ := c.get("sub/file.txt")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("hello"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	inside, err := filepath.Rel(c.metaRoot, c.metaTmp)
	require.NoError(t, err)
	require.Equal(t, "..", inside[:2], "temporary directory must be outside the mirrored metadata tree")

	leftover := filepath.Join(c.metaTmp, ".admission-42")
	require.NoError(t, os.WriteFile(leftover, []byte(dirtyMeta), 0o600))

	opt := *c.opt
	restarted, err := New(context.Background(), r.Fremote, &opt, addVirtual)
	require.NoError(t, err)
	assert.NoFileExists(t, leftover)
	restarted.mu.Lock()
	for name := range restarted.item {
		assert.NotContains(t, name, ".admission-")
	}
	restarted.mu.Unlock()
	_, found := restarted.get("sub/file.txt")
	assert.True(t, found)
	checkObject(t, r, "sub/file.txt", "hello")
}

// A temporary file that another cache in the same directory finishes meanwhile
// is no reason to do without a cache.
func TestFinishSavesIgnoresVanishedFile(t *testing.T) {
	_, c := newMetaTempCache(t)
	require.NoError(t, os.MkdirAll(c.metaTmp, 0o700))
	done := make(chan struct{})
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(done)
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				if f, err := os.CreateTemp(c.metaTmp, ".admission-*"); err == nil {
					_ = f.Close()
					_ = os.Remove(f.Name())
				}
			}
		})
	}
	for range 2000 {
		require.NoError(t, c.finishSaves())
	}
}
