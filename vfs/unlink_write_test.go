package vfs

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeString(t *testing.T, vfs *VFS, name, contents string) {
	t.Helper()
	fd, err := vfs.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	_, err = fd.WriteString(contents)
	require.NoError(t, err)
	require.NoError(t, fd.Close())
}

func fileModTime(t *testing.T, vfs *VFS, name string) time.Time {
	t.Helper()
	node, err := vfs.Stat(name)
	require.NoError(t, err)
	return node.ModTime()
}

// Writing through a handle whose file was removed or replaced, as programs do
// with temporary files, queues nothing and leaves the name, the data and the
// dirty metadata of a new file alone.
func TestWriteAfterUnlink(t *testing.T) {
	for _, action := range []string{"remove", "remove_and_create", "replace"} {
		t.Run(action, func(t *testing.T) {
			opt := vfscommon.Opt
			opt.CacheMode = vfscommon.CacheModeFull
			opt.WriteBack = fs.Duration(24 * time.Hour)
			r, vfs := newTestVFSOpt(t, &opt)
			fd, err := vfs.OpenFile("tmp", os.O_RDWR|os.O_CREATE, 0o600)
			require.NoError(t, err)
			_, err = fd.WriteString("first")
			require.NoError(t, err)
			if action == "replace" {
				writeString(t, vfs, "other", "new")
				require.NoError(t, vfs.Rename("other", "tmp"))
			} else {
				require.NoError(t, vfs.Remove("tmp"))
			}
			if action == "remove_and_create" {
				writeString(t, vfs, "tmp", "new")
			}
			_, err = fd.WriteString(" second")
			require.NoError(t, err)
			buf := make([]byte, 12)
			_, err = fd.ReadAt(buf, 0)
			require.NoError(t, err)
			assert.Equal(t, "first second", string(buf))
			require.NoError(t, fd.Close())
			if action == "remove" {
				assert.Equal(t, 0, vfs.cache.Stats()["uploadsQueued"])
				writeString(t, vfs, "tmp", "new")
			}

			assert.Equal(t, 1, vfs.cache.Stats()["uploadsQueued"])
			data, err := vfs.ReadFile("tmp")
			require.NoError(t, err)
			assert.Equal(t, "new", string(data))
			body, err := os.ReadFile(filepath.Join(vfs.cache.Stats()["pathMeta"].(string), "tmp"))
			require.NoError(t, err)
			var info vfscache.Info
			require.NoError(t, json.Unmarshal(body, &info))
			assert.True(t, info.Dirty)
			assert.Equal(t, int64(3), info.Size)
			assert.Equal(t, int64(3), info.Rs.Size())

			for _, queued := range vfs.cache.Queue()["queue"].([]writeback.QueueInfo) {
				require.NoError(t, vfs.cache.QueueSetExpiry(queued.ID, time.Now(), 0))
			}
			require.Eventually(t, func() bool { return vfs.cache.DirtyItem("tmp") == nil }, 10*time.Second, time.Millisecond)
			r.CheckRemoteItems(t, fstest.NewItem("tmp", "new", fileModTime(t, vfs, "tmp")))
		})
	}
}
