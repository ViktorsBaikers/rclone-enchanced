package vfs

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newMemoryVFS returns a VFS on a remote which takes every name.
func newMemoryVFS(t *testing.T, cacheMode vfscommon.CacheMode) *VFS {
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	f, err := fs.NewFs(context.Background(), ":memory:"+strings.ToLower(random.String(8)))
	require.NoError(t, err)
	opt := vfscommon.Opt
	opt.CacheMode, opt.WriteBack, opt.HandleCaching, opt.CachePollInterval = cacheMode, fs.Duration(24*time.Hour), 0, 0
	v := New(context.Background(), f, &opt)
	t.Cleanup(func() {
		require.NoError(t, v.CleanUp())
		v.Shutdown()
	})
	return v
}

// An open for writing which fails in the cache returns the error and leaves
// nothing behind: no handle, no writer, no change to upload and no new file.
func TestFailedOpenLeavesNothing(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root can write everywhere")
	}
	ctx := context.Background()
	long := strings.Repeat("Ж", 128) // 256 bytes
	breaks := map[string]struct {
		name string
		hurt func(t *testing.T, v *VFS) (heal func())
	}{
		"name too long": {long, func(t *testing.T, v *VFS) func() { return func() {} }},
		"no metadata": {"f", func(t *testing.T, v *VFS) func() {
			tmp := filepath.Join(config.GetCacheDir(), "vfsMeta", "#vfsMetaTmp")
			require.NoError(t, os.MkdirAll(tmp, 0o700))
			require.NoError(t, os.Rename(tmp, tmp+"x"))
			require.NoError(t, os.WriteFile(tmp, nil, 0o600))
			return func() {
				require.NoError(t, os.Remove(tmp))
				require.NoError(t, os.Rename(tmp+"x", tmp))
			}
		}},
		"no data": {"f", func(t *testing.T, v *VFS) func() {
			dir := v.cache.Stats()["path"].(string)
			require.NoError(t, os.Chmod(dir, 0o500))
			return func() { require.NoError(t, os.Chmod(dir, 0o700)) }
		}},
	}
	for what, b := range breaks {
		for _, state := range []string{"new", "on the remote", "open"} {
			for _, mode := range []vfscommon.CacheMode{vfscommon.CacheModeWrites, vfscommon.CacheModeFull} {
				t.Run(strings.Join([]string{what, state, mode.String()}, "/"), func(t *testing.T) {
					v := newMemoryVFS(t, mode)
					if state != "new" {
						_, err := v.f.Put(ctx, strings.NewReader("contents"), object.NewStaticObjectInfo(b.name, time.Now(), 8, true, nil, nil))
						require.NoError(t, err)
					}
					var reader Handle
					if state == "open" {
						if b.name == long {
							t.Skip("it can not be open in the cache")
						}
						var err error
						reader, err = v.OpenFile(b.name, os.O_RDWR, 0)
						require.NoError(t, err)
						_, err = reader.ReadAt(make([]byte, 8), 0)
						require.NoError(t, err)
					}
					cached := v.cache.Exists(b.name)
					heal := b.hurt(t, v)
					dir, leaf, err := v.StatParent(b.name)
					require.NoError(t, err)
					file, err := dir.Create(leaf, os.O_WRONLY|os.O_CREATE)
					require.NoError(t, err)
					for range 3 {
						_, err = file.Open(os.O_WRONLY | os.O_CREATE | os.O_TRUNC)
						if state == "open" && what == "no data" {
							require.NoError(t, err, "the file is open already")
							heal()
							return
						}
						require.Error(t, err)
					}
					heal()

					assert.Zero(t, file.activeWriters()-map[bool]int{true: 1}[state == "open"])
					item := v.cache.Item(b.name)
					handles := map[bool]int64{true: 1}[state == "open"]
					assert.Equal(t, handles, reflect.ValueOf(item).Elem().FieldByName("handles").Int())
					assert.Equal(t, handles, reflect.ValueOf(item).Elem().FieldByName("opens").Int())
					assert.Nil(t, v.cache.DirtyItem(b.name))
					assert.Empty(t, v.cache.Queue()["queue"].([]writeback.QueueInfo))
					assert.Equal(t, cached, v.cache.Exists(b.name))
					if reader != nil {
						buf := make([]byte, 8)
						_, err = reader.ReadAt(buf, 0)
						require.NoError(t, err)
						assert.Equal(t, "contents", string(buf))
						require.NoError(t, reader.Close())
						assert.Empty(t, v.cache.Queue()["queue"].([]writeback.QueueInfo))
					}
					infos, err := v.ReadDir("/")
					require.NoError(t, err)
					o, err := v.f.NewObject(ctx, b.name)
					if state == "new" {
						assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
						assert.Empty(t, infos)
					} else {
						require.NoError(t, err)
						assert.Equal(t, int64(8), o.Size())
						require.Len(t, infos, 1)
						assert.Equal(t, int64(8), infos[0].Size())
						require.NoError(t, o.Remove(ctx))
						v.FlushDirCache()
					}
					if b.name != long {
						h, err := v.OpenFile(b.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
						if state == "new" {
							require.NoError(t, err)
							require.NoError(t, h.Close())
						}
					}
				})
			}
		}
	}
}
