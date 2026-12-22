package teldrive

import (
	"bytes"
	"context"
	"net/http"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/fs/rc/jobs"
	fssync "github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// plain opens root on the server without a wrapper.
func (s *wrapServer) plain(ctx context.Context, root string, guarded bool) *Fs {
	s.t.Helper()
	f, err := NewFs(ctx, "plain", root, configmap.Simple{
		"api_key": s.key, "api_host": s.url, "guarded_upload": strconv.FormatBool(guarded), "chunk_size": "16M", "hash_enabled": "true",
	})
	require.NoError(s.t, err)
	return f.(*Fs)
}

// put stores a file, or a folder if data is nil, without a client.
func (s *wrapServer) put(p string, modTime int64, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if data == nil {
		s.add(p + "/")
		return
	}
	parent := ""
	if dir := path.Dir(p); dir != "." {
		parent = s.add(dir + "/")
	}
	s.store(parent, path.Base(p), time.Unix(modTime, 0), data)
}

// at returns the active entry at p. The caller holds s.mu.
func (s *wrapServer) at(p string) (file *api.FileInfo) {
	parent := ""
	for dir := p; dir != ""; {
		name, rest, _ := bytes.Cut([]byte(dir), []byte("/"))
		if file = s.child(parent, string(name)); file == nil {
			return nil
		}
		parent, dir = file.Id, string(rest)
	}
	return file
}

func eachGuard(t *testing.T, run func(t *testing.T, guarded bool)) {
	for _, guarded := range []bool{false, true} {
		t.Run("guarded="+strconv.FormatBool(guarded), func(t *testing.T) { run(t, guarded) })
	}
}

func TestServerCopyOntoExisting(t *testing.T) {
	first, second := bytes.Repeat([]byte("first "), 200), bytes.Repeat([]byte("second"), 300)
	eachGuard(t, func(t *testing.T, guarded bool) {
		setup := func(t *testing.T) (context.Context, *wrapServer) {
			ctx, s := wrapContext(t), newWrapServer(t)
			s.put("src/a", 2000, second)
			s.put("dst/a", 1000, first)
			// The old file stays until the new one is complete.
			s.failPart = func(int, int) bool {
				old := s.at("dst/a")
				assert.NotNil(t, old)
				assert.True(t, bytes.Equal(first, s.content[old.Id]))
				return false
			}
			return ctx, s
		}
		t.Run("copy", func(t *testing.T) {
			ctx, s := setup(t)
			f := s.plain(ctx, "", guarded)
			require.NoError(t, operations.CopyFile(ctx, f, f, "dst/a", "src/a"))
			require.Equal(t, 1, s.posts)
			require.Len(t, s.order, 1)
			requireWrapped(ctx, t, f, map[string][]byte{"src/a": second, "dst/a": second})
		})
		t.Run("sync", func(t *testing.T) {
			ctx, s := setup(t)
			s.put("src/new", 2000, first)
			s.put("dst/extra", 1000, first)
			require.NoError(t, fssync.Sync(ctx, s.plain(ctx, "dst", guarded), s.plain(ctx, "src", guarded), false))
			require.Len(t, s.order, 1, "only the existing file is sent")
			requireWrapped(ctx, t, s.plain(ctx, "", guarded), map[string][]byte{
				"src/a": second, "dst/a": second, "src/new": first, "dst/new": first})
		})
		t.Run("folder of that name", func(t *testing.T) {
			ctx, s := setup(t)
			s.put("dst/folder/file", 1000, first)
			f := s.plain(ctx, "", guarded)
			src, err := f.NewObject(ctx, "src/a")
			require.NoError(t, err)
			_, err = operations.Copy(ctx, f, nil, "dst/folder", src)
			require.Error(t, err)
			require.NotErrorIs(t, err, fs.ErrorCantCopy)
			require.Empty(t, s.order)
			requireWrapped(ctx, t, f, map[string][]byte{"src/a": second, "dst/a": first, "dst/folder/file": first})
		})
		t.Run("lost answer", func(t *testing.T) {
			ctx, s := setup(t)
			s.copyPost = func(post int) int { return map[int]int{1: http.StatusServiceUnavailable}[post] }
			f := s.plain(ctx, "", guarded)
			require.NoError(t, operations.CopyFile(ctx, f, f, "dst/b", "src/a"))
			require.Len(t, s.copies, 1)
			require.Empty(t, s.order)
			requireWrapped(ctx, t, f, map[string][]byte{"src/a": second, "dst/a": first, "dst/b": second})
		})
		// After a lost answer a conflict can also mean that the first request
		// still runs, so it is no permission to send the contents.
		t.Run("conflict after a lost answer", func(t *testing.T) {
			ctx, s := setup(t)
			s.copyPost = func(post int) int { return map[int]int{1: http.StatusServiceUnavailable}[post] }
			f := s.plain(ctx, "", guarded)
			for range 2 {
				require.ErrorIs(t, operations.CopyFile(ctx, f, f, "dst/a", "src/a"), errAdmissionUnresolved)
			}
			require.Len(t, s.copies, 1)
			require.Empty(t, s.order)
			requireWrapped(ctx, t, f, map[string][]byte{"src/a": second, "dst/a": first})
		})
	})
}

// A mount or server started through rc outlives the job that started it.
func TestVFSFromRCJob(t *testing.T) {
	first, second := bytes.Repeat([]byte("first "), 200), bytes.Repeat([]byte("second"), 30000)
	cases := []wrapCase{{name: "plain", backend: "teldrive"}, wrapCases()[0]}
	for _, mode := range []vfscommon.CacheMode{vfscommon.CacheModeOff, vfscommon.CacheModeFull} {
		t.Run(mode.String(), func(t *testing.T) {
			eachCase(t, cases, func(t *testing.T, tc wrapCase, guarded bool) {
				oldCacheDir := config.GetCacheDir()
				require.NoError(t, config.SetCacheDir(t.TempDir()))
				t.Cleanup(func() { _ = config.SetCacheDir(oldCacheDir) })
				ctx := wrapContext(t)
				fs.GetConfig(ctx).CommandRunID = 0
				s := newWrapServer(t)
				opt := vfscommon.Opt
				opt.PollInterval, opt.CacheMode, opt.WriteBack = 0, mode, fs.Duration(10*time.Millisecond)
				var v *vfs.VFS
				_, _, err := jobs.NewJob(ctx, func(ctx context.Context, _ rc.Params) (rc.Params, error) {
					v = vfs.New(ctx, s.wrap(ctx, tc, guarded), &opt)
					return nil, nil
				}, rc.Params{})
				require.NoError(t, err)
				defer v.Shutdown()
				check := func(want map[string][]byte) {
					t.Helper()
					v.WaitForWriters(10 * time.Second)
					requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), want)
				}
				require.NoError(t, v.Mkdir("d", 0o700))
				require.NoError(t, v.WriteFile("d/a", first, 0o600))
				require.NoError(t, v.WriteFile("d/a", second, 0o600))
				require.NoError(t, v.WriteFile("d/b", first, 0o600))
				check(map[string][]byte{"d/a": second, "d/b": first})
				require.NoError(t, v.Rename("d/a", "d/c"))
				check(map[string][]byte{"d/c": second, "d/b": first})
				require.NoError(t, v.Rename("d", "e"))
				check(map[string][]byte{"e/c": second, "e/b": first})
				require.NoError(t, v.Remove("e/b"))
				check(map[string][]byte{"e/c": second})
			})
		})
	}
}
