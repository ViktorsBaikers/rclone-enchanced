package teldrive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/object"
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
		"upload_concurrency": "4", // the default, which NewFs does not know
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

// retryPass is one pass of the --retries loop, on the same remotes.
func retryPass(ctx context.Context, dst, src fs.Fs) error {
	accounting.Stats(ctx).ResetErrors()
	return fssync.Sync(ctx, dst, src, false)
}

// retrySource is a local folder with the files a, b and c.
func retrySource(ctx context.Context, t *testing.T) (dir string, write func(name string, modTime int64, data []byte), src fs.Fs) {
	dir = t.TempDir()
	write = func(name string, modTime int64, data []byte) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
		require.NoError(t, os.Chtimes(filepath.Join(dir, name), time.Unix(modTime, 0), time.Unix(modTime, 0)))
	}
	src, err := fs.NewFs(ctx, dir)
	require.NoError(t, err)
	return dir, write, src
}

func TestRetryPassKnownOutcome(t *testing.T) {
	old, a, b, c := bytes.Repeat([]byte("old"), 100), bytes.Repeat([]byte("a"), 2000), bytes.Repeat([]byte("b"), 3000), bytes.Repeat([]byte("c"), 4000)
	large := bytes.Repeat([]byte("0123456789abcdef"), (16<<20)/16+1000)
	for _, tc := range []struct {
		name     string
		b        []byte
		broken   func(s *wrapServer) (repair func()) // nil: the first pass works
		between  bool                                // b changes between the passes
		sessions int                                 // for b, guard off
	}{
		{"first pass worked", b, nil, false, 1},
		{"part fails", b, func(s *wrapServer) func() {
			s.failPart = func(session, _ int) bool { return s.sessions[s.order[session-1]].Name == "b" }
			return func() { s.failPart = nil }
		}, false, 1},
		{"part fails and the source changes", b, func(s *wrapServer) func() {
			s.failPart = func(session, _ int) bool { return s.sessions[s.order[session-1]].Name == "b" }
			return func() { s.failPart = nil }
		}, true, 2},
		{"part of a multi-thread copy fails", large, func(s *wrapServer) func() {
			s.failPart = func(session, part int) bool { return s.sessions[s.order[session-1]].Name == "b" && part == 2 }
			return func() { s.failPart = nil }
		}, false, 0},
		{"new upload refused", b, func(s *wrapServer) func() {
			s.refuse = func(name string) int { return map[string]int{"b": http.StatusForbidden}[name] }
			return func() { s.refuse = nil }
		}, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				ci := fs.GetConfig(ctx)
				ci.MultiThreadCutoff, ci.MultiThreadStreams, ci.MultiThreadSet = 17<<20, 2, true
				if tc.name == "part of a multi-thread copy fails" {
					ci.MultiThreadCutoff = 1 << 20
				}
				_, write, src := retrySource(ctx, t)
				write("a", 2000, a)
				write("b", 2000, tc.b)
				write("c", 2000, c)
				s.put("dst/b", 1000, old)
				s.put("dst/extra", 1000, old)
				dst := s.plain(ctx, "dst", guarded)
				want := map[string][]byte{"a": a, "b": tc.b, "c": c}
				if tc.broken != nil {
					s.mu.Lock()
					repair := tc.broken(s)
					s.mu.Unlock()
					require.Error(t, retryPass(ctx, dst, src))
					requireWrapped(ctx, t, dst, map[string][]byte{"a": a, "b": old, "c": c, "extra": old})
					s.mu.Lock()
					repair()
					s.mu.Unlock()
				} else {
					require.NoError(t, retryPass(ctx, dst, src))
				}
				if tc.between {
					want["b"] = c
					write("b", 3000, c)
				}
				require.NoError(t, retryPass(ctx, dst, src))
				requireWrapped(ctx, t, dst, want)
				count := 0
				for _, session := range s.sessions {
					if session.Name == "b" {
						count++
					}
				}
				if tc.sessions != 0 {
					require.Equal(t, tc.sessions, count, "sessions for b")
				}
				require.NoError(t, retryPass(ctx, dst, src), "a pass after full success")
				write("b", 4000, a)
				want["b"] = a
				require.NoError(t, retryPass(ctx, dst, src), "a new version after full success")
				requireWrapped(ctx, t, dst, want)
			})
		})
	}
}

func TestRetryPassServerCopy(t *testing.T) {
	old, a, b := bytes.Repeat([]byte("old"), 100), bytes.Repeat([]byte("a"), 2000), bytes.Repeat([]byte("b"), 3000)
	for _, name := range []string{"copy refused", "contents fail after a conflict"} {
		t.Run(name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				fs.GetConfig(ctx).Transfers, fs.GetConfig(ctx).Checkers = 1, 1
				s.put("src/a", 2000, a)
				s.put("src/b", 2000, b)
				s.put("dst/extra", 1000, old)
				if name == "copy refused" {
					s.copyPost = func(post int) int { return map[int]int{1: http.StatusForbidden}[post] }
				} else {
					s.put("dst/b", 1000, old)
					s.failPart = func(int, int) bool { return true }
				}
				dst, src := s.plain(ctx, "dst", guarded), s.plain(ctx, "src", guarded)
				require.Error(t, retryPass(ctx, dst, src))
				s.mu.Lock()
				require.NotNil(t, s.at("dst/extra"))
				s.failPart = nil
				s.mu.Unlock()
				require.NoError(t, retryPass(ctx, dst, src))
				requireWrapped(ctx, t, s.plain(ctx, "", guarded), map[string][]byte{"src/a": a, "src/b": b, "dst/a": a, "dst/b": b})
				require.NoError(t, retryPass(ctx, dst, src))
				s.put("src/b", 3000, a)
				require.NoError(t, retryPass(ctx, dst, src), "a new version after full success")
				requireWrapped(ctx, t, s.plain(ctx, "", guarded), map[string][]byte{"src/a": a, "src/b": a, "dst/a": a, "dst/b": a})
			})
		})
	}
}

// A copy that failed for good can start again, on every version of the server,
// and a repeated request never makes a second copy.
func TestServerCopyFailedOnce(t *testing.T) {
	old, a := bytes.Repeat([]byte("old"), 100), bytes.Repeat([]byte("a"), 2000)
	copyFile := func(ctx context.Context, f fs.Fs) error { return operations.CopyFile(ctx, f, f, "dst/a", "src/a") }
	for _, way := range []struct {
		name  string
		run   func(ctx context.Context, s *wrapServer, f fs.Fs) error
		moved bool
	}{
		{"copy", func(ctx context.Context, _ *wrapServer, f fs.Fs) error { return copyFile(ctx, f) }, false},
		{"copy within a job", func(ctx context.Context, _ *wrapServer, f fs.Fs) error {
			_, _, err := jobs.NewJob(ctx, func(ctx context.Context, _ rc.Params) (rc.Params, error) {
				return nil, copyFile(ctx, f)
			}, rc.Params{})
			return err
		}, false},
		{"move", func(ctx context.Context, _ *wrapServer, f fs.Fs) error {
			f.Features().Disable("Move")
			return operations.MoveFile(ctx, f, f, "dst/a", "src/a")
		}, true},
		{"sync", func(ctx context.Context, s *wrapServer, _ fs.Fs) error {
			return fssync.Sync(ctx, s.plain(ctx, "dst", false), s.plain(ctx, "src", false), false)
		}, false},
	} {
		for server, name := range []string{"copy_failed", "stored 500", "no keys"} {
			t.Run(way.name+"/"+name, func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				fs.GetConfig(ctx).LowLevelRetries = 4
				s.server = copyServer(server)
				s.failCopy = func(n int) string { return map[int]string{1: "failed"}[n] }
				s.put("src/a", 2000, a)
				s.put("dst/extra", 1000, old)
				require.NoError(t, way.run(ctx, s, s.plain(ctx, "", false)))
				require.Empty(t, s.order, "the contents are not sent")
				require.Equal(t, 2, s.copyRuns)
				require.Equal(t, []int{3, 5, 2}[server], s.posts)
				want := map[string][]byte{"dst/a": a}
				if !way.moved {
					want["src/a"] = a
				}
				if way.name != "sync" {
					want["dst/extra"] = old
				}
				requireWrapped(ctx, t, s.plain(ctx, "", false), want)
			})
		}
	}
	pass := func(ctx context.Context, s *wrapServer) error {
		accounting.Stats(ctx).ResetErrors()
		return copyFile(ctx, s.plain(ctx, "", false))
	}
	t.Run("failed for good", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		s.failCopy = func(int) string { return "failed" }
		s.put("src/a", 2000, a)
		require.ErrorContains(t, pass(ctx, s), "copy_failed")
		require.Equal(t, 2, s.copyRuns, "one copy for each low level retry")
		require.Equal(t, 4, s.posts)
	})
	t.Run("another file after a lost answer", func(t *testing.T) {
		for name, other := range map[string]struct {
			time int64
			data []byte
		}{"size": {2000, old}, "contents": {2000, bytes.Repeat([]byte("b"), 2000)}, "time": {1000, a}} {
			ctx, s := wrapContext(t), newWrapServer(t)
			s.put("src/a", 2000, a)
			s.put("dst", 0, nil)
			s.conflictCode = "copy_conflict"
			s.copyPost = func(post int) int {
				if post != 1 {
					return 0
				}
				s.store(s.at("dst").Id, "a", time.Unix(other.time, 0), other.data)
				return http.StatusServiceUnavailable
			}
			require.ErrorContains(t, pass(ctx, s), "copy_conflict", name)
			if name != "time" { // which the next pass only corrects
				require.ErrorIs(t, pass(ctx, s), errAdmissionUnresolved, name)
			}
			require.Len(t, s.copies, 1, name)
			require.Empty(t, s.order, "it may be the file of someone else")
			requireWrapped(ctx, t, s.plain(ctx, "", false), map[string][]byte{"src/a": a, "dst/a": other.data})
		}
	})
	t.Run("lookup after a lost answer fails", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		s.copyPost = func(post int) int { return map[int]int{1: http.StatusServiceUnavailable}[post] }
		s.refuseLookup = func() bool { return s.posts == 2 }
		s.conflictCode = "copy_conflict"
		s.put("src/a", 2000, a)
		s.put("dst/a", 1000, old)
		require.ErrorIs(t, pass(ctx, s), fs.ErrorPermissionDenied)
		require.Len(t, s.copies, 1)
		require.Empty(t, s.order)
	})
	t.Run("damaged file with the same metadata", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		fs.GetConfig(ctx).IgnoreTimes = true
		s.put("src/a", 2000, a)
		s.put("dst/a", 2000, a)
		s.content[s.at("dst/a").Id] = make([]byte, len(a))
		require.NoError(t, pass(ctx, s))
		require.Len(t, s.order, 1, "the contents replace it")
		requireWrapped(ctx, t, s.plain(ctx, "", false), map[string][]byte{"src/a": a, "dst/a": a})
	})
	t.Run("wrapped", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		fs.GetConfig(ctx).LowLevelRetries = 4
		f := s.wrap(ctx, wrapCases()[0], false)
		_, err := operations.Copy(ctx, f, nil, "src/a", wrapSource(ctx, t, a))
		require.NoError(t, err)
		s.failCopy = func(n int) string { return map[int]string{1: "running"}[n] }
		s.copyPost = func(post int) int { return map[int]int{1: http.StatusServiceUnavailable}[post] }
		require.NoError(t, operations.CopyFile(ctx, f, f, "dst/a", "src/a"))
		require.Equal(t, 2, s.posts, "no wait, the contents are sent")
		requireWrapped(ctx, t, f, map[string][]byte{"src/a": a, "dst/a": a})
	})
	t.Run("no more requests after a wait", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		fs.GetConfig(ctx).LowLevelRetries = 4
		s.failCopy = func(int) string { return "running, first answer lost" }
		s.copyPost = func(post int) int { return map[bool]int{true: http.StatusServiceUnavailable}[post > 2] }
		s.put("src/a", 2000, a)
		require.Error(t, pass(ctx, s))
		require.Equal(t, 4, s.posts)
	})
	t.Run("others do not wait", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		fs.GetConfig(ctx).LowLevelRetries = 5
		s.failCopy = func(int) string { return "running, first answer lost" }
		f := s.plain(ctx, "", false)
		var copies sync.WaitGroup
		for i := range 4 {
			name := strconv.Itoa(i)
			s.put("src/"+name, 2000, a)
			copies.Go(func() { assert.Error(t, operations.CopyFile(ctx, f, f, "dst/"+name, "src/"+name)) })
		}
		time.Sleep(1500 * time.Millisecond) // all have failed twice
		start := time.Now()
		for range 20 {
			_, err := f.findObject(ctx, rootID, "src")
			require.NoError(t, err)
			time.Sleep(50 * time.Millisecond)
		}
		assert.Less(t, time.Since(start), 3*time.Second)
		copies.Wait()
		require.Equal(t, 20, s.posts)
	})
	t.Run("stored conflict with a file that is gone", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		s.put("src/a", 2000, a)
		s.put("dst/a", 1000, old)
		s.conflictCode = "copy_conflict"
		s.copyPost = func(post int) int {
			if post == 2 {
				s.at("dst/a").Status = "trashed"
			}
			return map[int]int{1: http.StatusServiceUnavailable}[post]
		}
		require.NoError(t, pass(ctx, s))
		require.Len(t, s.copies, 2)
		require.Empty(t, s.order)
		requireWrapped(ctx, t, s.plain(ctx, "", false), map[string][]byte{"src/a": a, "dst/a": a})
	})
	t.Run("answer of a finished copy lost", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		fs.GetConfig(ctx).LowLevelRetries = 4
		s.server = copyKeylessServer
		s.copyPost = func(post int) int { return map[int]int{1: http.StatusServiceUnavailable}[post] }
		s.put("src/a", 2000, a)
		require.NoError(t, pass(ctx, s))
		require.Equal(t, 2, s.posts, "no wait for a copy that is there")
		require.Empty(t, s.order)
		requireWrapped(ctx, t, s.plain(ctx, "", false), map[string][]byte{"src/a": a, "dst/a": a})
	})
	t.Run("first copy still running", func(t *testing.T) {
		for _, ends := range []bool{true, false} {
			ctx, s := wrapContext(t), newWrapServer(t)
			fs.GetConfig(ctx).LowLevelRetries = 3
			s.failCopy = func(n int) string { return map[int]string{1: "running"}[n] }
			s.copyPost = func(post int) int {
				if post == 3 && ends {
					clear(s.copies) // it ends while the client waits
				}
				return map[int]int{1: http.StatusServiceUnavailable}[post]
			}
			s.put("src/a", 2000, a)
			want := map[string][]byte{"src/a": a}
			if err := pass(ctx, s); ends {
				require.NoError(t, err)
				want["dst/a"] = a
			} else {
				require.ErrorIs(t, err, errAdmissionUnresolved, "nothing is there")
			}
			require.Len(t, s.copies, 1, "no second copy")
			require.Equal(t, 3, s.posts)
			requireWrapped(ctx, t, s.plain(ctx, "", false), want)
		}
	})
}

// The receipt of a finished copy says nothing about the name once the copy was
// moved or deleted, or once the source is another file.
func TestServerCopyRepeated(t *testing.T) {
	data, other := bytes.Repeat([]byte("a"), 2000), bytes.Repeat([]byte("b"), 2000)
	for _, tc := range []struct {
		name   string
		change func(s *wrapServer, dst *api.FileInfo)
		status int // of the next copy request
		want   map[string][]byte
	}{
		{"moved", func(_ *wrapServer, dst *api.FileInfo) { dst.Name = "moved" }, 0,
			map[string][]byte{"src/a": data, "dst/moved": data, "dst/a": data}},
		{"deleted", func(_ *wrapServer, dst *api.FileInfo) { dst.Status = "trashed" }, 0,
			map[string][]byte{"src/a": data, "dst/a": data}},
		{"new source with the same metadata", func(s *wrapServer, dst *api.FileInfo) {
			dst.Status = "trashed"
			s.store(s.at("src/a").ParentId, "a", time.Unix(2000, 0), other)
		}, 0, map[string][]byte{"src/a": other, "dst/a": other}},
		{"no answer", func(_ *wrapServer, dst *api.FileInfo) { dst.Name = "moved" }, http.StatusServiceUnavailable,
			map[string][]byte{"src/a": data, "dst/moved": data}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			s.put("src/a", 2000, data)
			f := s.plain(ctx, "", false)
			require.NoError(t, operations.CopyFile(ctx, f, f, "dst/a", "src/a"))
			s.mu.Lock()
			tc.change(s, s.at("dst/a"))
			s.copyPost = func(int) int { return tc.status }
			s.mu.Unlock()
			src, err := s.plain(ctx, "", false).NewObject(ctx, "src/a")
			require.NoError(t, err)
			_, err = f.Copy(ctx, src, "dst/a")
			if tc.status == 0 {
				require.NoError(t, err)
				require.Len(t, s.copies, 2)
			} else {
				require.Error(t, err)
				require.Len(t, s.copies, 1, "a new key only after an answer")
			}
			requireWrapped(ctx, t, s.plain(ctx, "", false), tc.want)
		})
	}
}

// A lost create changes no file, so the next pass repeats it with the same key.
func TestRetryPassLostCreate(t *testing.T) {
	old, a, b, c := bytes.Repeat([]byte("old"), 100), bytes.Repeat([]byte("a"), 2000), bytes.Repeat([]byte("b"), 3000), bytes.Repeat([]byte("c"), 4000)
	for _, tc := range []struct {
		name    string
		lose    func(s *wrapServer, down *bool)
		changed bool
	}{
		{"server down", func(s *wrapServer, down *bool) {
			s.refuse = func(name string) int {
				if *down && name == "b" {
					return http.StatusServiceUnavailable
				}
				return 0
			}
		}, false},
		{"answer lost", func(s *wrapServer, down *bool) {
			s.loseNew = func(name string) bool { return *down && name == "b" }
		}, false},
		{"answer lost and the source changes", func(s *wrapServer, down *bool) {
			s.loseNew = func(name string) bool { return *down && name == "b" }
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				_, write, src := retrySource(ctx, t)
				write("a", 2000, a)
				write("b", 2000, b)
				write("c", 2000, c)
				s.put("dst/b", 1000, old)
				s.put("dst/extra", 1000, old)
				down := true
				tc.lose(s, &down)
				dst := s.plain(ctx, "dst", guarded)
				require.Error(t, retryPass(ctx, dst, src))
				requireWrapped(ctx, t, dst, map[string][]byte{"a": a, "b": old, "c": c, "extra": old})
				s.mu.Lock()
				down = false
				s.mu.Unlock()
				want, sessions := b, 3
				if tc.changed {
					write("b", 3000, a)
					want, sessions = a, 4
				}
				require.NoError(t, retryPass(ctx, dst, src))
				require.Len(t, s.order, sessions, "the same key gives the same session")
				requireWrapped(ctx, t, dst, map[string][]byte{"a": a, "b": want, "c": c})
			})
		})
	}
}

// After a lost answer no pass may write to the name again: another client can
// have changed the file since.
func TestRetryPassUnknownOutcome(t *testing.T) {
	old, b, foreign := bytes.Repeat([]byte("old"), 100), bytes.Repeat([]byte("b"), 3000), bytes.Repeat([]byte("foreign"), 100)
	for _, name := range []string{"completion", "completion of an open session", "expired session", "server copy"} {
		t.Run(name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				var src fs.Fs
				first := old
				if name == "server copy" {
					first = b
					s.put("src/b", 2000, b)
					src = s.plain(ctx, "src", guarded)
					s.copyPost = func(int) int { return http.StatusServiceUnavailable }
				} else {
					var write func(string, int64, []byte)
					_, write, src = retrySource(ctx, t)
					write("b", 2000, b)
					s.put("dst/b", 1000, old)
				}
				switch name {
				case "completion":
					first = b
					s.loseDone = func(int) bool { return true }
				case "completion of an open session":
					s.dropDone = func(int) bool { return true }
				case "expired session":
					s.failPart = func(int, int) bool { return true }
				}
				s.put("dst/extra", 1000, old)
				dst := s.plain(ctx, "dst", guarded)
				err := retryPass(ctx, dst, src)
				require.Error(t, err)
				require.Equal(t, name != "expired session", fs.IsUploadAdmissionError(err))
				requireWrapped(ctx, t, dst, map[string][]byte{"b": first, "extra": old})
				s.put("dst/b", 1500, foreign)
				s.mu.Lock()
				s.loseDone, s.copyPost, s.dropDone, s.failPart = nil, nil, nil, nil
				for _, session := range s.sessions {
					if name == "expired session" {
						session.ExpiresAt = time.Now().Add(-time.Second)
					}
				}
				sessions, posts, dones := len(s.order), s.posts, s.dones
				s.mu.Unlock()
				for range 2 {
					require.True(t, fs.IsUploadAdmissionError(retryPass(ctx, dst, src)))
				}
				require.Len(t, s.order, sessions)
				require.Equal(t, posts, s.posts)
				require.Equal(t, dones, s.dones)
				requireWrapped(ctx, t, dst, map[string][]byte{"b": foreign, "extra": old})
			})
		})
	}
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// A stream that fails must not delete the session that another stream uses.
func TestAbortKeepsSharedSession(t *testing.T) {
	ctx, s := wrapContext(t), newWrapServer(t)
	f := s.plain(ctx, "", false)
	src := object.NewStaticObjectInfo("file", time.Unix(2000, 0), -1, true, nil, nil)
	data := bytes.Repeat([]byte("a"), 3000)
	reading, failed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(failed)
		_, err := f.PutStream(ctx, readerFunc(func([]byte) (int, error) {
			<-reading
			return 0, errors.New("broken source")
		}), src)
		assert.ErrorContains(t, err, "broken source")
	}()
	var once sync.Once
	body := bytes.NewReader(data)
	_, err := f.PutStream(ctx, readerFunc(func(p []byte) (int, error) {
		once.Do(func() { close(reading); <-failed })
		return body.Read(p)
	}), src)
	require.NoError(t, err)
	require.Len(t, s.order, 1, "both streams used one session")
	requireWrapped(ctx, t, f, map[string][]byte{"file": data})
}

// Two streams with the same size and time share one request while both run.
func TestConcurrentStreamsSameName(t *testing.T) {
	data := func(text string) []byte { return bytes.Repeat([]byte(text), 60000) }
	for _, tc := range []struct {
		name        string
		contents    [2][]byte
		waitForDone bool // the second stream reads the session after the first one finished
	}{
		{"same contents", [2][]byte{data("a"), data("a")}, true},
		{"other contents", [2][]byte{data("a"), data("b")}, true},
		{"same contents, any order", [2][]byte{data("a"), data("a")}, false},
		{"other contents, any order", [2][]byte{data("a"), data("b")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				f := s.plain(ctx, "", guarded)
				ended := make(chan struct{})
				var once sync.Once
				if tc.waitForDone {
					s.onGet = func(int) {
						select {
						case <-ended:
						case <-time.After(300 * time.Millisecond): // a guarded stream reads its own session
						}
					}
				}
				var errs [2]error
				var wg sync.WaitGroup
				for i := range errs {
					wg.Go(func() {
						_, errs[i] = operations.Rcat(ctx, f, "file", io.NopCloser(bytes.NewReader(tc.contents[i])), time.Unix(2000, 0), nil)
						once.Do(func() { close(ended) })
					})
				}
				wg.Wait()
				require.False(t, errs[0] != nil && errs[1] != nil, "%v", errors.Join(errs[:]...))
				o, err := f.NewObject(ctx, "file")
				require.NoError(t, err)
				s.mu.Lock()
				var active int
				published := map[string]bool{}
				for id, file := range s.files {
					published[string(s.content[id])] = true
					if file.Status == "active" {
						active++
					}
				}
				current := s.content[o.(*Object).id]
				s.mu.Unlock()
				require.Equal(t, 1, active)
				intact := false
				for i, err := range errs {
					if err == nil {
						require.True(t, published[string(tc.contents[i])], "stream %d reported success but was never stored", i)
						intact = intact || bytes.Equal(current, tc.contents[i])
					}
				}
				require.True(t, intact, "the file is not one of the streams that reported success")
				_, err = operations.Rcat(ctx, f, "file", io.NopCloser(bytes.NewReader(data("c"))), time.Unix(3000, 0), nil)
				require.NoError(t, err, "the name is free again")
				scope, err := admissionScopeForContext(ctx)
				require.NoError(t, err)
				commandAdmissions.Lock()
				kept := len(scope.entries) + len(scope.live)
				commandAdmissions.Unlock()
				require.Zero(t, kept)
				requireWrapped(ctx, t, f, map[string][]byte{"file": data("c")})
			})
		})
	}
}

// heldSync is a sync whose first pass loses the completion of d/b. It returns
// with a healthy server and another client's version of d/b.
func heldSync(t *testing.T, guarded bool, setup func(ctx context.Context, dir string)) (ctx context.Context, s *wrapServer, dir string, dst, src fs.Fs) {
	ctx, s = wrapContext(t), newWrapServer(t)
	dir, _, src = retrySource(ctx, t)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "d"), 0o700))
	heldWrite(t, dir, "d/b", 2000, "held")
	s.put("dst/extra", 1000, []byte("extra"))
	s.put("dst/d", 0, nil)
	s.put("dst/e", 0, nil)
	s.loseDone = func(int) bool { return true }
	if setup != nil {
		setup(ctx, dir)
	}
	dst = s.plain(ctx, "dst", guarded)
	err := retryPass(ctx, dst, src)
	require.True(t, fs.IsUploadAdmissionError(err), "%v", err)
	s.put("dst/d/b", 1500, []byte("foreign"))
	s.mu.Lock()
	s.loseDone = nil
	s.mu.Unlock()
	return ctx, s, dir, dst, src
}

func heldWrite(t *testing.T, dir, name string, modTime int64, data string) {
	t.Helper()
	name = filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(name, []byte(data), 0o600))
	require.NoError(t, os.Chtimes(name, time.Unix(modTime, 0), time.Unix(modTime, 0)))
}

func text(files map[string]string) map[string][]byte {
	data := map[string][]byte{}
	for name, body := range files {
		data[name] = []byte(body)
	}
	return data
}

// A file with an unknown outcome blocks only itself.
func TestHeldFileBlocksOnlyItself(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(ctx context.Context)
	}{
		{"default", func(context.Context) {}},
		{"fast-list", func(ctx context.Context) { fs.GetConfig(ctx).UseListR = true }},
		{"no-traverse", func(ctx context.Context) {
			ci := fs.GetConfig(ctx)
			ci.NoTraverse, ci.DeleteMode = true, fs.DeleteModeOff // a deletion needs the traversal
		}},
		{"check-first", func(ctx context.Context) { fs.GetConfig(ctx).CheckFirst = true }},
		{"track-renames", func(ctx context.Context) {
			ci := fs.GetConfig(ctx)
			ci.TrackRenames, ci.TrackRenamesStrategy, ci.DeleteMode = true, "size", fs.DeleteModeAfter
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s, dir, dst, src := heldSync(t, guarded, func(ctx context.Context, _ string) { tc.set(ctx) })
				heldWrite(t, dir, "d/sibling", 2000, "sibling file")
				heldWrite(t, dir, "new", 2000, "new")
				require.NoError(t, os.Mkdir(filepath.Join(dir, "e"), 0o700))
				heldWrite(t, dir, "e/file", 2000, "in another folder")
				logs := &b4LogCapture{}
				previous := slog.Default().Handler()
				fs.SetLogger(logs)
				defer fs.SetLogger(previous)
				for range 2 {
					err := retryPass(ctx, dst, src)
					require.True(t, fs.IsUploadAdmissionError(err), "%v", err)
					require.NotZero(t, accounting.Stats(ctx).GetErrors())
				}
				named := 0
				for _, r := range logs.records {
					r.Attrs(func(a slog.Attr) bool {
						if a.Key == "object" && a.Value.String() == "d/b" && strings.Contains(r.Message, "run the command again") {
							named++
						}
						return true
					})
				}
				require.Equal(t, 2, named, "each pass names the file and says what to do")
				requireWrapped(ctx, t, s.plain(ctx, "dst", guarded), text(map[string]string{
					"d/b": "foreign", "d/sibling": "sibling file", "new": "new", "e/file": "in another folder", "extra": "extra"}))
				// A new command has no unknown outcome.
				fs.GetConfig(ctx).CommandRunID = fs.NewCommandRunID()
				require.NoError(t, retryPass(ctx, s.plain(ctx, "dst", guarded), src))
			})
		})
	}
}

// Deletions that do not wait for the end of the transfers would run before the
// held file is found, so such a pass does nothing.
func TestHeldFileStopsEarlyDeletion(t *testing.T) {
	for _, mode := range []fs.DeleteMode{fs.DeleteModeBefore, fs.DeleteModeDuring} {
		t.Run(strconv.Itoa(int(mode)), func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s, dir, dst, src := heldSync(t, guarded, nil)
				heldWrite(t, dir, "new", 2000, "new")
				fs.GetConfig(ctx).DeleteMode = mode
				err := retryPass(ctx, dst, src)
				require.True(t, fs.IsUploadAdmissionError(err))
				requireNamesHeld(t, s, err, false)
				requireWrapped(ctx, t, s.plain(ctx, "dst", guarded), text(map[string]string{"d/b": "foreign", "extra": "extra"}))
			})
		})
	}
}

// requireNamesHeld checks that err names dst/d/b and says what to do, without ids.
func requireNamesHeld(t *testing.T, s *wrapServer, err error, move bool) {
	t.Helper()
	require.ErrorContains(t, err, "dst/d/b: ")
	requireAdvice(t, err.Error(), move)
	require.NotContains(t, err.Error(), s.url)
	require.NotContains(t, err.Error(), s.key)
	for id, session := range s.sessions {
		require.NotContains(t, err.Error(), id)
		require.NotContains(t, err.Error(), session.key)
	}
}

// requireAdvice checks what message says about the next command. A new move has
// no unknown outcome, so it deletes the source if a wrong file looks equal.
func requireAdvice(t *testing.T, message string, move bool) {
	t.Helper()
	require.Equal(t, !move, strings.Contains(message, "at the destination, then run the command again"), message)
	require.Equal(t, move, strings.Contains(message, "at the destination before a new move: it deletes the source file if the destination file looks equal in size and time (or is newer, with --update)"), message)
}

// captureLogs returns the messages of the errors that are logged.
func captureLogs(t *testing.T) func() []string {
	logs := &b4LogCapture{}
	previous := slog.Default().Handler()
	fs.SetLogger(logs)
	t.Cleanup(func() { fs.SetLogger(previous) })
	return func() (messages []string) {
		logs.mu.Lock()
		defer logs.mu.Unlock()
		for _, r := range logs.records {
			if r.Level >= slog.LevelError {
				messages = append(messages, r.Message)
			}
		}
		return messages
	}
}

func TestRefusalNamesHeldFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, s *wrapServer, root *Fs, dst, src fs.Fs) error
	}{
		{"move folder", func(ctx context.Context, s *wrapServer, root *Fs, _, _ fs.Fs) error {
			return fssync.MoveDir(ctx, s.plain(ctx, "elsewhere", root.opt.GuardedUpload), s.plain(ctx, "dst", root.opt.GuardedUpload), false, false)
		}},
		{"move onto folder", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			return root.DirMove(ctx, root, "dst/e", "dst/d")
		}},
		{"purge", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			return operations.Purge(ctx, root, "dst")
		}},
		{"rmdir", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			return root.Rmdir(ctx, "dst/d")
		}},
		{"mkdir", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			return root.Mkdir(ctx, "dst/d")
		}},
		{"new folder", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			_, err := root.CreateDir(ctx, rootID, "dst")
			return err
		}},
		{"delete", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			o, err := root.NewObject(ctx, "dst/d/b")
			require.NoError(t, err)
			return operations.DeleteFile(ctx, o)
		}},
		{"move away", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			return operations.MoveFile(ctx, root, root, "elsewhere", "dst/d/b")
		}},
		{"move onto file", func(ctx context.Context, _ *wrapServer, root *Fs, _, _ fs.Fs) error {
			return operations.MoveFile(ctx, root, root, "dst/d/b", "dst/extra")
		}},
		{"copy file", func(ctx context.Context, _ *wrapServer, _ *Fs, dst, src fs.Fs) error {
			return operations.CopyFile(ctx, dst, src, "d/b", "d/b")
		}},
		{"copy file after a change of the source", func(ctx context.Context, _ *wrapServer, _ *Fs, dst, src fs.Fs) error {
			require.NoError(t, os.WriteFile(filepath.Join(src.Root(), "d/b"), []byte("changed"), 0o600))
			return operations.CopyFile(ctx, dst, src, "d/b", "d/b")
		}},
		{"discovery", func(ctx context.Context, _ *wrapServer, _ *Fs, dst, src fs.Fs) error {
			remote := "d/b"
			_, err := dst.NewObject(fs.WithUploadAdmissionDiscovery(ctx, src, &remote), remote)
			return err
		}},
		{"upload", func(ctx context.Context, _ *wrapServer, _ *Fs, dst, src fs.Fs) error {
			o, err := src.NewObject(ctx, "d/b")
			require.NoError(t, err)
			ctx = fs.WithUploadAdmissionIntent(ctx, fs.UploadAdmissionIntent{Source: o, Destination: dst, DestinationRemote: "d/b"})
			_, err = dst.Put(ctx, strings.NewReader("foreign"), object.NewStaticObjectInfo("d/b", time.Unix(3000, 0), 7, true, nil, nil))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s, _, dst, src := heldSync(t, guarded, nil)
				move := slices.Contains([]string{"move folder", "move away", "move onto file"}, tc.name)
				requireNamesHeld(t, s, tc.run(ctx, s, s.plain(ctx, "", guarded), dst, src), move)
				requireWrapped(ctx, t, s.plain(ctx, "", guarded), text(map[string]string{"dst/d/b": "foreign", "dst/extra": "extra"}))
			})
		})
	}
}

// The server refuses a file that another client changed during the upload. That
// outcome is known, unless an earlier answer to the same request was lost.
func TestRefusalNamesChangedDestination(t *testing.T) {
	const foreign, known, unknown = "foreign", "refused because the destination changed", "is unknown"
	runs := map[string]func(ctx context.Context, dst, src fs.Fs) error{
		"sync": retryPass,
		"copy file": func(ctx context.Context, dst, src fs.Fs) error {
			return operations.CopyFile(ctx, dst, src, "d/b", "d/b")
		},
		"move": func(ctx context.Context, dst, src fs.Fs) error { return fssync.MoveDir(ctx, dst, src, false, false) },
		"move file": func(ctx context.Context, dst, src fs.Fs) error {
			return operations.MoveFile(ctx, dst, src, "d/b", "d/b")
		},
		"rcat": func(ctx context.Context, dst, _ fs.Fs) error {
			_, err := operations.Rcat(ctx, dst, "d/b", io.NopCloser(strings.NewReader("own")), time.Unix(2000, 0), nil)
			return err
		},
	}
	for name, run := range runs {
		for _, lost := range []bool{false, true} {
			t.Run(name+" lost="+strconv.FormatBool(lost), func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				fs.GetConfig(ctx).LowLevelRetries = 3
				dir, _, src := retrySource(ctx, t)
				require.NoError(t, os.Mkdir(filepath.Join(dir, "d"), 0o700))
				heldWrite(t, dir, "d/b", 2000, "own")
				s.put("dst/d", 0, nil)
				change := func() { s.store(s.at("dst/d").Id, "b", time.Unix(1000, 0), []byte(foreign)) }
				if lost {
					s.dropDone = func(int) bool {
						if s.dones == 1 {
							change()
						}
						return s.dones == 1
					}
				} else {
					s.failPart = func(int, int) bool {
						change()
						return false
					}
				}
				word, other := known, unknown
				if lost {
					word, other = unknown, known
				}
				dst, move := s.plain(ctx, "dst", true), strings.HasPrefix(name, "move")
				logged := captureLogs(t)
				for pass := range 2 {
					if pass == 1 && name == "rcat" {
						break // a new stream has other bytes
					}
					accounting.Stats(ctx).ResetErrors()
					err := run(ctx, dst, src)
					requireNamesHeld(t, s, err, move)
					require.ErrorContains(t, err, word)
					require.NotContains(t, err.Error(), other)
					require.Equal(t, 1, strings.Count(err.Error(), "dst/d/b: "), err.Error())
					if pass == 0 {
						require.ErrorIs(t, err, errUploadDestinationChanged)
						require.ErrorIs(t, err, fs.ErrGuardedConflict)
					}
					requireWrapped(ctx, t, s.plain(ctx, "", true), map[string][]byte{"dst/d/b": []byte(foreign)})
					data, err := os.ReadFile(filepath.Join(dir, "d", "b"))
					require.NoError(t, err)
					require.Equal(t, "own", string(data))
				}
				require.Equal(t, 1, map[bool]int{false: s.dones, true: s.dones - 1}[lost], "completions that were refused")
				for _, message := range logged() {
					require.NotContains(t, message, other)
					if strings.Contains(message, "refused") {
						require.Contains(t, message, "check the file or its folder at the destination")
					}
					if strings.Contains(message, "destination") {
						requireAdvice(t, message, move)
					}
				}
			})
		}
	}
}

// A refusal says nothing about a completion that was sent before or after it.
func TestRefusalAndLostCompletion(t *testing.T) {
	const known, unknown = "refused because the destination changed", "is unknown"
	ctx, s := wrapContext(t), newWrapServer(t)
	dir, _, src := retrySource(ctx, t)
	heldWrite(t, dir, "b", 2000, "own")
	s.put("dst", 0, nil)
	dst := s.plain(ctx, "dst", true)
	o, err := src.NewObject(ctx, "b")
	require.NoError(t, err)
	ctx = fs.WithUploadAdmissionIntent(ctx, fs.UploadAdmissionIntent{Source: o, Destination: dst, DestinationRemote: "b"})
	put := func(state string, lost bool) error {
		s.mu.Lock()
		s.sessions[s.order[0]].State = state
		s.dropDone = func(int) bool { return lost }
		s.mu.Unlock()
		_, err := dst.Put(ctx, strings.NewReader("own"), o)
		require.Error(t, err)
		return err
	}
	s.failPart = func(int, int) bool { return true }
	_, err = dst.Put(ctx, strings.NewReader("own"), o)
	require.Error(t, err)
	s.failPart = nil
	require.ErrorContains(t, put("changed", false), known)
	require.ErrorContains(t, dst.Mkdir(ctx, "b"), known)
	require.NotContains(t, put("open", true).Error(), known)
	require.ErrorContains(t, dst.Mkdir(ctx, "b"), unknown)
	require.ErrorContains(t, put("changed", false), unknown)
	s.put("dst/b", 1000, []byte("foreign"))
	require.ErrorContains(t, put("open", false), unknown)
	require.Len(t, s.order, 1)
	requireWrapped(ctx, t, s.plain(t.Context(), "dst", true), map[string][]byte{"b": []byte("foreign")})
}

func TestRefusalNamesLostCreate(t *testing.T) {
	ctx, s := wrapContext(t), newWrapServer(t)
	dir, _, src := retrySource(ctx, t)
	heldWrite(t, dir, "b", 2000, "own")
	s.put("dst", 0, nil)
	s.loseNew = func(string) bool { return true }
	root := s.plain(ctx, "", false)
	require.Error(t, operations.CopyFile(ctx, root, src, "dst/b", "b"))
	require.ErrorContains(t, root.Mkdir(ctx, "dst"), "dst/b: ")
	requireWrapped(ctx, t, root, map[string][]byte{})
}

func TestHeldErrorHidesIDs(t *testing.T) {
	err := (&uploadAdmission{effectiveTarget: "dst/b"}).held(t.Context(), &url.Error{Op: "Get", URL: "http://host/uploads/secret-id", Err: io.ErrUnexpectedEOF})
	require.ErrorContains(t, err, "dst/b: ")
	require.ErrorContains(t, err, "unexpected EOF")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotContains(t, err.Error(), "secret-id")
	require.NoError(t, (&uploadAdmission{}).held(t.Context(), nil))
}

// Another attempt can change the target while a refusal is written.
func TestHeldErrorReadsTargetUnderLock(t *testing.T) {
	entry, done := &uploadAdmission{effectiveTarget: "dst/b"}, make(chan struct{})
	go func() {
		defer close(done)
		entry.mu.Lock()
		entry.effectiveTarget = "dst/B"
		entry.mu.Unlock()
	}()
	require.ErrorContains(t, entry.held(t.Context(), errAdmissionUnresolved), "dst/")
	<-done
}

// Without its source the held name is an extra file at the destination.
func TestHeldFileIsNotDeletedOrMoved(t *testing.T) {
	for _, name := range []string{"delete", "backup-dir", "track-renames"} {
		t.Run(name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s, dir, dst, src := heldSync(t, guarded, nil)
				ci := fs.GetConfig(ctx)
				want := map[string]string{"dst/d/b": "foreign"}
				require.NoError(t, os.Remove(filepath.Join(dir, "d/b")))
				switch name {
				case "backup-dir":
					remote := "backup" + s.key + ":backup"
					cache.Put(remote, s.plain(ctx, "backup", guarded))
					ci.BackupDir = remote
					want["backup/extra"] = "extra"
				case "track-renames":
					ci.TrackRenames, ci.TrackRenamesStrategy = true, "size"
					heldWrite(t, dir, "renamed", 2000, "FOREIGN")
					want["dst/renamed"] = "FOREIGN"
					want["dst/extra"] = "extra" // the refused rename counts as an error
				}
				require.Error(t, retryPass(ctx, dst, src))
				requireWrapped(ctx, t, s.plain(ctx, "", guarded), text(want))
			})
		})
	}
	eachGuard(t, func(t *testing.T, guarded bool) {
		ctx, s, _, _, _ := heldSync(t, guarded, nil)
		root := s.plain(ctx, "", guarded)
		o, err := root.NewObject(ctx, "dst/d/b")
		require.NoError(t, err)
		require.True(t, fs.IsUploadAdmissionError(o.Remove(ctx)))
		_, err = root.Move(ctx, o, "elsewhere")
		require.True(t, fs.IsUploadAdmissionError(err))
		require.True(t, fs.IsUploadAdmissionError(root.DirMove(ctx, root, "dst/d", "elsewhere")))
		require.True(t, fs.IsUploadAdmissionError(root.Purge(ctx, "dst/d")))
		requireWrapped(ctx, t, root, text(map[string]string{"dst/d/b": "foreign", "dst/extra": "extra"}))
	})
}

// A held file that another client deleted is not sent again.
func TestHeldFileStaysDeleted(t *testing.T) {
	eachGuard(t, func(t *testing.T, guarded bool) {
		ctx, s, dir, dst, src := heldSync(t, guarded, nil)
		heldWrite(t, dir, "new", 2000, "new")
		s.mu.Lock()
		s.at("dst/d/b").Status = "trashed"
		s.mu.Unlock()
		countError := fs.CountError
		fs.CountError = func(ctx context.Context, err error) error { return accounting.Stats(ctx).Error(err) }
		defer func() { fs.CountError = countError }()
		require.True(t, fs.IsUploadAdmissionError(retryPass(ctx, dst, src)))
		require.NotZero(t, accounting.Stats(ctx).GetErrors())
		requireWrapped(ctx, t, s.plain(ctx, "dst", guarded), text(map[string]string{"new": "new", "extra": "extra"}))
	})
}

// A mount is one long command, so a user must be able to delete a file whose
// streamed upload has an unknown outcome. A job that ended proves nothing.
func TestHeldStreamCanBeDeleted(t *testing.T) {
	eachGuard(t, func(t *testing.T, guarded bool) {
		ctx, s := wrapContext(t), newWrapServer(t)
		s.loseDone = func(int) bool { return true }
		f := s.plain(ctx, "", guarded)
		_, err := operations.Rcat(ctx, f, "file", io.NopCloser(strings.NewReader("stream")), time.Unix(2000, 0), nil)
		require.Error(t, err)
		o, err := f.NewObject(ctx, "file")
		require.NoError(t, err)
		var ended context.Context
		_, _, err = jobs.NewJob(context.Background(), func(ctx context.Context, _ rc.Params) (rc.Params, error) {
			ended = context.WithoutCancel(ctx)
			return nil, nil
		}, rc.Params{})
		require.NoError(t, err)
		require.True(t, fs.IsUploadAdmissionError(o.Remove(ended)))
		require.NoError(t, o.Remove(ctx))
		requireWrapped(ctx, t, f, map[string][]byte{})
	})
}

// Equal size and time do not prove that the destination is the source if this
// command tried to upload the name and did not finish.
func TestMoveVerifiesUnfinishedUpload(t *testing.T) {
	const own, foreign, newer = "own bytes", "strangers", "new bytes"
	lost := func(s *wrapServer) { s.loseNew = func(string) bool { return true } }
	part := func(s *wrapServer) { s.failPart = func(int, int) bool { return true } }
	kept := map[string]string{"dst/b": foreign}
	sent := map[string]string{"dst/b": own}
	for _, tc := range []struct {
		name    string
		fail    func(s *wrapServer)
		set     func(ci *fs.ConfigInfo, s *wrapServer)
		changed bool              // the source changes between the passes
		modTime int64             // of the foreign file
		want    map[string]string // guard off
		guarded map[string]string // guard on: the destination of a session is frozen
	}{
		{"lost create", lost, nil, false, 2000, sent, kept},
		{"failed part", part, nil, false, 2000, sent, kept},
		{"upload refused", func(s *wrapServer) { s.refuse = func(string) int { return http.StatusForbidden } }, nil, false, 2000, sent, sent},
		{"failed part and the source changes", part, nil, true, 3000, map[string]string{"dst/b": newer}, map[string]string{"dst/b": newer}},
		{"update", part, func(ci *fs.ConfigInfo, _ *wrapServer) { ci.UpdateOlder = true }, false, 2000, sent, kept},
		{"update and a newer file", part, func(ci *fs.ConfigInfo, _ *wrapServer) { ci.UpdateOlder = true }, false, 5000, kept, kept},
		{"ignore-existing", part, func(ci *fs.ConfigInfo, _ *wrapServer) { ci.IgnoreExisting = true }, false, 2000, kept, kept},
		{"check-first with order-by", part, func(ci *fs.ConfigInfo, _ *wrapServer) { ci.CheckFirst, ci.OrderBy = true, "name" }, false, 2000, sent, kept},
		{"copy-dest", part, func(ci *fs.ConfigInfo, s *wrapServer) {
			remote := "other" + s.key + ":other"
			cache.Put(remote, s.plain(s.t.Context(), "other", false))
			ci.CopyDest = []string{remote}
		}, false, 2000, map[string]string{"dst/b": own, "other/b": foreign}, map[string]string{"dst/b": foreign, "other/b": foreign}},
	} {
		for _, file := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: " dir", true: " file"}[file], func(t *testing.T) {
				eachGuard(t, func(t *testing.T, guarded bool) {
					ctx, s := wrapContext(t), newWrapServer(t)
					dir, _, src := retrySource(ctx, t)
					heldWrite(t, dir, "b", 2000, own)
					s.put("dst", 0, nil)
					dst := s.plain(ctx, "dst", guarded)
					tc.fail(s)
					pass := func() error {
						accounting.Stats(ctx).ResetErrors()
						if file {
							return operations.MoveFile(ctx, dst, src, "b", "b")
						}
						return fssync.MoveDir(ctx, dst, src, false, false)
					}
					require.Error(t, pass())
					source := own
					if tc.changed {
						source = newer
						heldWrite(t, dir, "b", 3000, newer)
					}
					s.put("dst/b", tc.modTime, []byte(foreign))
					if tc.name == "copy-dest" {
						s.put("other/b", 2000, []byte(foreign))
					}
					if tc.set != nil {
						tc.set(fs.GetConfig(ctx), s)
					}
					s.mu.Lock()
					s.loseNew, s.failPart, s.refuse = nil, nil, nil
					s.mu.Unlock()
					want := tc.want
					if guarded {
						want = tc.guarded
					}
					moved, logged := want["dst/b"] == source, captureLogs(t)
					err := pass()
					requireWrapped(ctx, t, s.plain(ctx, "", guarded), text(want))
					data, readErr := os.ReadFile(filepath.Join(dir, "b"))
					if moved {
						require.NoError(t, err)
						require.ErrorIs(t, readErr, os.ErrNotExist)
						return
					}
					require.Equal(t, tc.name == "ignore-existing", err == nil, "%v", err)
					if err != nil {
						requireAdvice(t, err.Error(), true)
					}
					for _, message := range logged() {
						requireAdvice(t, message, true)
					}
					require.NoError(t, readErr)
					require.Equal(t, source, string(data))
					if tc.name == "update and a newer file" {
						require.ErrorIs(t, err, operations.ErrorNotVerified)
						require.ErrorContains(t, err, "b: not removing source file")
					}
				})
			})
		}
	}
}

// Without an unfinished upload, and for copy and sync, which delete no source,
// equal size and time are enough, at no cost.
func TestEqualFileIsNotVerified(t *testing.T) {
	for _, name := range []string{"move", "move file", "copy", "copy file", "sync"} {
		t.Run(name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				dir, _, src := retrySource(ctx, t)
				heldWrite(t, dir, "b", 2000, "own bytes")
				s.put("dst", 0, nil)
				dst := s.plain(ctx, "dst", guarded)
				if !strings.HasPrefix(name, "move") {
					s.failPart = func(int, int) bool { return true }
					require.Error(t, retryPass(ctx, dst, src))
				}
				s.put("dst/b", 2000, []byte("strangers"))
				s.mu.Lock()
				s.failPart, s.requests = nil, nil
				s.mu.Unlock()
				accounting.Stats(ctx).ResetErrors()
				switch name {
				case "move":
					require.NoError(t, fssync.MoveDir(ctx, dst, src, false, false))
				case "move file":
					require.NoError(t, operations.MoveFile(ctx, dst, src, "b", "b"))
				case "copy":
					require.NoError(t, fssync.CopyDir(ctx, dst, src, false))
				case "copy file":
					require.NoError(t, operations.CopyFile(ctx, dst, src, "b", "b"))
				case "sync":
					require.NoError(t, retryPass(ctx, dst, src))
				}
				s.mu.Lock()
				for _, request := range s.requests {
					require.Regexp(t, "^GET /api/v1/(files|uploads/[^/]+)$", request)
				}
				s.mu.Unlock()
				requireWrapped(ctx, t, dst, text(map[string]string{"b": "strangers"}))
			})
		})
	}
}

// The checks before a delete or move look at unfinished files only, however
// many files the command has transferred.
func TestFinishedFilesLeaveIndex(t *testing.T) {
	eachGuard(t, func(t *testing.T, guarded bool) {
		live := func(ctx context.Context) (targets []string) {
			scope, err := admissionScopeForContext(ctx)
			require.NoError(t, err)
			commandAdmissions.Lock()
			defer commandAdmissions.Unlock()
			for entry := range scope.live {
				targets = append(targets, entry.effectiveTarget)
			}
			return targets
		}
		ctx, s, dir, dst, src := heldSync(t, guarded, nil)
		s.mu.Lock()
		s.refuse = func(name string) int { return map[string]int{"refused": http.StatusForbidden}[name] }
		s.mu.Unlock()
		heldWrite(t, dir, "sent", 2000, "sent")
		heldWrite(t, dir, "refused", 2000, "refused")
		require.Error(t, retryPass(ctx, dst, src))
		require.NoError(t, operations.CopyFile(ctx, dst, dst, "copied", "sent"))
		require.Equal(t, []string{"dst/d/b"}, live(ctx))
		requireWrapped(ctx, t, dst, text(map[string]string{"d/b": "foreign", "extra": "extra", "sent": "sent", "copied": "sent"}))
	})
}

// finishedFiles registers n files that this command has transferred.
func finishedFiles(ctx context.Context, tb testing.TB, f *Fs, n int) {
	for i := range n {
		src := object.NewMemoryObject("d"+strconv.Itoa(i/1000)+"/file"+strconv.Itoa(i), time.Unix(2000, 0), nil)
		intent := fs.WithUploadAdmissionIntent(ctx, fs.UploadAdmissionIntent{Source: src, Destination: f, DestinationRemote: src.Remote()})
		admission, err := f.selectUploadAdmission(intent, "upload", src, src.Remote(), src.Remote(), [32]byte{})
		require.NoError(tb, err)
		require.NoError(tb, admission.FreezeRequest(ctx, api.UploadCreateRequest{Name: path.Base(src.Remote())}))
		admission.finish(true)
	}
}

// BenchmarkCheckHeld measures the check before each delete, rmdir and move.
func BenchmarkCheckHeld(b *testing.B) {
	for _, n := range []int{1000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			ctx, ci := fs.AddConfig(b.Context())
			ci.CommandRunID = fs.NewCommandRunID()
			f := &Fs{name: "bench", root: "dst"}
			_, err := admissionScopeForContext(ctx) // drops the entries of the last run
			require.NoError(b, err)
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			finishedFiles(ctx, b, f, n)
			runtime.GC()
			runtime.ReadMemStats(&after)
			for b.Loop() {
				require.NoError(b, f.checkHeld(ctx, "other/file", false))
				require.NoError(b, f.reconcileAdmissions(ctx, f, "other/file", "other/moved", false))
			}
			b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/float64(n), "B/file")
		})
	}
}
