package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newWriteBackVFS(t *testing.T, change ...func(opt *vfscommon.Options)) (*fstest.Run, *VFS) {
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(24 * time.Hour)
	opt.CachePollInterval = 0
	for _, fn := range change {
		fn(&opt)
	}
	return newTestVFSOpt(t, &opt)
}

func putRemote(t *testing.T, r *fstest.Run, name, contents string) {
	t.Helper()
	r.WriteObject(context.Background(), name, contents, time.Now().Add(-time.Hour))
}

func getRemote(t *testing.T, r *fstest.Run, name string) string {
	t.Helper()
	o, err := r.Fremote.NewObject(context.Background(), name)
	require.NoError(t, err)
	in, err := o.Open(context.Background())
	require.NoError(t, err)
	body, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	return string(body)
}

// uploadNow sends everything that is queued.
func uploadNow(t *testing.T, v *VFS) {
	t.Helper()
	for _, queued := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
		require.NoError(t, v.cache.QueueSetExpiry(queued.ID, time.Now(), 0))
	}
	waitForUploads(t, v)
}

func waitForUploads(t *testing.T, v *VFS) {
	t.Helper()
	require.Eventually(t, func() bool {
		s := v.cache.Stats()
		return s["uploadsQueued"].(int)+s["uploadsInProgress"].(int) == 0
	}, 10*time.Second, time.Millisecond)
}

// A handle on a file that was removed or replaced never changes or removes the
// new file of the same name, whatever the handle did before and does now.
func TestOldHandleLeavesNewFileAlone(t *testing.T) {
	const older, newer = "old content of the remote file", "NEW user data"
	replace := map[string]func(t *testing.T, r *fstest.Run, v *VFS){
		"renamed_from_cache": func(t *testing.T, r *fstest.Run, v *VFS) {
			writeString(t, v, "d/g", newer)
			require.NoError(t, v.Rename("d/g", "d/f"))
		},
		"renamed_on_remote": func(t *testing.T, r *fstest.Run, v *VFS) {
			require.NoError(t, v.Rename("d/r", "d/f"))
		},
		"removed_and_created": func(t *testing.T, r *fstest.Run, v *VFS) {
			require.NoError(t, v.Remove("d/f"))
			writeString(t, v, "d/f", newer)
		},
		"directory_removed": func(t *testing.T, r *fstest.Run, v *VFS) {
			node, err := v.Stat("d")
			require.NoError(t, err)
			require.NoError(t, node.RemoveAll())
			require.NoError(t, v.Mkdir("d", 0o700))
			writeString(t, v, "d/f", newer)
		},
		"deleted_by_another_client": func(t *testing.T, r *fstest.Run, v *VFS) {
			o, err := r.Fremote.NewObject(context.Background(), "d/f")
			require.NoError(t, err)
			require.NoError(t, o.Remove(context.Background()))
			v.FlushDirCache()
			writeString(t, v, "d/f", newer)
		},
		"removed_after_cleaning": func(t *testing.T, r *fstest.Run, v *VFS) {
			require.Eventually(t, func() bool {
				return v.cache.InUse("d/f") || !v.cache.Exists("d/f")
			}, 10*time.Second, time.Millisecond)
			require.NoError(t, v.Remove("d/f"))
			writeString(t, v, "d/f", newer)
		},
	}
	use := func(t *testing.T, h Handle, op string) {
		if op == "read" {
			buf := make([]byte, 100)
			if n, _ := h.ReadAt(buf, 0); n > 0 && strings.HasPrefix(string(buf[:n]), "NEW") {
				t.Error("the old handle read the new file")
			}
			return
		}
		_, _ = h.WriteAt([]byte("xx"), 1)
	}
	for how, act := range replace {
		for _, before := range []string{"nothing", "read", "write"} {
			for _, after := range []string{"nothing", "read", "write", "truncate"} {
				t.Run(how+"/"+before+"/"+after, func(t *testing.T) {
					if before == "write" && how == "deleted_by_another_client" {
						t.Skip("the changed file is still the file of this name")
					}
					r, v := newWriteBackVFS(t, func(opt *vfscommon.Options) {
						if how == "removed_after_cleaning" {
							opt.CachePollInterval, opt.CacheMaxAge = fs.Duration(time.Millisecond), 1
						}
					})
					putRemote(t, r, "d/f", older)
					putRemote(t, r, "d/r", newer)
					if how != "deleted_by_another_client" { // reading keeps the name listed
						_, err := v.ReadFile("d/f")
						require.NoError(t, err)
					}
					h, err := v.OpenFile("d/f", os.O_RDWR, 0)
					require.NoError(t, err)
					if before != "nothing" {
						use(t, h, before)
					}
					act(t, r, v)
					switch after {
					case "nothing":
					case "truncate":
						_ = h.Truncate(3)
					default:
						use(t, h, after)
					}
					_ = h.Close()

					got, err := v.ReadFile("d/f")
					require.NoError(t, err)
					assert.Equal(t, newer, string(got))
					opt := v.Opt
					opt.DirCacheTime++ // or New returns v again
					restarted := New(context.Background(), r.Fremote, &opt)
					got, err = restarted.ReadFile("d/f")
					assert.NoError(t, err)
					assert.Equal(t, newer, string(got), "after a restart")
					restarted.Shutdown()
					uploadNow(t, v)
					assert.Equal(t, newer, getRemote(t, r, "d/f"))
				})
			}
		}
	}
}

// A handle follows its own file when that is renamed over another one.
func TestHandleFollowsRename(t *testing.T) {
	for _, before := range []string{"nothing", "read", "write"} {
		t.Run(before, func(t *testing.T) {
			r, v := newWriteBackVFS(t)
			putRemote(t, r, "a/g", "0123456789")
			putRemote(t, r, "b/f", "old content of the target")
			target, err := v.OpenFile("b/f", os.O_RDONLY, 0)
			require.NoError(t, err)
			h, err := v.OpenFile("a/g", os.O_RDWR, 0)
			require.NoError(t, err)
			switch before {
			case "read":
				_, err = h.ReadAt(make([]byte, 3), 0)
			case "write":
				_, err = h.WriteAt([]byte("A"), 0)
			}
			require.NoError(t, err)
			require.NoError(t, v.Rename("a/g", "b/f"))
			_, err = h.WriteAt([]byte("B"), 1)
			require.NoError(t, err)
			_, _ = target.ReadAt(make([]byte, 5), 0)
			require.NoError(t, target.Close())
			require.NoError(t, h.Close())
			want := map[bool]string{false: "0B23456789", true: "AB23456789"}[before == "write"]
			got, err := v.ReadFile("b/f")
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
			_, err = v.Stat("a/f")
			assert.ErrorIs(t, err, ENOENT)
			_, err = v.Stat("a/g")
			assert.ErrorIs(t, err, ENOENT)
			uploadNow(t, v)
			assert.Equal(t, want, getRemote(t, r, "b/f"))
			_, err = r.Fremote.NewObject(context.Background(), "a/g")
			assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
		})
	}
}

// The first use of a handle after its file was removed does not list the name
// again.
func TestOldHandleDoesNotListName(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "f", "contents")
	h, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	used, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	unused, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	buf := make([]byte, 8)
	_, err = used.ReadAt(buf, 0)
	require.NoError(t, err)
	require.NoError(t, v.Remove("f"))
	clear(buf)
	_, err = h.ReadAt(buf, 0) // the data is still open
	require.NoError(t, err)
	assert.Equal(t, "contents", string(buf))
	require.NoError(t, h.Close())
	require.NoError(t, used.Close())
	clear(buf)
	_, err = unused.ReadAt(buf, 0) // as on a local disk
	require.NoError(t, err)
	assert.Equal(t, "contents", string(buf))
	require.NoError(t, unused.Close())
	infos, err := v.ReadDir("/")
	require.NoError(t, err)
	assert.Empty(t, infos)
}

// uploadingFs holds back the first upload until it is cancelled and tells
// moves whether an upload is running.
type uploadingFs struct {
	fs.Fs
	features fs.Features
	started  chan struct{}
	puts     atomic.Int32
	running  atomic.Int32
	moves    atomic.Int32 // moves of r while an upload was running
	moveErr  error
}

func newUploadingFs(inner fs.Fs, moveErr error) *uploadingFs {
	f := &uploadingFs{Fs: inner, features: *inner.Features(), started: make(chan struct{}), moveErr: moveErr}
	move := f.features.Move
	f.features.Move = func(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
		if src.Remote() == "r" { // an upload moves its partial file too
			f.moves.Add(f.running.Load())
			if f.moveErr != nil {
				return nil, f.moveErr
			}
		}
		return move(ctx, src, remote)
	}
	return f
}

func (f *uploadingFs) Features() *fs.Features { return &f.features }

func (f *uploadingFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	f.running.Add(1)
	defer f.running.Add(-1)
	if f.puts.Add(1) == 1 {
		close(f.started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.Fs.Put(ctx, in, src, options...)
}

// A file that was closed shortly before the shutdown does not write its metadata
// over that of a changed file after the remote is mounted again.
func TestShutdownEndsGracePeriods(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "f", "contents")
	_, err := v.ReadFile("f")
	require.NoError(t, err)
	meta := filepath.Join(v.cache.Stats()["pathMeta"].(string), "f")
	v.Shutdown()
	before, err := os.ReadFile(meta)
	require.NoError(t, err)
	time.Sleep(time.Duration(v.Opt.HandleCaching) + 500*time.Millisecond)
	after, err := os.ReadFile(meta)
	require.NoError(t, err)
	assert.Equal(t, string(before), string(after))
}

// A modification time that waits for the last writer goes with the old file. It
// does not reach the one which has the name by then.
func TestOldHandleLeavesModTimeAlone(t *testing.T) {
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "f", "contents")
	unused, err := v.OpenFile("f", os.O_RDWR, 0)
	require.NoError(t, err)
	node, err := v.Stat("f")
	require.NoError(t, err)
	require.NoError(t, node.SetModTime(time.Now().Add(-24*time.Hour)))
	require.NoError(t, v.Remove("f"))
	r.WriteObject(context.Background(), "f", "new contents", time.Now())
	require.NoError(t, unused.Close())
	o, err := r.Fremote.NewObject(context.Background(), "f")
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), o.ModTime(context.Background()), time.Hour)
}

// An upload of old changes is over before another file is moved onto the name
// on the remote, and goes on if that move fails.
func TestRenameOverRunningUpload(t *testing.T) {
	for _, moveErr := range []error{nil, errors.New("move failed")} {
		t.Run(fmt.Sprint(moveErr), func(t *testing.T) {
			r := fstest.NewRun(t)
			putRemote(t, r, "r", "moved file")
			f := newUploadingFs(r.Fremote, moveErr)
			opt := vfscommon.Opt
			opt.CacheMode = vfscommon.CacheModeFull
			opt.WriteBack = fs.Duration(10 * time.Millisecond)
			v := New(context.Background(), f, &opt)
			t.Cleanup(func() { cleanupVFS(t, v) })
			writeString(t, v, "f", "changes of the old file")
			<-f.started
			want := "moved file"
			if err := v.Rename("r", "f"); moveErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, moveErr)
				want = "changes of the old file"
			}
			assert.Zero(t, f.moves.Load(), "moved during the upload")
			require.Eventually(t, func() bool {
				s := v.cache.Stats()
				return s["uploadsQueued"].(int)+s["uploadsInProgress"].(int) == 0
			}, 10*time.Second, time.Millisecond)
			assert.Equal(t, want, getRemote(t, r, "f"))
			got, err := v.ReadFile("f")
			require.NoError(t, err)
			assert.Equal(t, want, string(got))
		})
	}
}

// slowEndFs keeps the first upload waiting after all data was sent.
type slowEndFs struct {
	*hookFs
	once          sync.Once
	sent, release chan struct{}
}

func (f *slowEndFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	o, err := f.hookFs.Put(ctx, in, src, options...)
	f.once.Do(func() { close(f.sent); <-f.release })
	return o, err
}

// A time which is set while the file is uploaded reaches the remote.
func TestSetModTimeDuringUpload(t *testing.T) {
	r := fstest.NewRun(t)
	putRemote(t, r, "f", "old")
	f := &slowEndFs{hookFs: newHookFs(r.Fremote), sent: make(chan struct{}), release: make(chan struct{})}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(10 * time.Millisecond)
	v := New(context.Background(), f, &opt)
	t.Cleanup(func() { cleanupVFS(t, v) })
	writeString(t, v, "f", "contents")
	<-f.sent
	node, err := v.Stat("f")
	require.NoError(t, err)
	require.NoError(t, node.SetModTime(t1))
	close(f.release)
	require.Eventually(t, func() bool {
		s := v.cache.Stats()
		return s["uploadsQueued"].(int)+s["uploadsInProgress"].(int) == 0
	}, 10*time.Second, time.Millisecond)
	assert.Equal(t, "contents", getRemote(t, r, "f"))
	o, err := r.Fremote.NewObject(context.Background(), "f")
	require.NoError(t, err)
	fstest.AssertTimeEqualWithPrecision(t, "f", t1, o.ModTime(context.Background()), r.Fremote.Precision())
}

// A file which is replaced on the remote while a handle has the old version
// open is read and changed in its new version by a new handle. The old handle
// keeps its version and can not write.
func TestFileReplacedOnRemoteWhileOpen(t *testing.T) {
	r, v := newWriteBackVFS(t)
	older, newer := strings.Repeat("A", 20), strings.Repeat("B", 26)
	putRemote(t, r, "f", older)
	read := func(h Handle) string {
		buf := make([]byte, 40)
		n, err := h.ReadAt(buf, 0)
		require.ErrorIs(t, err, io.EOF)
		return string(buf[:n])
	}
	h1, err := v.OpenFile("f", os.O_RDWR, 0)
	require.NoError(t, err)
	assert.Equal(t, older, read(h1))
	r.WriteObject(context.Background(), "f", newer, time.Now())
	require.NoError(t, v.root.readDir())

	h2, err := v.OpenFile("f", os.O_RDWR, 0)
	require.NoError(t, err)
	assert.Equal(t, newer, read(h2))
	_, err = h2.WriteAt([]byte("xx"), 0)
	require.NoError(t, err)
	_, err = h1.WriteAt([]byte("yy"), 0)
	require.Error(t, err)
	assert.Equal(t, older, read(h1))
	require.NoError(t, h2.Close())
	require.NoError(t, h1.Close())

	want := "xx" + newer[2:]
	got, err := v.ReadFile("f")
	require.NoError(t, err)
	assert.Equal(t, want, string(got))
	uploadNow(t, v)
	assert.Equal(t, want, getRemote(t, r, "f"))
}

// Another client replaces a file: a handle which is open to read keeps the old
// version, and the new one is a file of its own. All else keeps its node.
func TestReplacedOnRemoteWhileOpen(t *testing.T) {
	const older, newer = "old content of the remote file", "NEW user data"
	for _, mode := range []vfscommon.CacheMode{vfscommon.CacheModeOff, vfscommon.CacheModeFull} {
		for _, how := range []string{"read", "pending", "closed", "same", "writer", "unsent"} {
			t.Run(mode.String()+"/"+how, func(t *testing.T) {
				if mode == vfscommon.CacheModeOff && (how == "writer" || how == "unsent") {
					t.Skip("needs the cache")
				}
				r, v := newWriteBackVFS(t, func(opt *vfscommon.Options) { opt.CacheMode = mode })
				putRemote(t, r, "f", older)
				before, err := v.Stat("f")
				require.NoError(t, err)
				h, err := v.OpenFile("f", map[bool]int{true: os.O_RDWR}[how == "writer" || how == "unsent"], 0)
				require.NoError(t, err)
				buf := make([]byte, len(older))
				if how == "unsent" {
					_, err = h.WriteAt([]byte("mine"), 0)
				} else if how != "pending" {
					_, err = h.ReadAt(buf, 0)
				}
				require.NoError(t, err)
				if how == "closed" || how == "unsent" {
					require.NoError(t, h.Close())
				}
				if how != "same" {
					r.WriteObject(context.Background(), "f", newer, time.Now())
				}
				root, err := v.Root()
				require.NoError(t, err)
				require.NoError(t, root.readDir())
				after, err := v.Stat("f")
				require.NoError(t, err)

				if how != "read" && how != "pending" {
					assert.Same(t, before, after)
					_ = h.Close()
					if how == "unsent" {
						uploadNow(t, v)
						assert.Equal(t, "mine"+older[4:], getRemote(t, r, "f"))
					}
					return
				}
				assert.NotEqual(t, before.Inode(), after.Inode())
				assert.Equal(t, int64(len(older)), before.Size())
				_, err = before.Open(os.O_RDONLY)
				assert.Equal(t, ESTALE, err)
				got, err := v.ReadFile("f")
				require.NoError(t, err)
				assert.Equal(t, newer, string(got))
				clear(buf)
				n, err := h.ReadAt(buf, 0)
				if how == "read" && mode == vfscommon.CacheModeFull {
					require.NoError(t, err)
				}
				if err == nil {
					assert.Equal(t, older, string(buf[:n]))
				}
				_ = h.Close()
				got, err = v.ReadFile("f")
				require.NoError(t, err)
				assert.Equal(t, newer, string(got))
				require.NoError(t, v.Rename("f", "g"))
				renamed, err := v.Stat("g")
				require.NoError(t, err)
				assert.Same(t, after, renamed)
			})
		}
	}
}

// A handle which reads for the first time after the file was replaced and the
// folder was forgotten does not bring the old version back into the folder.
func TestLateReaderLeavesNewVersion(t *testing.T) {
	const older, newer = "old content of the remote file", "NEW user data"
	r, v := newWriteBackVFS(t)
	putRemote(t, r, "f", older)
	h, err := v.OpenFile("f", os.O_RDONLY, 0)
	require.NoError(t, err)
	r.WriteObject(context.Background(), "f", newer, time.Now())
	v.FlushDirCache()
	node, err := v.Stat("f")
	require.NoError(t, err)
	_, _ = h.ReadAt(make([]byte, 100), 0)
	for _, when := range []string{"open", "closed"} {
		after, err := v.Stat("f")
		require.NoError(t, err)
		assert.Same(t, node, after, when)
		got, err := v.ReadFile("f")
		require.NoError(t, err)
		assert.Equal(t, newer, string(got), when)
		_ = h.Close()
	}
}

// Two nodes have the new version of a replaced file, as can be after vfs/forget, and a
// program changes it through one of them. An open of the other one does not take
// the file from it.
func TestReplacedFileKeepsChangeOfOtherNode(t *testing.T) {
	const older, newer = "old content of the remote file", "NEW user data"
	for _, openedBefore := range []bool{false, true} {
		t.Run(fmt.Sprintf("openedBefore=%v", openedBefore), func(t *testing.T) {
			r, v := newWriteBackVFS(t)
			putRemote(t, r, "f", older)
			player, err := v.OpenFile("f", os.O_RDONLY, 0)
			require.NoError(t, err)
			_, err = player.ReadAt(make([]byte, 5), 0)
			require.NoError(t, err)
			r.WriteObject(context.Background(), "f", newer, time.Now())
			require.NoError(t, v.root.readDir())
			node, err := v.Stat("f") // the kernel keeps this one
			require.NoError(t, err)
			read := func() Handle {
				h, err := node.Open(os.O_RDONLY)
				require.NoError(t, err)
				_, err = h.ReadAt(make([]byte, 5), 0)
				require.NoError(t, err)
				return h
			}
			if openedBefore {
				require.NoError(t, read().Close())
			}
			v.FlushDirCache()
			v.root.dropped = nil // or the listing finds the first node, unless that is in use just then
			other, err := v.Stat("f")
			require.NoError(t, err)
			require.NotSame(t, node, other)
			w, err := other.Open(os.O_RDWR)
			require.NoError(t, err)
			_, err = w.ReadAt(make([]byte, 5), 0)
			require.NoError(t, err)
			reader := read()
			_, err = w.WriteAt([]byte("mine"), 0)
			require.NoError(t, err)
			require.NoError(t, w.Close())
			require.NoError(t, reader.Close())
			require.NoError(t, player.Close())
			got, err := v.ReadFile("f")
			require.NoError(t, err)
			assert.Equal(t, "mine"+newer[4:], string(got))
			uploadNow(t, v)
			assert.Equal(t, "mine"+newer[4:], getRemote(t, r, "f"))
		})
	}
}
