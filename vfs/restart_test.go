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
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hookFs calls hook, if it is set, before it changes anything on the remote.
type hookFs struct {
	fs.Fs
	features fs.Features
	hook     func(ctx context.Context, op, remote string) error
	lists    atomic.Int32
}

func newHookFs(inner fs.Fs) *hookFs {
	f := &hookFs{Fs: inner, features: *inner.Features()}
	f.features.Copy, f.features.DirMove = nil, nil
	if move := inner.Features().Move; move != nil {
		f.features.Move = func(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
			if err := f.call(ctx, "move", src.Remote()); err != nil {
				return nil, err
			}
			o, err := move(ctx, src.(*hookObject).Object, remote)
			if err != nil {
				return nil, err
			}
			return f.wrap(o), f.call(ctx, "moved", remote)
		}
	}
	if move := inner.Features().DirMove; move != nil {
		f.features.DirMove = func(ctx context.Context, src fs.Fs, srcRemote, dstRemote string) error {
			if err := f.call(ctx, "dirmove", srcRemote); err != nil {
				return err
			}
			if err := move(ctx, src.(*hookFs).Fs, srcRemote, dstRemote); err != nil {
				return err
			}
			return f.call(ctx, "dirmoved", dstRemote)
		}
	}
	return f
}

func (f *hookFs) call(ctx context.Context, op, remote string) error {
	if f.hook == nil {
		return nil
	}
	return f.hook(ctx, op, remote)
}

func (f *hookFs) Features() *fs.Features { return &f.features }

func (f *hookFs) wrap(o fs.Object) fs.Object { return &hookObject{Object: o, f: f} }

func (f *hookFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if err := f.call(ctx, "list", dir); err != nil {
		return nil, err
	}
	entries, err := f.Fs.List(ctx, dir)
	for i, entry := range entries {
		if o, ok := entry.(fs.Object); ok {
			entries[i] = f.wrap(o)
		}
	}
	return entries, err
}

func (f *hookFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	if err := f.call(ctx, "lookup", remote); err != nil {
		return nil, err
	}
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return f.wrap(o), nil
}

func (f *hookFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if err := f.call(ctx, "put", src.Remote()); err != nil {
		return nil, err
	}
	o, err := f.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	return f.wrap(o), nil
}

type hookObject struct {
	fs.Object
	f *hookFs
}

func (o *hookObject) Fs() fs.Info { return o.f }

func (o *hookObject) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	if err := o.f.call(ctx, "put", o.Remote()); err != nil {
		return err
	}
	return o.Object.Update(ctx, in, src, options...)
}

func (o *hookObject) Remove(ctx context.Context) error {
	if err := o.f.call(ctx, "remove", o.Remote()); err != nil {
		return err
	}
	return o.Object.Remove(ctx)
}

func (o *hookObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if err := o.f.call(ctx, "open", o.Remote()); err != nil {
		return nil, err
	}
	return o.Object.Open(ctx, options...)
}

// newHookVFS returns a VFS which keeps changes for a day and its remote.
func newHookVFS(t *testing.T) (*fstest.Run, *hookFs, *VFS) {
	r := fstest.NewRun(t)
	f := newHookFs(r.Fremote)
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir())) // the tests look at all of it
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	opt := vfscommon.Opt
	opt.CacheMode, opt.WriteBack, opt.CachePollInterval = vfscommon.CacheModeFull, fs.Duration(24*time.Hour), 0
	v := New(context.Background(), f, &opt)
	t.Cleanup(func() {
		require.NoError(t, v.CleanUp())
		v.Shutdown()
	})
	return r, f, v
}

// restartVFS ends v and starts another one on the same remote and cache.
func restartVFS(t *testing.T, v *VFS, change ...func(opt *vfscommon.Options)) *VFS {
	t.Helper()
	opt := v.Opt
	for _, fn := range change {
		fn(&opt)
	}
	v.Shutdown()
	again := New(context.Background(), v.f, &opt)
	t.Cleanup(again.Shutdown)
	return again
}

// linkFiles makes dir what a kill leaves of the cache directory.
func linkFiles(dir string) error {
	from := config.GetCacheDir()
	return filepath.WalkDir(from, func(osPath string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, osPath)
		if err != nil || rel == "." {
			return err
		}
		if d.IsDir() {
			return os.Mkdir(filepath.Join(dir, rel), 0o700)
		}
		return os.Link(osPath, filepath.Join(dir, rel))
	})
}

func mustWrite(t *testing.T, v *VFS, name string, flags int, contents string) {
	t.Helper()
	fh, err := v.OpenFile(name, flags, 0o666)
	require.NoError(t, err)
	_, err = fh.WriteString(contents)
	require.NoError(t, err)
	require.NoError(t, fh.Close())
}

func mustRead(t *testing.T, v *VFS, name string) string {
	t.Helper()
	fh, err := v.OpenFile(name, os.O_RDONLY, 0)
	require.NoError(t, err)
	body, err := io.ReadAll(fh)
	require.NoError(t, err)
	require.NoError(t, fh.Close())
	return string(body)
}

// A file which an earlier run queued is after its upload what any other file
// is, whatever the directory cache knew of it before.
func TestFileUploadedAfterRestart(t *testing.T) {
	const old, body = "the old version", "written before the restart"
	for _, listed := range []string{"before", "never", "during", "forgotten"} {
		for _, replaces := range []bool{false, true} {
			for _, act := range []string{"read", "append", "rename", "remove", "size"} {
				name := listed + " " + act
				if replaces {
					name += " replaces"
				}
				t.Run(name, func(t *testing.T) {
					ctx := context.Background()
					r, f, first := newHookVFS(t)
					require.NoError(t, r.Fremote.Mkdir(ctx, "d"))
					if replaces {
						putRemote(t, r, "d/f", old)
					}
					mustWrite(t, first, "d/f", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, body)
					v := restartVFS(t, first)
					if listed != "never" {
						_, err := v.Stat("d/f")
						require.NoError(t, err)
					}
					switch listed {
					case "during":
						started, finish, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
						f.hook = func(_ context.Context, op, _ string) error {
							if op == "put" {
								close(started)
								<-finish
							}
							return nil
						}
						go func() {
							defer close(done)
							uploadNow(t, v)
						}()
						<-started
						require.NoError(t, v.root.readDirTree())
						close(finish)
						<-done
						f.hook = nil
					case "forgotten":
						require.NoError(t, v.root.readDirTree())
						v.root.ForgetAll()
						_, err := v.Stat("d/f")
						require.NoError(t, err)
						fallthrough
					default:
						uploadNow(t, v)
					}
					want := body
					switch act {
					case "append":
						mustWrite(t, v, "d/f", os.O_APPEND|os.O_WRONLY, "+")
						want += "+"
					case "rename":
						mustWrite(t, v, "g", os.O_CREATE|os.O_WRONLY, "another file")
						require.NoError(t, v.Rename("d/f", "g"))
						assert.Equal(t, body, mustRead(t, v, "g"))
						uploadNow(t, v)
						assert.Equal(t, body, getRemote(t, r, "g"))
						_, err := r.Fremote.NewObject(ctx, "d/f")
						assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
						return
					case "remove":
						require.NoError(t, v.Remove("d/f"))
						_, err := r.Fremote.NewObject(ctx, "d/f")
						assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
						return
					case "size":
						node, err := v.Stat("d/f")
						require.NoError(t, err)
						assert.Equal(t, int64(len(body)), node.Size())
						require.NotNil(t, node.DirEntry())
						assert.Equal(t, int64(len(body)), node.DirEntry().Size())
					}
					assert.Equal(t, want, mustRead(t, v, "d/f"))
					uploadNow(t, v)
					assert.Equal(t, want, getRemote(t, r, "d/f"))
				})
			}
		}
	}
}

// An upload that is running while its file gets another name, is replaced or is
// removed neither brings the old name back nor takes the file from its entry.
func TestUploadEndsDuringRename(t *testing.T) {
	const old, body = "the old version", "new contents"
	for _, restart := range []bool{false, true} {
		for _, replaces := range []bool{false, true} {
			for _, act := range []string{"rename", "rename over", "rename directory", "replace", "remove", "rename, late", "rename over, late", "rename directory, late"} {
				name := act
				act, late := strings.CutSuffix(act, ", late")
				if replaces {
					name += ", old version on the remote"
				}
				if restart {
					name += ", after a restart"
				}
				t.Run(name, func(t *testing.T) {
					ctx := context.Background()
					r, f, v := newHookVFS(t)
					require.NoError(t, r.Fremote.Mkdir(ctx, "d"))
					if replaces {
						putRemote(t, r, "d/f", old)
					}
					putRemote(t, r, "other", "other contents")
					putRemote(t, r, "g", "older contents")
					if act == "rename over" {
						mustWrite(t, v, "g", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, "changes of the replaced file")
					}
					mustWrite(t, v, "d/f", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, body)
					if restart {
						v = restartVFS(t, v)
					}
					_, err := v.Stat("d/f")
					require.NoError(t, err)

					started, finish := make(chan struct{}, 1), make(chan struct{})
					f.hook = func(ctx context.Context, op, remote string) error {
						switch op {
						case "put":
							if strings.HasPrefix(remote, "d/f") { // it can be a partial file
								select {
								case started <- struct{}{}:
								default:
								}
								select {
								case <-finish:
								case <-ctx.Done():
									return ctx.Err()
								}
							}
						case "move", "moved", "dirmove", "dirmoved", "remove":
							if late && !strings.HasSuffix(op, "moved") {
								return nil
							}
							select {
							case <-finish:
							default:
								close(finish)
								time.Sleep(50 * time.Millisecond) // for an upload that was not stopped
							}
						}
						return nil
					}
					item := v.cache.DirtyItem("d/f")
					require.NotNil(t, item)
					for _, queued := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
						if queued.Name == "d/f" {
							require.NoError(t, v.cache.QueueSetExpiry(queued.ID, time.Now(), 0))
						}
					}
					<-started
					remote := map[string]string{"other": "other contents", "g": "older contents"}
					switch act {
					case "rename", "rename over":
						require.NoError(t, v.Rename("d/f", "g"))
						remote["g"] = body
					case "rename directory":
						require.NoError(t, v.Rename("d", "e"))
						remote["e/f"] = body
					case "replace":
						require.NoError(t, v.Rename("other", "d/f"))
						remote["d/f"] = "other contents"
						delete(remote, "other")
					case "remove":
						require.NoError(t, v.Remove("d/f"))
					}
					for name, want := range remote {
						assert.Equal(t, want, mustRead(t, v, name), name)
					}
					uploadNow(t, v)
					got := map[string]string{}
					require.NoError(t, walk.ListR(ctx, r.Fremote, "", true, -1, walk.ListObjects, func(entries fs.DirEntries) error {
						for _, entry := range entries {
							got[entry.Remote()] = getRemote(t, r, entry.Remote())
						}
						return nil
					}))
					assert.Equal(t, remote, got)
					for name, want := range remote {
						assert.Equal(t, want, mustRead(t, v, name), name)
					}
				})
			}
		}
	}
}

// An upload that ends before the VFS is up, here because there is no delay,
// gives its file to the entry too.
func TestFileUploadedAtStart(t *testing.T) {
	r, _, v := newHookVFS(t)
	require.NoError(t, r.Fremote.Mkdir(context.Background(), "d/a"))
	for _, name := range []string{"d/a/x", "d/f"} { // the first one lists d
		mustWrite(t, v, name, os.O_CREATE|os.O_WRONLY, "contents")
	}
	v = restartVFS(t, v, func(opt *vfscommon.Options) { opt.WriteBack = 0 })
	assert.Equal(t, "contents", getRemote(t, r, "d/f"))
	mustWrite(t, v, "d/f", os.O_APPEND|os.O_WRONLY, "+")
	assert.Equal(t, "contents+", mustRead(t, v, "d/f"))
}

// A handle which was open but had read nothing when its file was replaced or
// removed gets the old contents as long as they exist, and then an error. It
// never reads an empty file.
func TestUnreadHandleOfReplacedFile(t *testing.T) {
	const old = "the old contents"
	for _, act := range []string{"replaced", "replaced and uploaded", "removed"} {
		t.Run(act, func(t *testing.T) {
			r, _, v := newHookVFS(t)
			putRemote(t, r, "f", old)
			fh, err := v.OpenFile("f", os.O_RDONLY, 0)
			require.NoError(t, err)
			if act == "removed" {
				require.NoError(t, v.Remove("f"))
			} else {
				mustWrite(t, v, "t", os.O_CREATE|os.O_WRONLY, "new")
				require.NoError(t, v.Rename("t", "f"))
			}
			if act == "replaced and uploaded" {
				uploadNow(t, v)
			}
			fi, err := fh.Stat()
			require.NoError(t, err)
			assert.EqualValues(t, len(old), fi.Size())
			body, err := io.ReadAll(fh)
			if act == "replaced" {
				require.NoError(t, err)
				assert.Equal(t, old, string(body))
			} else {
				require.Error(t, err)
				assert.Empty(t, body)
			}
			_ = fh.Close()
			if act != "removed" {
				assert.Equal(t, "new", mustRead(t, v, "f"))
			}
		})
	}
}

// Changes that wait for their upload can replace a file on the remote which the
// entry does not know: the changed file was moved over it, or rclone started
// again. When the changed file goes, that one goes too.
func TestReplacedFileGoesWithIt(t *testing.T) {
	const old, body = "the old version", "not uploaded yet"
	for _, state := range []string{"moved over", "after a restart", "forgotten"} {
		for _, act := range []string{"remove", "rename", "rename over"} {
			for _, fails := range []string{"", "lookup", "remote"} {
				name := state + ", " + act
				if fails != "" {
					name += ", " + fails + " fails"
				}
				t.Run(name, func(t *testing.T) {
					r, f, v := newHookVFS(t)
					putRemote(t, r, "d/f", old)
					putRemote(t, r, "d/g", "older")
					mustWrite(t, v, "d/t", os.O_CREATE|os.O_WRONLY, body)
					require.NoError(t, v.Rename("d/t", "d/f"))
					switch state {
					case "after a restart":
						v = restartVFS(t, v)
					case "forgotten":
						root, err := v.Root()
						require.NoError(t, err)
						root.ForgetAll()
					}
					require.Equal(t, body, mustRead(t, v, "d/f"))
					run := func() (string, error) {
						switch act {
						case "remove":
							return "", v.Remove("d/f")
						case "rename":
							return "d/h", v.Rename("d/f", "d/h")
						}
						return "d/g", v.Rename("d/f", "d/g")
					}
					if fails != "" {
						f.hook = func(ctx context.Context, op, remote string) error {
							if remote == "d/f" && (op == "lookup") == (fails == "lookup") {
								return errors.New("no answer")
							}
							return nil
						}
						_, err := run()
						f.hook = nil
						if fails == "lookup" && err == nil {
							require.NotEqual(t, "moved over", state)
							return // the listing had it
						}
						require.Error(t, err)
						assert.Equal(t, body, mustRead(t, v, "d/f"))
						assert.Equal(t, old, getRemote(t, r, "d/f"))
					}
					now, err := run()
					require.NoError(t, err)
					_, err = r.Fremote.NewObject(context.Background(), "d/f")
					require.ErrorIs(t, err, fs.ErrorObjectNotFound)
					uploadNow(t, v)
					root, err := v.Root()
					require.NoError(t, err)
					root.ForgetAll()
					_, err = v.Stat("d/f")
					require.ErrorIs(t, err, os.ErrNotExist)
					if now != "" {
						assert.Equal(t, body, mustRead(t, v, now))
						assert.Equal(t, body, getRemote(t, r, now))
					}
				})
			}
		}
	}
}

// If the next start after a kill in a rename can not find out whether the file
// moved on the remote, it asks again later. Until then the changes of the file
// that was to be replaced are neither sent nor put aside, and nobody can use the
// two files. Then they stay if nothing had moved.
func TestUnknownEndOfRename(t *testing.T) {
	for _, moved := range []bool{true, false} {
		t.Run(fmt.Sprint("moved ", moved), func(t *testing.T) {
			r, f, v := newHookVFS(t)
			putRemote(t, r, "x", "contents of x")
			putRemote(t, r, "doc", "old doc")
			mustWrite(t, v, "doc", os.O_WRONLY|os.O_TRUNC, "unsent changes")
			mustWrite(t, v, "another", os.O_CREATE|os.O_WRONLY, "another")
			killed := t.TempDir()
			f.hook = func(ctx context.Context, op, remote string) error {
				if moved && op == "moved" {
					return linkFiles(killed)
				} else if !moved && op == "remove" {
					return errors.Join(errors.New("rclone ended"), linkFiles(killed))
				}
				return nil
			}
			err := v.Rename("x", "doc")
			assert.Equal(t, moved, err == nil)

			previous := config.GetCacheDir()
			require.NoError(t, config.SetCacheDir(killed))
			defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
			var answers atomic.Bool
			f.hook = func(ctx context.Context, op, remote string) error {
				if op == "lookup" && !answers.Load() {
					return errors.New("no answer")
				}
				return nil
			}
			v = restartVFS(t, v)
			defer v.Shutdown()
			queue := v.cache.Queue()["queue"].([]writeback.QueueInfo)
			require.Len(t, queue, 1)
			assert.Equal(t, "another", queue[0].Name)
			for _, name := range []string{"x", "doc"} {
				_, err = v.ReadFile(name)
				require.Error(t, err)
				_, err = v.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o666)
				require.Error(t, err)
				require.Error(t, v.Rename("another", name))
				require.Error(t, v.Remove(name))
			}

			v = restartVFS(t, v) // which does not know it either
			answers.Store(true)
			want := map[bool]string{true: "contents of x", false: "unsent changes"}[moved]
			require.Eventually(t, func() bool {
				body, err := v.ReadFile("doc")
				return err == nil && string(body) == want
			}, 10*time.Second, 10*time.Millisecond)
			uploadNow(t, v)
			assert.Equal(t, want, getRemote(t, r, "doc"))
			if moved {
				_, err = v.Stat("x")
				require.ErrorIs(t, err, ENOENT)
			} else {
				assert.Equal(t, "contents of x", mustRead(t, v, "x"))
			}
			require.NoError(t, filepath.WalkDir(killed, func(path string, d os.DirEntry, err error) error {
				if strings.Contains(path, filepath.Base(r.Fremote.Root())) {
					assert.NotContains(t, path, "vfs-unreadable-meta")
					assert.NotContains(t, filepath.Base(path), "move-")
				}
				return err
			}))
			mustWrite(t, v, "x", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, "new x")
			require.NoError(t, v.Rename("x", "doc"))
			assert.Equal(t, "new x", mustRead(t, v, "doc"))
		})
	}
}

// The remote deletes the file that is replaced before the other gets its name.
// If rclone ends between the two, the next start goes on, or the name is gone.
func TestKillAfterDeletingTarget(t *testing.T) {
	for _, changed := range []bool{false, true} {
		ctx := context.Background()
		r, f, v := newHookVFS(t)
		putRemote(t, r, "x", "contents of x")
		putRemote(t, r, "doc", "old doc")
		want := "contents of x"
		assert.Equal(t, want, mustRead(t, v, "x")) // so it is in the cache
		if changed {
			want = "CONTENTS of x"
			mustWrite(t, v, "x", os.O_WRONLY, "CONTENTS")
		}
		killed := t.TempDir()
		f.hook = func(ctx context.Context, op, remote string) error {
			if op == "move" {
				_, err := r.Fremote.NewObject(ctx, "doc")
				require.ErrorIs(t, err, fs.ErrorObjectNotFound)
				return errors.Join(errors.New("rclone ended"), linkFiles(killed))
			}
			return nil
		}
		require.Error(t, v.Rename("x", "doc"))
		f.hook = nil

		previous := config.GetCacheDir()
		require.NoError(t, config.SetCacheDir(killed))
		v = restartVFS(t, v)
		assert.Equal(t, want, mustRead(t, v, "doc"))
		_, err := v.Stat("x")
		require.ErrorIs(t, err, ENOENT)
		if changed {
			uploadNow(t, v)
		}
		assert.Equal(t, want, getRemote(t, r, "doc"))
		_, err = r.Fremote.NewObject(ctx, "x")
		require.ErrorIs(t, err, fs.ErrorObjectNotFound)
		putRemote(t, r, "y", "contents of y")
		require.NoError(t, v.Rename("doc", "y"))
		records, err := filepath.Glob(filepath.Join(killed, "vfsMeta", "#vfsMetaTmp", "move*"))
		require.NoError(t, err)
		assert.Empty(t, records)
		v.Shutdown()
		require.NoError(t, config.SetCacheDir(previous))
	}
}

// The next start can not finish the move of a file, which is still where it was.
// Then the file that it was to replace stays as well, with its unsent changes.
func TestKillBeforeMoveWhichFails(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "x", "contents of x")
	mustWrite(t, v, "doc", os.O_CREATE|os.O_WRONLY, "not uploaded yet")
	killed := t.TempDir()
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "move" {
			return errors.Join(errors.New("rclone ended"), linkFiles(killed))
		}
		return nil
	}
	require.Error(t, v.Rename("x", "doc"))
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "move" {
			return errors.New("permission denied")
		}
		return nil
	}
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(killed))
	defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
	v = restartVFS(t, v)
	defer v.Shutdown()
	f.hook = nil
	assert.Equal(t, "contents of x", mustRead(t, v, "x"))
	assert.Equal(t, "not uploaded yet", mustRead(t, v, "doc"))
	uploadNow(t, v)
	assert.Equal(t, "not uploaded yet", getRemote(t, r, "doc"))
}

// A kill during the rename of a directory hides none of the files in it that
// wait for their upload. If the directory has moved on the remote, they follow.
func TestKillDuringDirRename(t *testing.T) {
	names := []string{"f0", "f1", "f2", "sub/f3", "sub/f4", "sub/f5"}
	for _, at := range []string{"dirmove", "dirmoved", "half"} {
		for _, answers := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, answers %v", at, answers), func(t *testing.T) {
				ctx := context.Background()
				r, f, v := newHookVFS(t)
				putRemote(t, r, "a/old", "old")
				putRemote(t, r, "a/sub/old", "old")
				for _, name := range names {
					mustWrite(t, v, "a/"+name, os.O_CREATE|os.O_WRONLY, "contents of "+name)
				}
				mustWrite(t, v, "a/old", os.O_RDWR, "new") // no truncation
				killed := t.TempDir()
				f.hook = func(ctx context.Context, op, remote string) error {
					if op == at || at == "half" && op == "dirmoved" {
						return linkFiles(killed)
					}
					return nil
				}
				if at == "dirmove" {
					f.hook = func(ctx context.Context, op, remote string) error {
						if op == at {
							return errors.Join(errors.New("not moved"), linkFiles(killed))
						}
						return nil
					}
					require.Error(t, v.Rename("a", "b"))
				} else {
					require.NoError(t, v.Rename("a", "b"))
				}
				f.hook = nil
				if at == "half" { // some of the files have moved in the cache
					for _, tree := range []string{"path", "pathMeta"} {
						root := strings.Replace(v.cache.Stats()[tree].(string), config.GetCacheDir(), killed, 1)
						require.NoError(t, os.MkdirAll(filepath.Join(root, "b", "sub"), 0o700))
						for _, name := range []string{"f1", "sub/f4"} {
							require.NoError(t, os.Rename(filepath.Join(root, "a", name), filepath.Join(root, "b", name)))
						}
					}
				}

				previous := config.GetCacheDir()
				require.NoError(t, config.SetCacheDir(killed))
				defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
				if !answers {
					f.hook = func(ctx context.Context, op, remote string) error {
						if op == "list" && f.lists.Add(1) == 1 {
							return errors.New("no answer")
						}
						return nil
					}
				}
				v = restartVFS(t, v)
				defer v.Shutdown()
				f.hook = nil
				dir := "b/"
				if at == "dirmove" {
					dir = "a/"
				}
				for _, name := range names {
					where := dir + name
					if _, err := v.Stat(where); !answers && err != nil {
						where = "a/" + name
					}
					assert.Equal(t, "contents of "+name, mustRead(t, v, where))
				}
				if answers {
					assert.Equal(t, "new", mustRead(t, v, dir+"old"))
					uploadNow(t, v)
					entries, err := walk.NewDirTree(ctx, r.Fremote, "", true, -1)
					require.NoError(t, err)
					assert.Len(t, entries.Dirs(), 3) // the root, dir and dir/sub
					assert.Equal(t, "new", getRemote(t, r, dir+"old"))
					for _, name := range names {
						assert.Equal(t, "contents of "+name, getRemote(t, r, dir+name))
					}
				}
			})
		}
	}
}

// After a kill in the rename of a directory something which does not know the
// record writes files in it. They stay when the others follow the directory.
func TestDirRecordOfOlderFiles(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/old", "old")
	for _, name := range []string{"a/f", "a/g", "a/old"} {
		mustWrite(t, v, name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, "changed "+name)
	}
	killed := t.TempDir()
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmoved" {
			return linkFiles(killed)
		}
		return nil
	}
	require.NoError(t, v.Rename("a", "b"))
	f.hook = nil

	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(killed))
	defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
	records, hidden := filepath.Join(killed, "vfsMeta", "#vfsMetaTmp"), filepath.Join(killed, "hidden")
	require.NoError(t, os.Rename(records, hidden))
	v = restartVFS(t, v)
	mustWrite(t, v, "a/f", os.O_WRONLY|os.O_TRUNC, "later f")
	mustWrite(t, v, "a/new", os.O_CREATE|os.O_WRONLY, "later new")
	mustWrite(t, v, "b/old", os.O_WRONLY|os.O_TRUNC, "later old")
	v.Shutdown()
	require.NoError(t, r.Fremote.Rmdir(context.Background(), "a")) // some remotes have no empty directories
	require.NoError(t, os.RemoveAll(records))
	require.NoError(t, os.Rename(hidden, records))
	v = restartVFS(t, v)
	defer v.Shutdown()
	uploadNow(t, v)
	for name, contents := range map[string]string{
		"a/f": "later f", "a/new": "later new", "b/old": "later old", "b/g": "changed a/g", "a/old": "changed a/old",
	} {
		assert.Equal(t, contents, getRemote(t, r, name), name)
	}
}

// If the remote does not answer at the start, a file whose missing parts have to
// come from there is still queued.
func TestStartWithoutAnswerKeepsQueue(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "d/f", strings.Repeat("o", 1000))
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "open" || op == "lookup" || op == "list" && f.lists.Load() == 1 {
			return fs.ErrorPermissionDenied // which nobody tries again
		}
		return nil
	}
	mustWrite(t, v, "d/f", os.O_WRONLY, "new") // the rest can not be read
	f.lists.Store(1)
	v = restartVFS(t, v)
	f.hook = nil
	require.Eventually(t, func() bool { // the lookup is a task of its own in the queue
		for _, queued := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
			_ = v.cache.QueueSetExpiry(queued.ID, time.Now(), 0)
		}
		return !v.cache.Item("d/f").IsDirty()
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, "new"+strings.Repeat("o", 997), getRemote(t, r, "d/f"))
}

// The remote file below unsent changes moves with its folder. Changes of the
// file right after that, before it is listed again, reach it at its new place.
func TestChangeAfterDirRename(t *testing.T) {
	for _, act := range []string{"utime", "remove", "rename"} {
		t.Run(act, func(t *testing.T) {
			r, _, v := newHookVFS(t)
			putRemote(t, r, "a/f", "old")
			mustWrite(t, v, "a/f", os.O_APPEND|os.O_WRONLY, "+new")
			node, err := v.Stat("a/f")
			require.NoError(t, err)
			require.NoError(t, v.Rename("a", "b"))
			when := time.Unix(1e9, 0)
			switch act { // as the kernel does, which knows the entry
			case "utime":
				require.NoError(t, node.SetModTime(when))
				uploadNow(t, v)
				assert.Equal(t, "old+new", getRemote(t, r, "b/f"))
				o, err := r.Fremote.NewObject(context.Background(), "b/f")
				require.NoError(t, err)
				assert.WithinDuration(t, when, o.ModTime(context.Background()), r.Fremote.Precision())
			case "remove":
				require.NoError(t, node.Remove())
				_, err := r.Fremote.NewObject(context.Background(), "b/f")
				assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
			case "rename":
				require.NoError(t, v.Rename("b/f", "b/g"))
				_, err := r.Fremote.NewObject(context.Background(), "b/f")
				assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
				uploadNow(t, v)
				assert.Equal(t, "old+new", getRemote(t, r, "b/g"))
			}
		})
	}
}

// The files beside a queued one go on working after a rename of their folder.
func TestCleanFilesAfterDirRename(t *testing.T) {
	r, _, v := newHookVFS(t)
	for _, name := range []string{"read", "moved", "removed"} {
		putRemote(t, r, "d/s/"+name, "contents")
	}
	mustWrite(t, v, "d/s/queued", os.O_CREATE|os.O_WRONLY, "queued")
	for _, name := range []string{"read", "moved", "removed"} {
		_, err := v.Stat("d/s/" + name)
		require.NoError(t, err)
	}
	require.NoError(t, v.Rename("d", "e"))
	require.NoError(t, v.Rename("e/s/moved", "e/s/other"))
	require.NoError(t, v.Remove("e/s/removed"))
	assert.Equal(t, "contents", mustRead(t, v, "e/s/read"))
	assert.Equal(t, "contents", mustRead(t, v, "e/s/other"))
	assert.Equal(t, "queued", mustRead(t, v, "e/s/queued"))
	uploadNow(t, v)
	assert.Equal(t, "queued", getRemote(t, r, "e/s/queued"))
	assert.Equal(t, "contents", getRemote(t, r, "e/s/other"))
}

// An upload can reach the remote although it fails or is cancelled. When the
// file is then removed or renamed, that goes for the copy on the remote too.
func TestChangeAfterUploadWithLostAnswer(t *testing.T) {
	for _, act := range []string{"remove", "rename"} {
		t.Run(act, func(t *testing.T) {
			r, f, v := newHookVFS(t)
			mustWrite(t, v, "f", os.O_CREATE|os.O_WRONLY, "contents")
			tried := make(chan struct{})
			var once sync.Once
			f.hook = func(ctx context.Context, op, remote string) error {
				if op == "put" {
					once.Do(func() {
						putRemote(t, r, "f", "contents")
						close(tried)
					})
					return errors.New("no answer")
				}
				return nil
			}
			queue := v.cache.Queue()["queue"].([]writeback.QueueInfo)
			require.Len(t, queue, 1)
			require.NoError(t, v.cache.QueueSetExpiry(queue[0].ID, time.Now(), 0))
			<-tried
			if act == "remove" {
				require.NoError(t, v.Remove("f"))
			} else {
				require.NoError(t, v.Rename("f", "g"))
			}
			f.hook = nil
			_, err := r.Fremote.NewObject(context.Background(), "f")
			assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
			uploadNow(t, v)
			if act == "rename" {
				assert.Equal(t, "contents", getRemote(t, r, "g"))
			}
		})
	}
}

// A remote that is away at the start does not hide the files that wait for their upload.
func TestPendingFileIsListedAfterAnOutageAtTheStart(t *testing.T) {
	_, f, v := newHookVFS(t)
	require.NoError(t, v.MkdirAll("folder", 0o777))
	mustWrite(t, v, "folder/file", os.O_CREATE|os.O_WRONLY, "not uploaded")
	var back atomic.Bool
	f.hook = func(context.Context, string, string) error {
		if back.Load() {
			return nil
		}
		return awayError(true)
	}
	v = restartVFS(t, v)
	back.Store(true)
	require.Eventually(t, func() bool {
		_, err := v.Stat("folder/file")
		return err == nil
	}, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, "not uploaded", mustRead(t, v, "folder/file"))
}

func TestShutdownDoesNotWaitForTheListingOfAPendingFile(t *testing.T) {
	_, f, v := newHookVFS(t)
	require.NoError(t, v.MkdirAll("folder", 0o777))
	mustWrite(t, v, "folder/file", os.O_CREATE|os.O_WRONLY, "not uploaded")
	var started atomic.Bool
	hangs := make(chan struct{}, 100)
	f.hook = func(ctx context.Context, _, _ string) error {
		if started.Load() {
			hangs <- struct{}{}
			<-ctx.Done()
		}
		return awayError(true)
	}
	v = restartVFS(t, v)
	started.Store(true)
	<-hangs
	ended := make(chan struct{})
	go func() { v.Shutdown(); close(ended) }()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the end of the mount waits for a listing")
	}
}
