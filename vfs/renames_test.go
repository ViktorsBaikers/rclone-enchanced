package vfs

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/walk"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// everyFile returns the contents of all files, once as the VFS shows them and once
// as they are on the remote.
func everyFile(t *testing.T, v *VFS) (view, remote map[string]string) {
	view, remote = map[string]string{}, map[string]string{}
	var read func(dir string)
	read = func(dir string) {
		nodes, err := v.ReadDir(dir)
		require.NoError(t, err)
		for _, node := range nodes {
			name := path.Join(dir, node.Name())
			if strings.HasSuffix(name, ".partial") {
				continue // an upload that runs
			}
			assert.Equal(t, name, node.(Node).Path())
			if node.IsDir() {
				read(name)
			} else {
				b, err := v.ReadFile(name)
				require.NoError(t, err)
				view[name] = string(b)
			}
		}
	}
	read("")
	require.NoError(t, walk.ListR(context.Background(), v.f, "", true, -1, walk.ListObjects, func(entries fs.DirEntries) error {
		for _, entry := range entries {
			b, err := os.ReadFile(path.Join(v.f.Root(), entry.Remote()))
			if errors.Is(err, os.ErrNotExist) {
				continue // the end of an upload
			} else if err != nil {
				return err // walk waits for ever if this ends the goroutine
			}
			remote[entry.Remote()] = string(b)
		}
		return nil
	}))
	return view, remote
}

// The directory t is renamed to d while something moves into it, out of it or in
// it. Each of the two starts at each step of the other one. Files with an object on
// the remote and those with changes that are not sent yet end in the right place.
func TestRenameDuringDirRename(t *testing.T) {
	const old, changed = "on the remote", "changed, not sent"
	for _, test := range []struct{ name, from, to, ends string }{
		{"into", "a/f", "t/f", "d/f"},
		{"two levels into", "a/f", "t/s/f", "d/s/f"},
		{"over a file", "a/f", "t/s/other", "d/s/other"},
		{"out", "t/s/f", "a/f", "a/f"},
		{"inside", "t/s/f", "t/u/f", "d/u/f"},
		{"directory into", "a", "t/s/a", "d/s/a/f"},
		{"directory out", "t/s", "a/s", "a/s/f"},
	} {
		for _, step := range []string{"lookup", "move", "moved", "dirmove", "dirmoved"} {
			for _, dirty := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s,%s,dirty=%v", test.name, step, dirty), func(t *testing.T) {
					r, f, v := newHookVFS(t)
					want := map[string]string{test.ends: old}
					for _, name := range []string{"a/other", "t/s/other", "t/u/other"} {
						putRemote(t, r, name, name)
					}
					file := test.from
					if !strings.HasSuffix(file, "f") {
						file += "/f"
					}
					putRemote(t, r, file, old)
					if dirty {
						writeString(t, v, file, changed)
						want[test.ends] = changed
					}
					// The kernel has nodes, no paths.
					var dirs [2]*Dir
					for i, name := range []string{test.from, test.to} {
						dir, _, err := v.StatParent(name)
						require.NoError(t, err)
						dirs[i] = dir
					}
					renames := map[bool]func() error{
						true:  func() error { return v.root.Rename("t", "d", v.root) },
						false: func() error { return dirs[0].Rename(path.Base(test.from), path.Base(test.to), dirs[1]) },
					}
					inDir := strings.HasPrefix(step, "dir")
					var once sync.Once
					other := make(chan error, 1)
					f.hook = func(ctx context.Context, op, remote string) error {
						if op == step {
							once.Do(func() {
								ended := make(chan struct{})
								go func() {
									other <- renames[!inDir]()
									close(ended)
								}()
								select {
								case <-ended:
								case <-time.After(20 * time.Millisecond):
								}
							})
						}
						return nil
					}
					require.NoError(t, renames[inDir]())
					once.Do(func() { other <- renames[!inDir]() }) // it has no such step
					select {
					case err := <-other:
						require.NoError(t, err)
					case <-time.After(20 * time.Second):
						t.Fatal("the renames wait for each other")
					}
					require.NoError(t, v.Rename("d", "e")) // takes the item of each file along
					require.NoError(t, v.Rename("e", "d"))
					view, _ := everyFile(t, v)
					assert.Equal(t, want[test.ends], view[test.ends], view)
					uploadNow(t, v)
					v.root.ForgetAll()
					view, remote := everyFile(t, v)
					assert.Equal(t, want[test.ends], view[test.ends])
					assert.Equal(t, view, remote)
					files := 4
					if path.Base(test.to) == "other" {
						files = 3
					}
					assert.Len(t, remote, files, remote)
				})
			}
		}
	}
}

// A rename that the server does not answer holds up only those that touch its
// paths.
func TestRenameWaitsOnlyForItsPaths(t *testing.T) {
	r, f, v := newHookVFS(t)
	for _, name := range []string{"a/f", "a/g", "a/s/f", "ab/s/f", "b/s/f", "c/f"} {
		putRemote(t, r, name, name)
	}
	silent, answer := make(chan struct{}), make(chan struct{})
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "move" && remote == "a/f" {
			close(silent)
			<-answer
		}
		return nil
	}
	rename := func(from, to string) chan error {
		done := make(chan error, 1)
		go func() { done <- v.Rename(from, to) }()
		return done
	}
	first := rename("a/f", "b/s/f")
	<-silent
	for _, names := range [][2]string{{"a/g", "b/g"}, {"a/s", "a/t"}, {"ab", "ac"}, {"c/f", "b/f"}, {"c", "a/c"}} {
		select {
		case err := <-rename(names[0], names[1]):
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("a rename waits which has nothing to do with it: ", names)
		}
	}
	above := []chan error{rename("a", "x"), rename("b", "y")}
	time.Sleep(50 * time.Millisecond)
	for _, done := range above {
		assert.Empty(t, done)
	}
	close(answer)
	require.NoError(t, <-first)
	for _, done := range above {
		require.NoError(t, <-done)
	}
	view, remote := everyFile(t, v)
	assert.Equal(t, "a/f", view["y/s/f"])
	assert.Equal(t, view, remote)
}

// Somebody who looks for the new name of a directory during its rename, as rc can
// do, doesn't get a second node, whose changes would be lost.
func TestLookupOfNewNameDuringRename(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/s/f", "0123456789")
	_, err := v.Stat("a/s/f")
	require.NoError(t, err)
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmoved" {
			v.root.ForgetAll()
			_, err := v.Stat(remote + "/s/f")
			assert.ErrorIs(t, err, ENOENT)
			if remote == "d" {
				return fs.ErrorPermissionDenied
			}
		}
		return nil
	}
	require.NoError(t, v.Rename("a", "b"))
	node, err := v.Stat("b/s/f")
	require.NoError(t, err)
	assert.Equal(t, "b/s/f", node.Path())
	// The remote moved it and said that it did not.
	putRemote(t, r, "c/s/f", "0123456789")
	v.root.ForgetAll()
	require.Error(t, v.Rename("c", "d"))
	_, err = v.Stat("d/s/f")
	require.NoError(t, err)
}

// A file that gets changes while its directory moves is not uploaded to the old
// name.
func TestUploadDuringDirRename(t *testing.T) {
	for _, writeBack := range []time.Duration{0, time.Hour} {
		t.Run(writeBack.String(), func(t *testing.T) {
			r, f, v := newHookVFS(t)
			v.Opt.WriteBack = fs.Duration(writeBack) // the cache has these options too
			putRemote(t, r, "a/f", "0123456789")
			node, err := v.Stat("a/f")
			require.NoError(t, err)
			closed := make(chan error, 1)
			f.hook = func(ctx context.Context, op, remote string) error {
				switch op {
				case "dirmoved":
					h, err := node.Open(os.O_WRONLY | os.O_TRUNC)
					require.NoError(t, err)
					_, err = h.Write([]byte("new"))
					require.NoError(t, err)
					go func() { closed <- h.Close() }()
					time.Sleep(50 * time.Millisecond)
					for _, queued := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
						require.NoError(t, v.cache.QueueSetExpiry(queued.ID, time.Now(), 0))
					}
					time.Sleep(50 * time.Millisecond)
				case "put":
					assert.Equal(t, "b", path.Dir(remote))
				}
				return nil
			}
			require.NoError(t, v.Rename("a", "b"))
			require.NoError(t, <-closed)
			uploadNow(t, v)
			_, remote := everyFile(t, v)
			assert.Equal(t, map[string]string{"b/f": "new"}, remote)
		})
	}
}

// What is removed or gets another time while a directory above moves is the entry
// itself: it does not come back, and what another client has put under the old name
// stays as it is.
func TestRemoveAndSetTimeDuringDirRename(t *testing.T) {
	const old, changed = "0123456789", "changed"
	date := fstest.Time("2001-02-03T04:05:06Z")
	remove := func(node Node, h Handle) error { return node.Remove() }
	setTime := func(node Node, h Handle) error { return node.SetModTime(date) }
	for _, tc := range []struct {
		name, entry string
		dirty, open bool
		act         func(node Node, h Handle) error
	}{
		{"remove a file", "f", false, false, remove},
		{"remove a file with changes", "f", true, false, remove},
		{"remove a directory", "s", false, false, remove},
		{"set the time", "f", false, false, setTime},
		{"set the time with changes", "f", true, false, setTime},
		{"set the time at the close", "f", false, true, func(node Node, h Handle) error { return h.Close() }},
	} {
		for _, step := range []string{"dirmove", "dirmoved"} {
			t.Run(tc.name+" "+step, func(t *testing.T) {
				r, f, v := newHookVFS(t)
				putRemote(t, r, "top/a/f", old)
				require.NoError(t, r.Fremote.Mkdir(context.Background(), "top/a/s"))
				if tc.dirty {
					writeString(t, v, "top/a/f", changed)
				} else {
					_, err := v.ReadFile("top/a/f")
					require.NoError(t, err)
				}
				node, err := v.Stat("top/a/" + tc.entry)
				require.NoError(t, err)
				var h Handle
				if tc.open {
					h, err = v.OpenFile("top/a/f", os.O_RDWR, 0o600)
					require.NoError(t, err)
					_, err = h.ReadAt(make([]byte, 1), 0)
					require.NoError(t, err)
					require.NoError(t, node.SetModTime(date))
				}
				done := make(chan error, 1)
				f.hook = func(ctx context.Context, op, remote string) error {
					if op == "dirmoved" {
						putRemote(t, r, "top/a/f", "other")
						require.NoError(t, r.Fremote.Mkdir(ctx, "top/a/s"))
					}
					if op == step {
						go func() { done <- tc.act(node, h) }()
						time.Sleep(50 * time.Millisecond)
					}
					return nil
				}
				require.NoError(t, v.Rename("top", "new"))
				assert.NoError(t, <-done)
				f.hook = nil
				uploadNow(t, v)
				v.root.ForgetAll()
				_, remote := everyFile(t, v)
				want := map[string]string{"top/a/f": "other", "new/a/f": old}
				if tc.dirty {
					want["new/a/f"] = changed
				}
				if strings.HasPrefix(tc.name, "remove a file") {
					delete(want, "new/a/f")
				}
				assert.Equal(t, want, remote)
				_, err = r.Fremote.List(context.Background(), "top/a/s")
				assert.NoError(t, err)
				_, err = r.Fremote.List(context.Background(), "new/a/s")
				assert.Equal(t, tc.entry == "s", err != nil)
				if strings.HasPrefix(tc.name, "set") {
					for name, set := range map[string]bool{"new/a/f": true, "top/a/f": false} {
						o, err := r.Fremote.NewObject(context.Background(), name)
						require.NoError(t, err)
						assert.Equal(t, set, o.ModTime(context.Background()).Equal(date), name)
					}
				}
			})
		}
	}
}

// The file has its new name only in the mount until the directory is listed. If that
// fails, another file under the old name is left alone.
func TestRemoveAfterDirRenameWithoutListing(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	node, err := v.Stat("a/f")
	require.NoError(t, err)
	require.NoError(t, v.Rename("a", "b"))
	putRemote(t, r, "a/f", "other")
	refused := errors.New("refused")
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "list" {
			return refused
		}
		return nil
	}
	assert.ErrorIs(t, node.SetModTime(time.Now()), refused)
	assert.ErrorIs(t, node.Remove(), refused)
	f.hook = nil
	assert.NoError(t, node.Remove())
	assert.NoError(t, node.Remove())
	_, remote := everyFile(t, v)
	assert.Equal(t, map[string]string{"a/f": "other"}, remote)
}

// Another directory takes the place of an empty one while somebody waits to remove
// that one.
func TestRemoveReplacedDirectory(t *testing.T) {
	r, f, v := newHookVFS(t)
	for _, dir := range []string{"a", "b"} {
		require.NoError(t, r.Fremote.Mkdir(context.Background(), dir))
	}
	node, err := v.Stat("b")
	require.NoError(t, err)
	done := make(chan error, 1)
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmoved" {
			go func() { done <- node.Remove() }()
			time.Sleep(50 * time.Millisecond)
		}
		return nil
	}
	require.NoError(t, v.Rename("a", "b"))
	assert.ErrorIs(t, <-done, ENOENT)
	writeString(t, v, "b/f", "new")
	uploadNow(t, v)
	view, remote := everyFile(t, v)
	assert.Equal(t, map[string]string{"b/f": "new"}, view)
	assert.Equal(t, view, remote)
}

// A file is opened by its new name while the cache still has it under the one from
// before the rename of its directory. What is written then is kept.
func TestOpenBeforeCacheRename(t *testing.T) {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	putRemote(t, r, "a/s/first", "0123456789")
	for _, name := range []string{"a/f", "a/s/first"} {
		_, err := v.ReadFile(name)
		require.NoError(t, err)
	}
	node, err := v.Stat("a/s/first")
	require.NoError(t, err)
	first := node.(*File)
	node, err = v.Stat("a")
	require.NoError(t, err)
	a := node.(*Dir)
	a.mu.Lock()
	delete(a.items, "f") // nobody uses the file, only the cache has it
	a.mu.Unlock()

	first.mu.RLock() // the cache can't rename this one, which comes before the other
	renamed := make(chan error, 1)
	go func() { renamed <- v.Rename("a", "b") }()
	require.Eventually(t, func() bool { return a.Path() == "b" }, 10*time.Second, time.Millisecond)
	a.ForgetAll()
	node, err = a.Stat("f")
	require.NoError(t, err)
	opened := make(chan Handle, 1)
	go func() {
		h, err := node.Open(os.O_WRONLY)
		assert.NoError(t, err)
		opened <- h
	}()
	time.Sleep(50 * time.Millisecond)
	first.mu.RUnlock()
	require.NoError(t, <-renamed)
	h := <-opened
	_, err = h.Write([]byte("new"))
	require.NoError(t, err)
	require.NoError(t, h.Close())
	want := map[string]string{"b/f": "new3456789", "b/s/first": "0123456789"}
	view, _ := everyFile(t, v)
	assert.Equal(t, want, view)
	uploadNow(t, v)
	view, remote := everyFile(t, v)
	assert.Equal(t, want, view)
	assert.Equal(t, want, remote)
}

// A listing during the rename of a directory finds only some of the files, or the
// directory can't be read any more. The files are still found.
func TestStatDuringDirRename(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/f", "0123456789")
	node, err := v.Stat("a")
	require.NoError(t, err)
	a := node.(*Dir)
	_, err = a.Stat("f")
	require.NoError(t, err)
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmoved" {
			a.mu.Lock()
			defer a.mu.Unlock()
			assert.NoError(t, a._readDirFromEntries(nil, nil, time.Now(), 0))
			assert.Contains(t, a.items, "f")
			read := &dirRead{path: a.path, done: make(chan struct{})}
			assert.ErrorIs(t, a._mergeRead(read, nil, fmt.Errorf("failed to open directory: %w", os.ErrNotExist)), errDirReadInvalidated)
		}
		return nil
	}
	require.NoError(t, v.Rename("a", "b"))
	_, err = v.Stat("b/f")
	require.NoError(t, err)
}

// A close that can't upload the changes at once reports that. They are sent later.
func TestCloseQueuesFailedUpload(t *testing.T) {
	r, f, v := newHookVFS(t)
	v.Opt.WriteBack = 0 // the cache has these options too
	putRemote(t, r, "a/f", "0123456789")
	refused := errors.New("refused")
	var puts atomic.Int32
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "put" && puts.Add(1) == 1 {
			return refused
		}
		return nil
	}
	h, err := v.OpenFile("a/f", os.O_WRONLY|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	_, err = h.Write([]byte("new"))
	require.NoError(t, err)
	require.ErrorIs(t, h.Close(), refused)
	uploadNow(t, v)
	b, err := os.ReadFile(path.Join(r.FremoteName, "a/f")) // a close of the file would send it too
	require.NoError(t, err)
	assert.Equal(t, "new", string(b))
}

// A file that is still written gets its new name on the remote when that ends. By
// then its directory can have another one.
func TestDelayedRenameAfterDirRename(t *testing.T) {
	r := fstest.NewRun(t)
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeOff
	v := New(context.Background(), r.Fremote, &opt)
	t.Cleanup(v.Shutdown)
	putRemote(t, r, "t/other", "t/other")
	h, err := v.OpenFile("f", os.O_WRONLY|os.O_CREATE, 0o600)
	require.NoError(t, err)
	_, err = h.Write([]byte("0123456789"))
	require.NoError(t, err)
	require.NoError(t, v.Rename("f", "t/f"))
	require.NoError(t, v.Rename("t", "d"))
	require.NoError(t, h.Close())
	view, remote := everyFile(t, v)
	assert.Equal(t, map[string]string{"d/f": "0123456789", "d/other": "t/other"}, remote)
	assert.Equal(t, remote, view)
}

// A directory that is made while one above moves is made in the moved one, and so
// are the files in it.
func TestMkdirDuringDirRename(t *testing.T) {
	for _, step := range []string{"dirmove", "dirmoved"} {
		t.Run(step, func(t *testing.T) {
			r, f, v := newHookVFS(t)
			putRemote(t, r, "t/s/other", "t/s/other")
			node, err := v.Stat("t/s")
			require.NoError(t, err)
			made := make(chan error, 1)
			f.hook = func(ctx context.Context, op, remote string) error {
				if op == step {
					go func() {
						dir, err := node.(*Dir).Mkdir("new")
						if err == nil {
							assert.Equal(t, "d/s/new", dir.Path())
						}
						made <- err
					}()
					time.Sleep(20 * time.Millisecond)
				}
				return nil
			}
			require.NoError(t, v.Rename("t", "d"))
			require.NoError(t, <-made)
			writeString(t, v, "d/s/new/f", "new")
			uploadNow(t, v)
			view, remote := everyFile(t, v)
			assert.Equal(t, map[string]string{"d/s/other": "t/s/other", "d/s/new/f": "new"}, remote)
			assert.Equal(t, remote, view)
			_, err = v.Stat("t")
			assert.ErrorIs(t, err, ENOENT)
		})
	}
}

// rclone is killed after the remote has renamed a directory. A file in it was
// changed only during the rename, so nothing waited when that began.
func TestKillAfterChangeDuringDirRename(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "a/s/f", "old")
	node, err := v.Stat("a/s/f")
	require.NoError(t, err)
	killed := t.TempDir()
	f.hook = func(ctx context.Context, op, remote string) error {
		if op != "dirmoved" {
			return nil
		}
		h, err := node.Open(os.O_WRONLY | os.O_TRUNC)
		require.NoError(t, err)
		_, err = h.Write([]byte("new"))
		require.NoError(t, err)
		require.NoError(t, h.Close())
		return linkFiles(killed)
	}
	require.NoError(t, v.Rename("a", "b"))
	f.hook = nil
	require.NoError(t, config.SetCacheDir(killed)) // newHookVFS sets it back
	v = restartVFS(t, v)
	defer v.Shutdown()
	uploadNow(t, v)
	view, remote := everyFile(t, v)
	assert.Equal(t, map[string]string{"b/s/f": "new"}, remote)
	assert.Equal(t, remote, view)
}

// A remove by name finds the file also if its directory was never listed before and
// one above moves.
func TestRemoveNameDuringDirRename(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "t/s/f", "f")
	putRemote(t, r, "t/s/other", "other")
	node, err := v.Stat("t/s")
	require.NoError(t, err)
	removed := make(chan error, 1)
	f.hook = func(ctx context.Context, op, remote string) error {
		switch {
		case op == "dirmoved":
			go func() { removed <- node.(*Dir).RemoveName("f", false) }()
			time.Sleep(20 * time.Millisecond)
		case op == "list" && remote == "t/s":
			// The local backend leaves out what moves while it lists.
			return r.Fremote.Mkdir(ctx, remote)
		}
		return nil
	}
	require.NoError(t, v.Rename("t", "d"))
	require.NoError(t, <-removed)
	view, remote := everyFile(t, v)
	assert.Equal(t, map[string]string{"d/s/other": "other"}, remote)
	assert.Equal(t, remote, view)
}

// A new file is not in its directory before it is open. A rename of the directory
// before that takes it along, or its data stays under the old name.
func TestCreateBeforeDirRename(t *testing.T) {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "a/other", "other")
	node, err := v.Stat("a")
	require.NoError(t, err)
	dir := node.(*Dir)
	file, err := dir.Create("f", os.O_WRONLY|os.O_CREATE)
	require.NoError(t, err)
	require.NoError(t, v.Rename("a", "b"))
	h, err := file.Open(os.O_WRONLY | os.O_CREATE)
	require.NoError(t, err)
	_, err = h.Write([]byte("new"))
	require.NoError(t, err)
	require.NoError(t, h.Close())
	assert.Equal(t, "b/f", file.CachePath())
	require.NoError(t, v.Rename("b/f", "f"))
	want := map[string]string{"b/other": "other", "f": "new"}
	view, _ := everyFile(t, v)
	assert.Equal(t, want, view)
	uploadNow(t, v)
	view, remote := everyFile(t, v)
	assert.Equal(t, want, view)
	assert.Equal(t, want, remote)
}

// A new file that was not opened, or could not be, is not in its directory. One that
// was removed before stays so.
func TestCreateWithoutOpen(t *testing.T) {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "a/other", "other")
	node, err := v.Stat("a")
	require.NoError(t, err)
	dir := node.(*Dir)
	alone := func() {
		t.Helper()
		for range 2 {
			nodes, err := dir.ReadDirAll()
			require.NoError(t, err)
			require.Len(t, nodes, 1)
			_, err = dir.Stat("f")
			require.ErrorIs(t, err, ENOENT)
			v.root.ForgetAll()
		}
	}
	file, err := dir.Create("f", os.O_WRONLY|os.O_CREATE)
	require.NoError(t, err)
	alone()
	inTheWay := filepath.Join(v.cache.Stats()["path"].(string), "a")
	require.NoError(t, os.WriteFile(inTheWay, nil, 0600))
	_, err = file.Open(os.O_WRONLY | os.O_CREATE)
	require.Error(t, err)
	require.NoError(t, os.Remove(inTheWay))
	alone()
	file, err = dir.Create("f", os.O_WRONLY|os.O_CREATE)
	require.NoError(t, err)
	require.NoError(t, file.Remove())
	_, err = file.Open(os.O_WRONLY | os.O_CREATE)
	require.ErrorIs(t, err, ESTALE)
	alone()
	_, remote := everyFile(t, v)
	assert.Equal(t, map[string]string{"a/other": "other"}, remote)
}

// Directories change their names while files move between them, get changes and
// are uploaded. Like a kernel this keeps the nodes of the directories.
func TestRenameStress(t *testing.T) {
	for seed := range int64(4) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r, _, v := newHookVFS(t)
			upload := uploadNow
			if seed%2 == 1 {
				upload = waitForUploads                              // the queue does not stand still
				v.Opt.WriteBack = fs.Duration(20 * time.Millisecond) // the cache has these options too
			}
			var dirs []*Dir
			for i := range 6 {
				name := fmt.Sprintf("d%d/s", i/2)
				if i%2 == 0 {
					name = path.Dir(name)
				}
				putRemote(t, r, fmt.Sprint(name, "/f", i), "f")
			}
			for i := range 3 {
				for _, name := range []string{fmt.Sprint("d", i), fmt.Sprintf("d%d/s", i)} {
					node, err := v.Stat(name)
					require.NoError(t, err)
					dirs = append(dirs, node.(*Dir))
				}
			}
			where := make([]int, len(dirs))
			contents := make([]string, len(dirs))
			end := time.Now().Add(time.Second)
			var wg sync.WaitGroup
			wg.Go(func() {
				rnd := rand.New(rand.NewSource(seed))
				for time.Now().Before(end) {
					name := fmt.Sprint("d", rnd.Intn(3))
					assert.NoError(t, v.Rename(name, "moving"))
					assert.NoError(t, v.Rename("moving", name))
				}
			})
			for i := range dirs {
				where[i], contents[i] = i, "f"
				wg.Go(func() {
					rnd, leaf := rand.New(rand.NewSource(seed*100+int64(i))), fmt.Sprint("f", i)
					for n := 0; time.Now().Before(end); n++ {
						if contents[i] == "" {
							file, err := dirs[where[i]].Create(leaf, os.O_WRONLY|os.O_CREATE)
							if !assert.NoError(t, err) {
								return
							}
							h, err := file.Open(os.O_WRONLY | os.O_CREATE)
							if !assert.NoError(t, err) {
								return
							}
							contents[i] = fmt.Sprint(n)
							_, err = h.Write([]byte(contents[i]))
							assert.NoError(t, err)
							assert.NoError(t, h.Close())
							continue
						} else if rnd.Intn(5) == 0 {
							assert.NoError(t, dirs[where[i]].RemoveName(leaf, false))
							contents[i] = ""
							continue
						}
						if to := rnd.Intn(len(dirs)); n%2 == 0 {
							if assert.NoError(t, dirs[where[i]].Rename(leaf, leaf, dirs[to])) {
								where[i] = to
							}
							continue
						}
						node, err := dirs[where[i]].Stat(leaf)
						if !assert.NoError(t, err) {
							return
						}
						assert.NoError(t, node.SetModTime(fstest.Time("2001-02-03T04:05:06Z")))
						h, err := node.Open(os.O_WRONLY | os.O_TRUNC)
						if !assert.NoError(t, err) {
							return
						}
						contents[i] = strings.Repeat(fmt.Sprint(n, " "), rnd.Intn(500)+1)
						_, err = h.Write([]byte(contents[i]))
						assert.NoError(t, err)
						assert.NoError(t, h.Close())
					}
				})
			}
			wg.Wait()
			want := map[string]string{}
			for i, at := range where {
				if contents[i] == "" {
					continue // removed, and stays so
				}
				want[fmt.Sprintf("%s/f%d", dirs[at].Path(), i)] = contents[i]
			}
			view, _ := everyFile(t, v)
			assert.Equal(t, want, view)
			upload(t, v)
			view, remote := everyFile(t, v)
			assert.Equal(t, want, view)
			assert.Equal(t, want, remote)
		})
	}
}

// The upload of a file whose directory was renamed has begun, which tells the cache
// what is on the remote, but not the directory tree. A rename of the file still
// takes the version on the remote along, and its removal removes that.
func TestFileRenameDuringUploadAfterDirRename(t *testing.T) {
	for name, change := range map[string]func(v *VFS) error{
		"rename": func(v *VFS) error { return v.Rename("b/f", "c/f") },
		"remove": func(v *VFS) error { return v.Remove("b/f") },
	} {
		t.Run(name, func(t *testing.T) {
			r, f, v := newHookVFS(t)
			putRemote(t, r, "a/f", "0123456789")
			putRemote(t, r, "c/other", "other")
			h, err := v.OpenFile("a/f", os.O_RDWR, 0o600)
			require.NoError(t, err)
			_, err = h.WriteAt([]byte("B"), 1)
			require.NoError(t, err)
			reading := make(chan struct{})
			var once sync.Once
			f.hook = func(ctx context.Context, op, remote string) error {
				switch op + " " + remote {
				case "open a/f":
					return fserrors.FatalError(errors.New("the rest can't be read now"))
				case "open b/f":
					once.Do(func() { close(reading) })
					time.Sleep(50 * time.Millisecond) // the change stops the upload meanwhile
				}
				return nil
			}
			require.NoError(t, h.Close())
			require.NoError(t, v.Rename("a", "b"))
			for _, queued := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
				require.NoError(t, v.cache.QueueSetExpiry(queued.ID, time.Now(), 0))
			}
			node, err := v.Stat("b/f")
			require.NoError(t, err)
			file := node.(*File)
			file.mu.Lock()
			file.o = nil // so it is if the directory was listed before the file had its new path
			file.mu.Unlock()
			<-reading
			require.NoError(t, change(v))
			uploadNow(t, v)
			_, remote := everyFile(t, v)
			want := map[string]string{"c/other": "other"}
			if name == "rename" {
				want["c/f"] = "0B23456789"
			}
			assert.Equal(t, want, remote)
		})
	}
}
