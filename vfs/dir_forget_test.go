package vfs

import (
	"context"
	"errors"
	"os"
	"path"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newForgetVFS returns a VFS with scoped events which does not send its files.
func newForgetVFS(t *testing.T) (*lateListFs, *VFS) {
	r := fstest.NewRun(t)
	ctx := context.Background()
	r.WriteObject(ctx, "src", "src", time.Now())
	r.WriteObject(ctx, "top/dir/old", "old", time.Now())
	require.NoError(t, r.Fremote.Mkdir(ctx, "srcdir"))
	f := &lateListFs{Fs: r.Fremote, features: *r.Fremote.Features(), taken: make(chan struct{})}
	f.features.ListP, f.features.ListR = nil, nil
	f.features.ScopedChangeNotify = func(_ context.Context, _ func(fs.ChangeScope) error, poll <-chan time.Duration) {
		go func() {
			for range poll {
			}
		}()
	}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(time.Hour)
	v := New(ctx, f, &opt)
	t.Cleanup(func() { // without waiting for the files
		assert.NoError(t, v.CleanUp())
		v.Shutdown()
	})
	return f, v
}

func statDir(t *testing.T, v *VFS, name string) *Dir {
	node, err := v.Stat(name)
	require.NoError(t, err)
	require.True(t, node.IsDir())
	return node.(*Dir)
}

// putFile writes the file name into dir as the mount does, with the folder that
// the kernel holds.
func putFile(dir *Dir, name string, flags int) error {
	file, err := dir.Create(name, flags)
	if err != nil {
		return err
	}
	fd, err := file.Open(flags)
	if err != nil {
		return err
	}
	_, err = fd.Write([]byte("longer"))
	return errors.Join(err, fd.Close())
}

// What is put into a folder by somebody who has held it since before its
// contents became stale is in the folder that everybody else sees. The kernel
// holds the working directory of a program so.
func TestDirForgetKeepsHeldFolder(t *testing.T) {
	put := func(t *testing.T, dir *Dir, name string, flags int) {
		require.NoError(t, putFile(dir, name, flags))
	}
	stale := func(t *testing.T, v *VFS, scope fs.ChangeScope) { require.NoError(t, v.namespace.invalidate(scope)) }
	for _, change := range []struct {
		name   string
		moved  string // name of top afterwards
		change func(t *testing.T, v *VFS)
	}{
		{"forget", "top", func(t *testing.T, v *VFS) { v.root.ForgetAll() }},
		{"forget_path", "top", func(t *testing.T, v *VFS) { v.root.ForgetPath("top", fs.EntryDirectory) }},
		{"idle", "top", func(t *testing.T, v *VFS) {
			v.root.mu.Lock()
			v.root.read = time.Time{}
			v.root.mu.Unlock()
			v.root.cacheCleanup()
		}},
		{"poll", "top", func(t *testing.T, v *VFS) { v.root.changeNotify("top/dir", fs.EntryDirectory) }},
		{"event", "top", func(t *testing.T, v *VFS) {
			stale(t, v, fs.ChangeScope{Parents: []string{"", "top"}, Subtrees: []string{"top"}})
		}},
		{"outage", "top", func(t *testing.T, v *VFS) { stale(t, v, fs.ChangeScope{All: true}) }},
		{"refresh", "top", func(t *testing.T, v *VFS) { require.NoError(t, v.root.refreshTree()) }},
		{"rename_parent", "moved", func(t *testing.T, v *VFS) { require.NoError(t, v.Rename("top", "moved")) }},
	} {
		for _, use := range []struct {
			name string
			size int64 // of the file "name", -1: a folder
			use  func(t *testing.T, v *VFS, dir *Dir)
		}{
			{"create", 6, func(t *testing.T, v *VFS, dir *Dir) { put(t, dir, "create", os.O_WRONLY|os.O_CREATE) }},
			{"old", 6, func(t *testing.T, v *VFS, dir *Dir) { put(t, dir, "old", os.O_WRONLY) }},
			{"mkdir", -1, func(t *testing.T, v *VFS, dir *Dir) {
				_, err := dir.Mkdir("mkdir")
				require.NoError(t, err)
			}},
			{"rename", 3, func(t *testing.T, v *VFS, dir *Dir) { require.NoError(t, v.root.Rename("src", "rename", dir)) }},
			{"rename_folder", -1, func(t *testing.T, v *VFS, dir *Dir) {
				require.NoError(t, v.root.Rename("srcdir", "rename_folder", dir))
			}},
		} {
			t.Run(change.name+"/"+use.name, func(t *testing.T) {
				_, v := newForgetVFS(t)
				dir := statDir(t, v, "top/dir")
				_, err := dir.ReadDirAll()
				require.NoError(t, err)

				change.change(t, v)
				where := change.moved + "/dir"
				_, err = v.Stat(where + "/old") // somebody else looks
				require.NoError(t, err)
				use.use(t, v, dir)

				assert.Same(t, dir, statDir(t, v, where))
				node, err := v.Stat(path.Join(where, use.name))
				require.NoError(t, err)
				assert.Equal(t, path.Join(where, use.name), node.Path())
				if use.size >= 0 {
					assert.Equal(t, use.size, node.Size())
				} else {
					assert.True(t, node.IsDir())
				}
			})
		}
	}
}

// The same when the forget comes while the program waits for the listing in
// which it looks for the name.
func TestDirForgetDuringCreate(t *testing.T) {
	f, v := newForgetVFS(t)
	dir := statDir(t, v, "top/dir")
	f.late, f.hold = "top/dir", make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- putFile(dir, "new", os.O_WRONLY|os.O_CREATE) }()
	<-f.taken
	hold := f.hold
	f.hold = nil
	v.root.ForgetAll()
	close(hold)
	require.NoError(t, <-done)
	_, err := v.Stat("top/dir/new")
	require.NoError(t, err)
}

// The folders that a forget keeps go with the next listing, if they are gone on
// the remote, and are not kept twice.
func TestDirForgetDropsGoneFolder(t *testing.T) {
	f, v := newForgetVFS(t)
	dir := statDir(t, v, "top/dir")
	for range 100 {
		v.root.ForgetAll()
		require.Same(t, dir, statDir(t, v, "top/dir"))
	}
	v.root.ForgetAll()
	require.NoError(t, operations.Purge(context.Background(), f.Fs, "top"))
	_, err := v.Stat("top/dir")
	require.ErrorIs(t, err, ENOENT)
	folders := 0
	v.root.walk(func(*Dir) { folders++ })
	require.Equal(t, 2, folders) // the root and srcdir
}

// A folder that another client removed stays while a file in it is not sent.
func TestDirGoneFolderKeepsUnsentFile(t *testing.T) {
	f, v := newForgetVFS(t)
	require.NoError(t, v.WriteFile("top/dir/new", []byte("new"), 0o600))
	require.NoError(t, operations.Purge(context.Background(), f.Fs, "top"))
	for range 2 {
		require.NoError(t, v.namespace.invalidate(fs.ChangeScope{Parents: []string{""}, Subtrees: []string{"top"}}))
		node, err := v.Stat("top/dir/new")
		require.NoError(t, err)
		require.Equal(t, int64(3), node.Size())
		_, err = v.Stat("top/dir/old")
		require.ErrorIs(t, err, ENOENT)
	}
	require.NoError(t, v.Remove("top/dir/new"))
	require.NoError(t, v.namespace.invalidate(fs.ChangeScope{Parents: []string{"", "top", "top/dir"}}))
	_, err := v.Stat("top")
	require.ErrorIs(t, err, ENOENT)
	require.False(t, v.root.hasVirtual())
}

// A name that the mount moves or removes is gone, also if the folder is
// forgotten and listed again before the remote has made the change.
func TestDirForgetDuringChange(t *testing.T) {
	for _, tc := range []struct {
		name, old string
		change    func(v *VFS) error
	}{
		{"rename", "top/dir/old", func(v *VFS) error { return v.Rename("top/dir/old", "top/dir/new") }},
		{"move", "top/dir/old", func(v *VFS) error { return v.Rename("top/dir/old", "top/new") }},
		{"rename_folder", "top/dir", func(v *VFS) error { return v.Rename("top/dir", "top/new") }},
		{"move_folder", "top/dir", func(v *VFS) error { return v.Rename("top/dir", "new") }},
		{"remove", "top/dir/old", func(v *VFS) error { return v.Remove("top/dir/old") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f, v := newHookVFS(t)
			r.WriteObject(t.Context(), "top/dir/old", "old", time.Now())
			f.hook = func(_ context.Context, op, _ string) error {
				if op != "move" && op != "dirmove" && op != "remove" {
					return nil
				}
				v.root.ForgetAll()
				_, err := v.Stat(tc.old)
				return err
			}
			require.NoError(t, tc.change(v))
			_, err := v.Stat(tc.old)
			require.ErrorIs(t, err, ENOENT)
		})
	}
}
