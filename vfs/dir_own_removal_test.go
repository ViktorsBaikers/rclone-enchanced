package vfs

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// removalFs is a remote with scoped events and IDs, as TelDrive. onRemove runs
// after an entry was removed and decides the result.
type removalFs struct {
	fs.Fs
	features fs.Features
	notify   func(fs.ChangeScope) error
	lists    int
	onRemove func() error
}

type removalObject struct {
	fs.Object
	f *removalFs
}

func (o *removalObject) ID() string { return "id of " + o.Remote() }

func (o *removalObject) Remove(ctx context.Context) error {
	if err := o.Object.Remove(ctx); err != nil {
		return err
	}
	return o.f.onRemove()
}

func (f *removalFs) Features() *fs.Features { return &f.features }

func (f *removalFs) Rmdir(ctx context.Context, dir string) error {
	if err := f.Fs.Rmdir(ctx, dir); err != nil {
		return err
	}
	return f.onRemove()
}

func (f *removalFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, dir)
	if dir == "dir" {
		f.lists++
	}
	for i, entry := range entries {
		switch x := entry.(type) {
		case fs.Object:
			entries[i] = &removalObject{x, f}
		case fs.Directory:
			entries[i] = fs.NewDirCopy(ctx, x).SetID("id of " + x.Remote())
		}
	}
	return entries, err
}

// newRemovalVFS serves the folder "dir" with "a", "b" and "sub/".
func newRemovalVFS(t *testing.T) (*VFS, *removalFs) {
	t.Helper()
	r := fstest.NewRun(t)
	ctx := t.Context()
	r.WriteObject(ctx, "dir/a", "a", time.Now())
	r.WriteObject(ctx, "dir/b", "b", time.Now())
	require.NoError(t, r.Fremote.Mkdir(ctx, "dir/sub"))
	f := &removalFs{Fs: r.Fremote, features: *r.Fremote.Features(), onRemove: func() error { return nil }}
	f.features.ListP, f.features.ListR = nil, nil
	f.features.ScopedChangeNotify = func(_ context.Context, notify func(fs.ChangeScope) error, poll <-chan time.Duration) {
		f.notify = notify
		go func() {
			for range poll {
			}
		}()
	}
	opt := vfscommon.Opt
	v := New(context.Background(), f, &opt)
	t.Cleanup(func() { cleanupVFS(t, v) })
	return v, f
}

// The event of a removal by the VFS itself does not make the folder be read
// again, but only if that event reports nothing else.
func TestDirOwnRemovalKeepsListing(t *testing.T) {
	event := func(id, remote string) fs.ChangeScope {
		return fs.ChangeScope{Parents: []string{"dir"}, RemovedID: id, RemovedPath: remote}
	}
	own := event("id of dir/a", "dir/a")
	failed := errors.New("failed")
	for _, test := range []struct {
		name   string
		leaf   string
		during func(t *testing.T, v *VFS, f *removalFs) error // while the server removes
		after  func(t *testing.T, v *VFS, f *removalFs)
		want   []string
		lists  int
	}{
		{name: "event first", during: func(t *testing.T, _ *VFS, f *removalFs) error { return f.notify(own) }},
		{name: "answer first", after: func(t *testing.T, _ *VFS, f *removalFs) { require.NoError(t, f.notify(own)) }},
		{name: "folder", leaf: "sub", want: []string{"a", "b"}, after: func(t *testing.T, _ *VFS, f *removalFs) {
			scope := event("id of dir/sub", "dir/sub")
			scope.Subtrees = []string{"dir/sub"}
			require.NoError(t, f.notify(scope))
		}},
		{name: "event without entry", lists: 1, after: func(t *testing.T, _ *VFS, f *removalFs) {
			require.NoError(t, f.notify(fs.ChangeScope{Parents: []string{"dir"}}))
		}},
		{name: "moved before", lists: 1, after: func(t *testing.T, _ *VFS, f *removalFs) {
			require.NoError(t, f.notify(event("id of dir/a", "dir/renamed")))
		}},
		{name: "another entry of that name", lists: 1, after: func(t *testing.T, _ *VFS, f *removalFs) {
			require.NoError(t, f.notify(event("id of another", "dir/a")))
		}},
		{name: "removed again after a restore", lists: 1, after: func(t *testing.T, _ *VFS, f *removalFs) {
			require.NoError(t, f.notify(own))
			require.NoError(t, f.notify(own))
		}},
		{name: "events lost", lists: 1, after: func(t *testing.T, v *VFS, f *removalFs) {
			require.NoError(t, f.notify(fs.ChangeScope{All: true}))
			_, err := v.ReadDir("dir")
			require.NoError(t, err)
			f.lists = 0
			require.NoError(t, f.notify(own))
		}},
		{name: "event, then error", lists: 1, during: func(t *testing.T, _ *VFS, f *removalFs) error {
			require.NoError(t, f.notify(own))
			return failed
		}},
		{name: "error, then event", lists: 1, during: func(*testing.T, *VFS, *removalFs) error { return failed },
			after: func(t *testing.T, _ *VFS, f *removalFs) { require.NoError(t, f.notify(own)) }},
		{name: "folder read anew during the removal", lists: 1, during: func(t *testing.T, v *VFS, f *removalFs) error {
			// The entry of the listing is another node now, which stays.
			d := v.root.cachedDir("dir")
			d.mu.Lock()
			d.items["a"] = newFile(d, d.path, nil, "a")
			d.mu.Unlock()
			return f.notify(own)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			v, f := newRemovalVFS(t)
			f.onRemove = func() error {
				if test.during == nil {
					return nil
				}
				return test.during(t, v, f)
			}
			leaf, want := test.leaf, test.want
			if leaf == "" {
				leaf, want = "a", []string{"b", "sub"}
			}
			node, err := v.Stat("dir/" + leaf)
			require.NoError(t, err)
			f.lists = 0
			if err := node.Remove(); err != nil {
				require.ErrorIs(t, err, failed)
			}
			if test.after != nil {
				test.after(t, v, f)
			}
			infos, err := v.ReadDir("dir")
			require.NoError(t, err)
			var names []string
			for _, info := range infos {
				names = append(names, info.Name())
			}
			require.ElementsMatch(t, want, names)
			require.Equal(t, test.lists, f.lists)
		})
	}
}

// A file removed through a folder that is not the one in use any more is not
// kept in the listing of the other.
func TestDirOwnRemovalThroughOldFolder(t *testing.T) {
	v, f := newRemovalVFS(t)
	node, err := v.Stat("dir/a")
	require.NoError(t, err)
	old := v.root.cachedDir("dir")
	current := newDir(v, f, v.root, old.entry)
	items, err := current.ReadDirAll()
	require.NoError(t, err)
	require.Len(t, items, 3)
	require.NoError(t, node.Remove())
	require.NoError(t, f.notify(fs.ChangeScope{Parents: []string{"dir"}, RemovedID: "id of dir/a", RemovedPath: "dir/a"}))
	items, err = current.ReadDirAll()
	require.NoError(t, err)
	require.Len(t, items, 2)
}

// A listing under way during the removal may be older than it, so it is
// repeated.
func TestDirOwnRemovalCrossesListing(t *testing.T) {
	v, f := newRemovalVFS(t)
	node, err := v.Stat("dir/a")
	require.NoError(t, err)
	d := v.root.cachedDir("dir")
	d.mu.RLock()
	_, _, epoch := d._readState(time.Now())
	d.mu.RUnlock()
	require.NoError(t, node.Remove())
	require.NoError(t, f.notify(fs.ChangeScope{Parents: []string{"dir"}, RemovedID: "id of dir/a", RemovedPath: "dir/a"}))
	require.False(t, v.namespace._joinable(&dirRead{path: "dir", epoch: epoch}, "dir"))
}

// A removal can be without an event, because another client was faster. When
// that client restores the file and removes it again, this is not our removal.
func TestDirRemovalWithoutEventIsForgotten(t *testing.T) {
	v, f := newRemovalVFS(t)
	ctx := t.Context()
	names := func() (names []string) {
		infos, err := v.ReadDir("dir")
		require.NoError(t, err)
		for _, info := range infos {
			names = append(names, info.Name())
		}
		return names
	}
	node, err := v.Stat("dir/a")
	require.NoError(t, err)
	require.NoError(t, node.Remove())

	o, err := f.Put(ctx, strings.NewReader("x"), object.NewStaticObjectInfo("dir/a", time.Now(), 1, true, nil, nil))
	require.NoError(t, err)
	require.NoError(t, f.notify(fs.ChangeScope{Parents: []string{"dir"}}))
	require.Equal(t, []string{"a", "b", "sub"}, names())

	require.NoError(t, o.Remove(ctx))
	require.NoError(t, f.notify(fs.ChangeScope{Parents: []string{"dir"}, RemovedID: "id of dir/a", RemovedPath: "dir/a"}))
	require.Equal(t, []string{"b", "sub"}, names())
}
