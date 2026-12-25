package vfs

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowListFs answers the listings of slow late: each hands its release to
// taken, if that is set, and waits for it.
type slowListFs struct {
	fs.Fs
	features fs.Features
	slow     string
	taken    atomic.Pointer[chan chan struct{}]
	lists    atomic.Int32 // of slow
}

func (f *slowListFs) Features() *fs.Features { return &f.features }

func (f *slowListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, dir)
	if dir == f.slow {
		f.lists.Add(1)
		if taken := f.taken.Load(); taken != nil {
			release := make(chan struct{})
			*taken <- release
			<-release
		}
	}
	return entries, err
}

// eachSlowVFS runs fn with a remote with scoped events, as TelDrive, and with
// one without. It has p/slow/old, p/next/file and other/file.
func eachSlowVFS(t *testing.T, fn func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS)) {
	for _, scoped := range []bool{true, false} {
		t.Run(fmt.Sprintf("scoped=%v", scoped), func(t *testing.T) {
			r := fstest.NewRun(t)
			for _, name := range []string{"p/slow/old", "p/next/file", "other/file"} {
				r.WriteObject(context.Background(), name, "x", t1)
			}
			f := &slowListFs{Fs: r.Fremote, features: *r.Fremote.Features(), slow: "p/slow"}
			f.features.ListP, f.features.ListR = nil, nil
			f.features.ScopedChangeNotify = nil
			if scoped {
				f.features.ScopedChangeNotify = func(_ context.Context, _ func(fs.ChangeScope) error, poll <-chan time.Duration) {
					go func() {
						for range poll {
						}
					}()
				}
			}
			opt := vfscommon.Opt
			v := New(context.Background(), f, &opt)
			t.Cleanup(func() { cleanupVFS(t, v) })
			v.dirReadWait = func(time.Duration) {}
			_, err := v.Stat("p/slow")
			require.NoError(t, err)
			fn(t, r, f, v)
		})
	}
}

func slowNames(t *testing.T, v *VFS) (names []string) {
	infos, err := v.ReadDir("p/slow")
	assert.NoError(t, err)
	for _, info := range infos {
		names = append(names, info.Name())
	}
	slices.Sort(names)
	return names
}

func inTime(t *testing.T, what string, fn func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		require.NoError(t, err, what)
	case <-time.After(5 * time.Second):
		t.Error(what, "waits for the slow folder")
	}
}

// While one folder is being listed, everything beside it goes on, and all who
// want that folder share one request.
func TestSlowListingHoldsUpNobody(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		taken := make(chan chan struct{}, 20)
		f.taken.Store(&taken)
		var readers sync.WaitGroup
		for i := range 10 {
			readers.Go(func() {
				if i%2 == 0 {
					_, err := v.Stat("p/slow/old")
					assert.NoError(t, err)
				} else {
					assert.Equal(t, []string{"old"}, slowNames(t, v))
				}
			})
		}
		release := <-taken
		f.taken.Store(nil)
		defer readers.Wait()
		defer close(release)
		inTime(t, "ls of the parent", func() error { _, err := v.ReadDir("p"); return err })
		inTime(t, "stat of the folder", func() error { _, err := v.Stat("p/slow"); return err })
		inTime(t, "stat in a neighbour", func() error { _, err := v.Stat("p/next/file"); return err })
		inTime(t, "ls elsewhere", func() error { _, err := v.ReadDir("other"); return err })
		inTime(t, "mkdir", func() error { return v.Mkdir("p/new", 0o777) })
		inTime(t, "rename", func() error { return v.Rename("other/file", "p/next/moved") })
		inTime(t, "cleanup", func() error { v.root.cacheCleanup(); return nil })
		inTime(t, "stats", func() error { v.Stats(); return nil })
		inTime(t, "forget", func() error { v.root.cachedDir("p/next").ForgetAll(); return nil })
		time.Sleep(20 * time.Millisecond)
		assert.EqualValues(t, 1, f.lists.Load(), "requests")
	})
}

// What another client did before a forget or a refresh is seen after it, also
// if an older listing was under way, whose readers get their answer.
func TestForgetDuringListing(t *testing.T) {
	call := func(v *VFS, name string, in rc.Params) error {
		in["fs"] = fs.ConfigString(v.f)
		_, err := rc.Calls.Get(name).Fn(context.Background(), in)
		return err
	}
	for _, test := range []struct {
		name     string
		oldLast  bool // the older listing ends after the one of the refresh
		requests int32
		forget   func(v *VFS) error
	}{
		{"all", false, 2, func(v *VFS) error { v.root.ForgetAll(); return nil }},
		{"folder", false, 2, func(v *VFS) error { return call(v, "vfs/forget", rc.Params{"dir": "p/slow"}) }},
		{"file", false, 2, func(v *VFS) error { return call(v, "vfs/forget", rc.Params{"file": "p/slow/new"}) }},
		{"refresh", false, 2, func(v *VFS) error { return call(v, "vfs/refresh", rc.Params{"dir": "p/slow"}) }},
		{"refresh overtakes", true, 2, func(v *VFS) error { return call(v, "vfs/refresh", rc.Params{"dir": "p/slow"}) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
				taken := make(chan chan struct{}, 20)
				f.taken.Store(&taken)
				first := make(chan struct{})
				go func() { defer close(first); slowNames(t, v) }()
				release := <-taken
				f.taken.Store(nil)
				r.WriteObject(context.Background(), "p/slow/new", "x", t1)
				done := make(chan error, 1)
				go func() { done <- test.forget(v) }()
				if test.oldLast {
					select {
					case err := <-done:
						assert.NoError(t, err)
					case <-time.After(2 * time.Second):
						t.Error("the refresh waits for the older listing")
					}
				} else {
					time.Sleep(50 * time.Millisecond)
				}
				close(release)
				<-first
				if !test.oldLast {
					assert.NoError(t, <-done)
				}
				assert.Equal(t, []string{"new", "old"}, slowNames(t, v))
				assert.Equal(t, []string{"new", "old"}, slowNames(t, v))
				assert.Equal(t, test.requests, f.lists.Load(), "requests")
			})
		})
	}
}

// A listing of the top folder during the refresh of the tree does not make the
// refresh worthless for the folders below.
func TestListingDuringTreeRefresh(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		taken := make(chan chan struct{}, 20)
		f.taken.Store(&taken)
		done := make(chan error, 1)
		go func() { done <- v.root.readDirTree() }()
		release := <-taken
		f.taken.Store(nil)
		r.WriteObject(context.Background(), "later", "x", t1)
		require.NoError(t, v.root.readDir())
		close(release)
		require.NoError(t, <-done)
		_, err := v.Stat("later")
		require.NoError(t, err, "undone by the older tree")
		require.Equal(t, []string{"old"}, slowNames(t, v))
		require.EqualValues(t, 1, f.lists.Load(), "requests")
	})
}

// What the mount changes in a folder during its listing is not undone by the
// older answer.
func TestOwnChangeDuringListing(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		for _, name := range []string{"p/slow/deleted", "p/slow/moved"} {
			r.WriteObject(context.Background(), name, "x", t1)
		}
		require.Equal(t, []string{"deleted", "moved", "old"}, slowNames(t, v))
		slow := v.root.cachedDir("p/slow")
		slow.invalidateDir("p/slow")
		taken := make(chan chan struct{}, 20)
		f.taken.Store(&taken)
		readers := make(chan []string, 2)
		for range cap(readers) {
			go func() { readers <- slowNames(t, v) }()
		}
		release := <-taken
		f.taken.Store(nil)

		slow.mu.Lock()
		deleted := slow.items["deleted"]
		slow.mu.Unlock()
		inTime(t, "delete", deleted.Remove)
		node, err := v.Stat("p/next")
		require.NoError(t, err)
		next := node.(*Dir)
		inTime(t, "rename in", func() error { return next.Rename("file", "in", slow) })
		// These look up a name in the folder, so they wait for its listing.
		later := make(chan error, 2)
		go func() { later <- slow.Rename("moved", "away", next) }()
		go func() { _, err := slow.Mkdir("dir"); later <- err }()
		close(release)
		for range cap(readers) {
			names := <-readers
			require.NotContains(t, names, "deleted")
			require.Contains(t, names, "in")
		}
		for range cap(later) {
			require.NoError(t, <-later)
		}
		want := []string{"dir", "in", "old"}
		require.Equal(t, want, slowNames(t, v))
	})
}

// A listing overtaken by a later one stays overtaken after a forget: it does
// not show the folder without a file which the mount created meanwhile.
func TestForgetKeepsListingOvertaken(t *testing.T) {
	eachSlowVFS(t, func(t *testing.T, r *fstest.Run, f *slowListFs, v *VFS) {
		require.Equal(t, []string{"old"}, slowNames(t, v))
		slow := v.root.cachedDir("p/slow")
		v.root.invalidateDir("p/slow")
		taken := make(chan chan struct{}, 20)
		f.taken.Store(&taken)
		older := make(chan []string, 1)
		go func() { older <- slowNames(t, v) }()
		release := <-taken
		f.taken.Store(nil)
		next, err := v.Stat("p/next")
		require.NoError(t, err)
		inTime(t, "rename in", func() error { return next.(*Dir).Rename("file", "in", slow) })
		v.root.invalidateDir("p/slow")
		require.Equal(t, []string{"in", "old"}, slowNames(t, v))
		slow.ForgetAll()
		close(release)
		require.Equal(t, []string{"in", "old"}, <-older)
		require.Equal(t, []string{"in", "old"}, slowNames(t, v))
	})
}
