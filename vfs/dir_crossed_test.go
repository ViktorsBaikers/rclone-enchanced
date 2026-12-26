package vfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// crossedListFs is a remote with scoped events, as TelDrive. An event for dir
// arrives during each of the next crossings listings of it; before runs first.
type crossedListFs struct {
	fs.Fs
	features  fs.Features
	notify    func(fs.ChangeScope) error
	dir       string
	crossings int
	lists     int
	before    func()
}

func (f *crossedListFs) Features() *fs.Features { return &f.features }

func (f *crossedListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, dir)
	if dir != f.dir {
		return entries, err
	}
	f.lists++
	if f.crossings > 0 {
		f.crossings--
		if f.before != nil {
			f.before()
		}
		if err := f.notify(fs.ChangeScope{Parents: []string{dir}}); err != nil {
			return nil, err
		}
	}
	return entries, err
}

// Rmdir checks again, as TelDrive does.
func (f *crossedListFs) Rmdir(ctx context.Context, dir string) error {
	if entries, err := f.Fs.List(ctx, dir); err != nil || len(entries) > 0 {
		return cmp.Or(err, fs.ErrorDirectoryNotEmpty)
	}
	return f.Fs.Rmdir(ctx, dir)
}

// newCrossedVFS serves the folder "dir" with "sub/" and "old", whose listing
// is stale and crossed the next crossings times.
func newCrossedVFS(t *testing.T, crossings int) (*VFS, *crossedListFs, *fstest.Run) {
	t.Helper()
	r := fstest.NewRun(t)
	ctx := t.Context()
	r.WriteObject(ctx, "dir/old", "old", time.Now())
	require.NoError(t, r.Fremote.Mkdir(ctx, "dir/sub"))
	f := &crossedListFs{Fs: r.Fremote, features: *r.Fremote.Features(), dir: "dir"}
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
	v.dirReadWait = func(time.Duration) {}
	_, err := v.ReadDir("dir/sub")
	require.NoError(t, err)
	require.NoError(t, f.notify(fs.ChangeScope{Subtrees: []string{"dir"}}))
	f.lists, f.crossings = 0, crossings
	return v, f, r
}

// Every operation on a folder repeats a read of it that crossed an event, as
// often as a listing does: rm -rf changes the folder that it reads.
func TestDirOperationsRepeatCrossedRead(t *testing.T) {
	for _, test := range []struct {
		name, dir string
		run       func(v *VFS, d *Dir) error
	}{
		{"remove folder", "dir/sub", func(_ *VFS, d *Dir) error { return d.cachedDir("sub").Remove() }},
		{"remove entry", "dir", func(_ *VFS, d *Dir) error { return d.RemoveName("old", false) }},
		{"rename", "dir", func(_ *VFS, d *Dir) error { return d.Rename("old", "new", d) }},
		{"create", "dir", func(_ *VFS, d *Dir) error { _, err := d.Create("new", 0); return err }},
		{"mkdir", "dir", func(_ *VFS, d *Dir) error { _, err := d.Mkdir("new"); return err }},
		{"refresh by rc", "dir", func(v *VFS, _ *Dir) error {
			out, err := rcRefresh(context.Background(), rc.Params{"fs": fs.ConfigString(v.f), "dir": "dir/sub"})
			if err != nil {
				return err
			}
			if got := out["result"].(map[string]string)["dir/sub"]; got != "OK" {
				return errors.New(got)
			}
			return nil
		}},
	} {
		for crossings := range maxDirReadRetries + 1 {
			t.Run(fmt.Sprint(test.name, " ", crossings), func(t *testing.T) {
				v, f, _ := newCrossedVFS(t, crossings)
				f.dir = test.dir
				err := test.run(v, v.root.cachedDir("dir"))
				if crossings < maxDirReadRetries {
					require.NoError(t, err)
					require.Equal(t, crossings+1, f.lists)
				} else {
					require.ErrorContains(t, err, errDirReadInvalidated.Error())
					require.Equal(t, maxDirReadRetries, f.lists)
				}
			})
		}
	}
}

// A file that another client adds during the emptiness check keeps the folder.
func TestDirRemoveKeepsFolderFilledDuringCheck(t *testing.T) {
	for crossings := 1; crossings <= maxDirReadRetries; crossings++ {
		t.Run(fmt.Sprint(crossings), func(t *testing.T) {
			v, f, r := newCrossedVFS(t, crossings)
			f.dir = "dir/sub"
			f.before = func() { r.WriteObject(context.Background(), "dir/sub/foreign", "foreign", time.Now()) }
			err := v.root.cachedDir("dir/sub").Remove()
			if crossings < maxDirReadRetries {
				require.ErrorIs(t, err, ENOTEMPTY)
			} else {
				require.ErrorIs(t, err, errDirReadInvalidated)
			}
			_, err = r.Fremote.NewObject(t.Context(), "dir/sub/foreign")
			require.NoError(t, err)
		})
	}
}

// A folder that another client filled without the VFS knowing is not empty,
// which is not an I/O error.
func TestDirRemoveReportsFilledFolder(t *testing.T) {
	v, _, r := newCrossedVFS(t, 0)
	_, err := v.ReadDir("dir/sub")
	require.NoError(t, err)
	r.WriteObject(t.Context(), "dir/sub/foreign", "foreign", time.Now())
	require.Equal(t, ENOTEMPTY, v.root.cachedDir("dir/sub").Remove())
}
