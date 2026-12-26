package vfs

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lateListFs is a remote with scoped events, as TelDrive, whose listings of
// late are handed over late when hold is set.
type lateListFs struct {
	fs.Fs
	features fs.Features
	hold     chan struct{} // nil: do not hold
	taken    chan struct{}
	late     string
	lists    int
}

func (f *lateListFs) Features() *fs.Features { return &f.features }

func (f *lateListFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.Fs.List(ctx, dir)
	if dir == "" {
		f.lists++
	}
	if hold := f.hold; hold != nil && dir == f.late {
		f.taken <- struct{}{}
		<-hold
	}
	return entries, err
}

// What the mount itself changes in a folder while a listing of it is on its
// way is still there after the older listing arrived, which is read once.
func TestDirListingKeepsOwnChanges(t *testing.T) {
	write := func(t *testing.T, v *VFS, name, contents string) func() {
		fd, err := v.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		require.NoError(t, err)
		_, err = fd.WriteString(contents)
		require.NoError(t, err)
		return func() {
			require.NoError(t, fd.Close())
			require.Eventually(t, func() bool { return v.cache.DirtyItem(name) == nil }, 10*time.Second, time.Millisecond)
		}
	}
	remove := func(t *testing.T, v *VFS, name string) func() {
		node, err := v.Stat(name)
		require.NoError(t, err)
		return func() { require.NoError(t, node.Remove()) }
	}
	for _, test := range []struct {
		name     string
		treeOnly bool // the change itself waits for a listing of the folder
		change   func(t *testing.T, v *VFS) func()
		want     []string
		size     int64 // of "old", if it is there
	}{
		{"upload", false, func(t *testing.T, v *VFS) func() { return write(t, v, "up", "up") }, []string{"dir", "old", "up"}, 3},
		{"overwrite", false, func(t *testing.T, v *VFS) func() { return write(t, v, "old", "longer") }, []string{"dir", "old"}, 6},
		{"remove", false, func(t *testing.T, v *VFS) func() { return remove(t, v, "old") }, []string{"dir"}, 0},
		{"rmdir", false, func(t *testing.T, v *VFS) func() { return remove(t, v, "dir") }, []string{"old"}, 3},
		{"upload_and_forget", false, func(t *testing.T, v *VFS) func() {
			upload := write(t, v, "up", "up")
			return func() { upload(); v.root.ForgetAll() }
		}, []string{"dir", "old", "up"}, 3},
		{"mkdir", true, func(t *testing.T, v *VFS) func() {
			return func() { require.NoError(t, v.Mkdir("new", 0o777)) }
		}, []string{"dir", "new", "old"}, 3},
		{"rename", true, func(t *testing.T, v *VFS) func() {
			return func() { require.NoError(t, v.Rename("old", "new")) }
		}, []string{"dir", "new"}, 0},
		{"rename_folder", true, func(t *testing.T, v *VFS) func() {
			return func() { require.NoError(t, v.Rename("dir", "new")) }
		}, []string{"new", "old"}, 3},
	} {
		for _, how := range []string{"listing", "tree"} {
			if test.treeOnly && how != "tree" {
				continue
			}
			t.Run(test.name+"/"+how, func(t *testing.T) {
				r := fstest.NewRun(t)
				ctx := context.Background()
				r.WriteObject(ctx, "old", "old", time.Now())
				require.NoError(t, r.Fremote.Mkdir(ctx, "dir"))
				f := &lateListFs{Fs: r.Fremote, features: *r.Fremote.Features(), taken: make(chan struct{})}
				f.features.ListP, f.features.ListR = nil, nil
				f.features.ScopedChangeNotify = func(_ context.Context, _ func(fs.ChangeScope) error, poll <-chan time.Duration) {
					go func() {
						for range poll {
						}
					}()
				}
				opt := vfscommon.Opt
				opt.CacheMode = vfscommon.CacheModeFull
				opt.WriteBack = fs.Duration(time.Millisecond)
				v := New(ctx, f, &opt)
				t.Cleanup(func() { cleanupVFS(t, v) })
				_, err := v.ReadDir("dir")
				require.NoError(t, err)

				change := test.change(t, v)
				lists := f.lists
				if how == "tree" {
					f.late = "dir" // which is listed after the root
				}
				f.hold = make(chan struct{})
				result := make(chan error, 1)
				go func() {
					if how == "tree" {
						result <- v.root.readDirTree()
					} else {
						result <- v.root.readDir()
					}
				}()
				<-f.taken
				hold := f.hold
				f.hold = nil
				change()
				close(hold)
				if test.name == "upload_and_forget" {
					require.ErrorIs(t, <-result, errDirReadInvalidated)
					lists++
				} else {
					require.NoError(t, <-result)
				}

				infos, err := v.ReadDir("/")
				require.NoError(t, err)
				var names []string
				for _, info := range infos {
					names = append(names, info.Name())
					if info.Name() == "old" {
						assert.Equal(t, test.size, info.Size())
					}
				}
				slices.Sort(names)
				assert.Equal(t, test.want, names)
				assert.Equal(t, lists+1, f.lists)

				// The next listing is the truth again.
				require.NoError(t, os.WriteFile(r.Fremote.Root()+"/old", []byte("foreign"), 0o600))
				require.NoError(t, v.root.readDir())
				node, err := v.Stat("old")
				require.NoError(t, err)
				assert.Equal(t, int64(7), node.Size())
				assert.False(t, v.root.hasVirtual())
			})
		}
	}
}
