package vfs

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A program has a file without changes open while its folder is renamed and the
// cache can not follow. What it writes then is in the file under the new name.
func TestDirRenameFailsWithOpenFile(t *testing.T) {
	contents := strings.Repeat("0123456789", 100<<10)
	for _, blocked := range []string{"e", "e/f"} {
		for _, then := range []string{"write", "append", "truncate", "blocked", "late", "read", "again", "restart", "closed", "closed at once"} {
			t.Run(blocked+" "+then, func(t *testing.T) {
				r, f, v := newHookVFS(t)
				putRemote(t, r, "d/f", contents)
				if then == "closed at once" {
					v = restartVFS(t, v, func(opt *vfscommon.Options) { opt.HandleCaching = 0 })
				}
				flags := os.O_RDWR
				if then == "append" {
					flags |= os.O_APPEND
				}
				h, err := v.OpenFile("d/f", flags, 0)
				require.NoError(t, err)
				reader, err := v.OpenFile("d/f", os.O_RDONLY, 0)
				require.NoError(t, err)
				if then != "late" {
					for _, h := range []Handle{h, reader} {
						_, err = h.ReadAt(make([]byte, 4), 0)
						require.NoError(t, err)
					}
				}
				var unblock func()
				f.hook = func(ctx context.Context, op, remote string) error {
					if op == "dirmoved" {
						unblock = blockPath(t, v, blocked)
					}
					return nil
				}
				require.NoError(t, v.Rename("d", "e"), "no file has changes")
				f.hook = nil

				name, want := "e/f", contents
				if then == "blocked" {
					_, err = h.WriteAt([]byte("lost"), 0)
					require.Error(t, err)
					require.NotContains(t, err.Error(), "replaced on the remote")
					got := make([]byte, len(contents))
					_, err = reader.ReadAt(got, 0)
					require.NoError(t, err)
					assert.True(t, contents == string(got))
				}
				if strings.HasPrefix(then, "closed") {
					require.NoError(t, h.Close())
					require.NoError(t, reader.Close())
				}
				unblock()
				if strings.HasPrefix(then, "closed") {
					h, err = v.OpenFile("e/f", flags, 0)
					require.NoError(t, err)
					reader, err = v.OpenFile("e/f", os.O_RDONLY, 0)
					require.NoError(t, err)
				}
				switch then {
				case "read":
				case "append":
					_, err = h.Write([]byte("+"))
					want += "+"
				case "truncate":
					err = h.Truncate(5)
					want = want[:5]
				case "again":
					require.NoError(t, v.Rename("e", "g"))
					name = "g/f"
					fallthrough
				default:
					_, err = h.WriteAt([]byte("NEW"), 2)
					want = "01NEW" + want[5:]
				}
				require.NoError(t, err)
				got, err := io.ReadAll(io.NewSectionReader(reader, 0, 2<<20))
				require.NoError(t, err)
				assert.True(t, want == string(got), "the other handle")
				require.NoError(t, h.Close())
				require.NoError(t, reader.Close())
				if then == "restart" {
					v = restartVFS(t, v)
				}
				for _, upload := range []bool{false, true} {
					if upload {
						uploadNow(t, v)
					}
					view, remote := everyFile(t, v)
					assert.True(t, len(view) == 1 && view[name] == want, "in the mount")
					assert.True(t, !upload || len(remote) == 1 && remote[name] == want, "on the remote")
				}
				require.NoError(t, filepath.WalkDir(config.GetCacheDir(), func(osPath string, d os.DirEntry, err error) error {
					assert.NotContains(t, osPath, ".aside-")
					return err
				}))
			})
		}
	}
}

// The same, but somebody replaces the file on the remote after the rename, and a
// program opens that one. A write to the older one is refused.
func TestDirRenameFailsWithReplacedFile(t *testing.T) {
	r, f, v := newHookVFS(t)
	putRemote(t, r, "d/f", "older")
	h, err := v.OpenFile("d/f", os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = h.ReadAt(make([]byte, 4), 0)
	require.NoError(t, err)
	var unblock func()
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmoved" {
			unblock = blockPath(t, v, "e")
		}
		return nil
	}
	require.NoError(t, v.Rename("d", "e"))
	f.hook = nil
	unblock()
	r.WriteObject(context.Background(), "e/f", "newer version", time.Now())
	v.FlushDirCache()
	got, err := v.ReadFile("e/f")
	require.NoError(t, err)
	assert.Equal(t, "newer version", string(got))
	_, err = h.WriteAt([]byte("mine"), 0)
	assert.ErrorContains(t, err, "replaced on the remote")
	_ = h.Close()
	uploadNow(t, v)
	assert.Equal(t, "newer version", getRemote(t, r, "e/f"))
}

// A blocked rename of the file itself.
func TestRenameFailsWithOpenFile(t *testing.T) {
	for _, blocked := range []string{"new", "dir/new"} {
		t.Run(blocked, func(t *testing.T) {
			r, f, v := newHookVFS(t)
			putRemote(t, r, "old", "0123456789")
			putRemote(t, r, "dir/other", "other")
			h, err := v.OpenFile("old", os.O_RDWR, 0)
			require.NoError(t, err)
			_, err = h.ReadAt(make([]byte, 4), 0)
			require.NoError(t, err)
			var unblock func()
			f.hook = func(ctx context.Context, op, remote string) error {
				if op == "moved" {
					unblock = blockName(t, v, blocked)
				}
				return nil
			}
			require.NoError(t, v.Rename("old", blocked))
			f.hook = nil
			unblock()
			_, err = h.WriteAt([]byte("NEW"), 2)
			require.NoError(t, err)
			require.NoError(t, h.Close())
			uploadNow(t, v)
			want := map[string]string{blocked: "01NEW56789", "dir/other": "other"}
			view, remote := everyFile(t, v)
			assert.Equal(t, want, view)
			assert.Equal(t, want, remote)
		})
	}
}

// renameBlocked renames the open file name to newName, which has a folder in the way
// in the cache then. also runs after the remote has done its part.
func renameBlocked(t *testing.T, v *VFS, name, newName string, also func()) (unblock func()) {
	f := v.f.(*hookFs)
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "moved" {
			unblock = blockName(t, v, newName)
			also()
		}
		return nil
	}
	require.NoError(t, v.Rename(name, newName), "the file has no changes")
	f.hook = nil
	return unblock
}

// What is in the way does not count as the data of a file that nobody has read yet.
func TestRenameAgainWithUnusedHandle(t *testing.T) {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "a", "0123456789")
	h, err := v.OpenFile("a", os.O_RDWR, 0)
	require.NoError(t, err)
	unblock := renameBlocked(t, v, "a", "b", func() {})
	require.NoError(t, v.Rename("b", "c"))
	unblock()
	_, err = h.WriteAt([]byte("NEW"), 2)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	uploadNow(t, v)
	want := map[string]string{"c": "01NEW56789"}
	view, remote := everyFile(t, v)
	assert.Equal(t, want, view)
	assert.Equal(t, want, remote)
}

// The data of the open file is lost while it waits for its name, or can't be kept
// for it at all. The program has to know that its changes have no place.
func TestRenameLosesDataOfOpenFile(t *testing.T) {
	const contents = "0123456789"
	for _, lost := range []string{"deleted", "not kept"} {
		t.Run(lost, func(t *testing.T) {
			r, _, v := newHookVFS(t)
			putRemote(t, r, "a", contents)
			h, err := v.OpenFile("a", os.O_RDWR, 0)
			require.NoError(t, err)
			_, err = h.ReadAt(make([]byte, 4), 0)
			require.NoError(t, err)
			tmp := filepath.Join(config.GetCacheDir(), "vfsMeta", "#vfsMetaTmp")
			require.DirExists(t, tmp)
			unblock := renameBlocked(t, v, "a", "b", func() {
				if lost == "not kept" {
					require.NoError(t, os.Rename(tmp, tmp+"-gone"))
					require.NoError(t, os.WriteFile(tmp, nil, 0o600))
				}
			})
			if lost == "not kept" {
				require.NoError(t, os.Remove(tmp))
				require.NoError(t, os.Rename(tmp+"-gone", tmp))
			} else {
				deleted := 0
				require.NoError(t, filepath.WalkDir(tmp, func(osPath string, d os.DirEntry, err error) error {
					if err == nil && strings.HasPrefix(d.Name(), ".aside-") {
						deleted++
						return os.Remove(osPath)
					}
					return err
				}))
				require.Equal(t, 1, deleted)
			}
			unblock()
			_, err = h.WriteAt([]byte("NEW"), 2)
			require.Error(t, err)
			if lost == "not kept" {
				assert.ErrorContains(t, err, "its cached data could not follow")
			}
			_ = h.Close()
			uploadNow(t, v)
			want := map[string]string{"b": contents}
			view, remote := everyFile(t, v)
			assert.Equal(t, want, view)
			assert.Equal(t, want, remote)
			h, err = v.OpenFile("b", os.O_RDWR|os.O_APPEND, 0)
			require.NoError(t, err)
			appendTo(t, h, "+")
			uploadNow(t, v)
			assert.Equal(t, contents+"+", getRemote(t, r, "b"))
		})
	}
}

// The data that has got its name later survives a kill as what it is.
func TestRenameBlockedThenKilled(t *testing.T) {
	r, _, v := newHookVFS(t)
	putRemote(t, r, "a", "0123456789")
	h, err := v.OpenFile("a", os.O_RDONLY, 0)
	require.NoError(t, err)
	_, err = h.ReadAt(make([]byte, 4), 0)
	require.NoError(t, err)
	unblock := renameBlocked(t, v, "a", "b", func() {})
	unblock()
	again, err := v.OpenFile("b", os.O_RDONLY, 0)
	require.NoError(t, err)
	_, err = again.ReadAt(make([]byte, 4), 0)
	require.NoError(t, err)
	stats := v.cache.Stats()
	assert.FileExists(t, filepath.Join(stats["path"].(string), "b"))
	assert.FileExists(t, filepath.Join(stats["pathMeta"].(string), "b"), "a start keeps data without this as possibly unsent")
	require.NoError(t, again.Close())
	require.NoError(t, h.Close())
}
