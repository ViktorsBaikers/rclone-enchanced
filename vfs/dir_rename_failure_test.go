package vfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/fserrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// changedFolder makes the folder d with files on the remote, some of them with
// changes that are not uploaded, and one that is only in the cache.
func changedFolder(t *testing.T) (f *hookFs, v *VFS, view, remote map[string]string) {
	r, f, v := newHookVFS(t)
	remote = map[string]string{"d/clean": "clean", "d/f": "0123456789", "d/s/f": "0123456789", "other": "other"}
	for name, contents := range remote {
		putRemote(t, r, name, contents)
	}
	changeEnd(t, v, "d/f")
	changeEnd(t, v, "d/s/f")
	writeString(t, v, "d/s/new", "only here")
	return f, v, map[string]string{
		"d/clean": "clean", "d/f": "0123456new", "d/s/f": "0123456new", "d/s/new": "only here", "other": "other",
	}, remote
}

// A folder with changes that can not follow in the cache stays as it is, also on
// the remote.
func TestDirRenameBlockedInCache(t *testing.T) {
	for _, name := range []string{"e", "e/f", "e/s", "e/s/new"} {
		t.Run(name, func(t *testing.T) {
			_, v, view, remote := changedFolder(t)
			unblock := blockPath(t, v, name)
			require.Error(t, v.Rename("d", "e"))
			unblock()
			gotView, gotRemote := everyFile(t, v)
			assert.Equal(t, view, gotView)
			assert.Equal(t, remote, gotRemote)
			require.NoError(t, v.Rename("d", "e"))
			checkRenamed(t, v, view)
		})
	}
}

// blockPath puts something in the way in the cache: a file where a folder goes or
// the other way round.
func blockPath(t *testing.T, v *VFS, name string) (unblock func()) {
	osPath := filepath.Join(v.cache.Stats()["path"].(string), name)
	require.NoError(t, os.RemoveAll(osPath))
	if name == "e" || name == "e/s" {
		require.NoError(t, os.MkdirAll(filepath.Dir(osPath), 0o700))
		require.NoError(t, os.WriteFile(osPath, []byte("x"), 0o600))
	} else {
		require.NoError(t, os.MkdirAll(filepath.Join(osPath, "blocks"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(osPath, "blocks", "x"), nil, 0o600))
	}
	return func() { require.NoError(t, os.RemoveAll(osPath)) }
}

// checkRenamed checks that all of the folder d in view is in e, before and after
// the upload.
func checkRenamed(t *testing.T, v *VFS, view map[string]string) {
	t.Helper()
	want := map[string]string{}
	for name, contents := range view {
		if rest, ok := cutDir(name, "d"); ok {
			name = "e/" + rest
		}
		want[name] = contents
	}
	got, _ := everyFile(t, v)
	assert.Equal(t, want, got)
	uploadNow(t, v)
	got, remote := everyFile(t, v)
	assert.Equal(t, want, got)
	assert.Equal(t, want, remote)
}

func cutDir(name, dir string) (rest string, ok bool) {
	rest, err := filepath.Rel(dir, name)
	return rest, err == nil && filepath.IsLocal(rest)
}

// The same if that shows only after the folder has moved on the remote. The
// program gets an error, and the changes are in the old folder, where they can be
// read, written, uploaded and moved.
func TestDirRenameFailsInCacheAfterMove(t *testing.T) {
	for _, name := range []string{"e", "e/f", "e/s", "e/s/new"} {
		for _, then := range []string{"rename", "upload", "write", "restart"} {
			t.Run(name+" "+then, func(t *testing.T) {
				f, v, view, remote := changedFolder(t)
				h, err := v.OpenFile("d/f", os.O_RDWR, 0)
				require.NoError(t, err)
				var unblock func()
				f.hook = func(ctx context.Context, op, remote string) error {
					if op == "dirmoved" {
						unblock = blockPath(t, v, name)
					}
					return nil
				}
				require.Error(t, v.Rename("d", "e"))
				f.hook = nil
				unblock()

				stays := func(file string) bool {
					rest, _ := cutDir(file, "d")
					return name == "e" || name == "e/s" && rest != "f" || "e/"+rest == name
				}
				want := map[string]string{"other": "other"}
				for file := range view {
					if file == "other" {
						continue
					}
					rest, _ := cutDir(file, "d")
					switch {
					case file == "d/clean" || !stays(file):
						want["e/"+rest] = view[file]
					default:
						want[file] = view[file]
						if remote[file] != "" {
							want["e/"+rest] = remote[file]
						}
					}
				}
				if then == "write" {
					_, err = h.WriteAt([]byte("NEW"), 0)
					require.NoError(t, err)
					if stays("d/f") {
						want["d/f"] = "NEW3456new"
					} else {
						want["e/f"] = "NEW3456new"
					}
				}
				require.NoError(t, h.Close())
				got, _ := everyFile(t, v)
				assert.Equal(t, want, got)
				switch then {
				case "rename":
					for file := range view {
						if rest, ok := cutDir(file, "d"); ok && file != "d/clean" && stays(file) {
							require.NoError(t, v.Rename(file, "e/"+rest))
							want["e/"+rest] = want[file]
							delete(want, file)
						}
					}
				case "restart":
					v = restartVFS(t, v)
					got, _ = everyFile(t, v)
					assert.Equal(t, want, got)
				}
				uploadNow(t, v)
				got, gotRemote := everyFile(t, v)
				assert.Equal(t, want, got)
				assert.Equal(t, want, gotRemote)
			})
		}
	}
}

// The first try to rename a file in the cache fails and the second one, for what
// is left, works.
func TestDirRenameSecondTryInCache(t *testing.T) {
	f, v, view, _ := changedFolder(t)
	var unblock func()
	f.hook = func(ctx context.Context, op, remote string) error {
		if op == "dirmoved" {
			unblock = blockPath(t, v, "e/s")
		}
		return nil
	}
	node, err := v.Stat("d/clean")
	require.NoError(t, err)
	last := node.(*File)
	last.mu.RLock() // its turn is after d/s
	renamed := make(chan error, 1)
	go func() { renamed <- v.Rename("d", "e") }()
	require.Eventually(t, func() bool { n, _ := v.root.cachedNode("d").(*Dir); return n != nil && n.Path() == "e" }, 10*time.Second, time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	unblock()
	last.mu.RUnlock()
	require.NoError(t, <-renamed)
	f.hook = nil

	h, err := v.OpenFile("e/s/f", os.O_WRONLY|os.O_APPEND, 0)
	require.NoError(t, err)
	_, err = h.Write([]byte("+"))
	require.NoError(t, err)
	require.NoError(t, h.Close())
	view["d/s/f"] += "+"
	require.NoError(t, v.Rename("e/s/new", "e/s/newer"))
	delete(view, "d/s/new")
	view["d/s/newer"] = "only here"
	checkRenamed(t, v, view)
}

// A file that was only partly cached can still be read and uploaded after a
// failed rename, also by those who open it then.
func TestRenameFailsForPartlyCachedFile(t *testing.T) {
	for _, dir := range []bool{false, true} {
		for _, then := range []string{"write", "restart", "upload", "restart upload", "taken upload", "again", "elsewhere"} {
			t.Run(map[bool]string{false: "file ", true: "folder "}[dir]+then, func(t *testing.T) {
				r, f, v := newHookVFS(t)
				content := make([]byte, 1<<20)
				for i := range content {
					content[i] = byte('a' + i%23)
				}
				putRemote(t, r, "d/f", string(content))
				h, err := v.OpenFile("d/f", os.O_RDWR, 0)
				require.NoError(t, err)
				_, err = h.WriteAt([]byte("NEW"), 0)
				require.NoError(t, err)
				want := append([]byte("NEW"), content[3:]...)

				from, to, op := "d/f", "e", "moved"
				if dir {
					from, to, op = "d", "e", "dirmoved"
				}
				var unblock func()
				f.hook = func(ctx context.Context, got, remote string) error {
					if got == op {
						if dir {
							unblock = blockPath(t, v, "e")
						} else {
							unblock = blockName(t, v, "e")
						}
					}
					return nil
				}
				require.Error(t, v.Rename(from, to))
				f.hook = func(ctx context.Context, op, remote string) error {
					if op == "open" && strings.HasSuffix(then, "upload") {
						return fserrors.FatalError(errors.New("the close can't read the rest"))
					}
					return nil
				}
				unblock()
				name, moved := "d/f", "e"
				if dir {
					moved = "e/f"
				}
				if then != "write" {
					require.NoError(t, h.Close())
				}
				f.hook = nil
				switch then {
				case "restart", "restart upload":
					v = restartVFS(t, v)
				case "taken upload": // an older file on the remote has the name now
					v.Shutdown()
					require.NoError(t, r.Fremote.Mkdir(context.Background(), "d"))
					o := r.WriteObject(context.Background(), name, "x", time.Now().Add(-time.Hour))
					require.Equal(t, int64(1), o.Size)
					v = restartVFS(t, v)
				case "again":
					require.NoError(t, v.Rename(name, moved))
					name = moved
				case "elsewhere":
					require.NoError(t, v.Rename(name, "x"))
					name = "x"
				}
				if then == "write" || then == "restart" { // else the upload is the first to read
					got, err := v.ReadFile(name)
					require.NoError(t, err)
					assert.True(t, string(want) == string(got), "second reader")
				}
				if then == "write" {
					_, err = h.WriteAt([]byte("END"), int64(len(want)))
					require.NoError(t, err)
					want = append(want, "END"...)
					require.NoError(t, h.Close())
				}
				uploadNow(t, v)
				assert.True(t, string(want) == getRemote(t, r, name), "upload")
				if name != moved {
					assert.True(t, string(content) == getRemote(t, r, moved), "moved file")
				}
			})
		}
	}
}
