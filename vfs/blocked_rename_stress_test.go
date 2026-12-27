package vfs

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Files and folders are renamed at random while something is in the way of the new
// names in the cache, for some time after the rename too. Files stay open over that,
// used before or not. Each step is compared with a model, and the mount and the
// remote are at every check. -rename-stress-time sets the time, -rename-stress-seed
// repeats a failed subtest.
func TestBlockedRenameStress(t *testing.T) {
	end := time.Now().Add(*stressTime)
	seeds := []int64{1, 7, 17} // each found another fault once
	for i := 0; i < len(seeds) || time.Now().Before(end) && !t.Failed(); i++ {
		seed := time.Now().UnixNano() % 1e9
		if *stressSeed != 0 {
			seed = *stressSeed
		} else if i < len(seeds) {
			seed = seeds[i]
		}
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) { blockedRenames(t, seed) })
	}
}

// blockedFile is a file of the model.
type blockedFile struct{ dir, leaf, contents string }

func (s *blockedFile) path() string { return path.Join(s.dir, s.leaf) }

// blockedHandle is an open file of the model.
type blockedHandle struct {
	Handle
	file   *blockedFile
	flags  int
	opened string // its history
}

func blockedRenames(t *testing.T, seed int64) {
	const size = 32 << 10
	rnd := rand.New(rand.NewSource(seed))
	r, f, v := newHookVFS(t)
	v = restartVFS(t, v, func(opt *vfscommon.Options) {
		if rnd.Intn(2) == 0 {
			opt.HandleCaching = 0
		}
		if rnd.Intn(3) == 0 {
			opt.CachePollInterval, opt.CacheMaxSize = fs.Duration(time.Millisecond), size
		}
	})
	root := v.cache.Stats()["path"].(string)

	var steps []string
	step := func(format string, a ...any) { steps = append(steps, fmt.Sprintf(format, a...)) }
	defer func() {
		if t.Failed() {
			t.Log(strings.Join(steps, "\n"))
		}
	}()

	files, folders := []*blockedFile{}, []string{"a", "b"}
	for i := range 5 {
		s := &blockedFile{folders[i%2], fmt.Sprint("f", i), strings.Repeat(fmt.Sprint(i), size)}
		files = append(files, s)
		r.WriteObject(context.Background(), s.path(), s.contents, time.Now().Add(-time.Hour))
	}

	blocked := map[string]bool{} // what is in the way now, true for a folder
	put := func(name string, folder bool) {
		osPath := filepath.Join(root, name)
		if _, err := os.Lstat(osPath); err == nil {
			return // of the cache
		}
		if os.MkdirAll(filepath.Dir(osPath), 0o700) != nil {
			return // in the way there
		}
		if folder {
			require.NoError(t, os.Mkdir(osPath, 0o700))
			osPath = filepath.Join(osPath, "blocks")
		}
		require.NoError(t, os.WriteFile(osPath, []byte("blocks"), 0o600))
		blocked[name] = folder
		step("  in the way: %s, folder %v", name, folder)
	}
	unblock := func() {
		for name := range blocked {
			require.NoError(t, os.RemoveAll(filepath.Join(root, name)))
		}
		if len(blocked) > 0 {
			step("nothing in the way")
		}
		clear(blocked)
	}
	allowed := func(err error) bool { return err == nil || len(blocked) > 0 }

	var handles []*blockedHandle
	closeAll := func() {
		for _, h := range handles {
			err := h.Close()
			assert.True(t, allowed(err), "close: %v", err)
		}
		handles = nil
	}
	check := func() {
		unblock()
		step("check")
		want := map[string]string{}
		for _, s := range files {
			want[s.path()] = s.contents
		}
		same := func(where string, got map[string]string) {
			for name, contents := range want {
				assert.True(t, contents == got[name], "%s %s: %q, not %q", name, where, shortened(got[name]), shortened(contents))
			}
			for name := range got {
				assert.Contains(t, want, name, where)
			}
		}
		view, _ := everyFile(t, v)
		same("in the mount", view)
		for _, h := range handles { // the upload waits for the last writer
			require.NoError(t, h.Sync())
		}
		if len(handles) == 0 {
			uploadNow(t, v)
			view, remote := everyFile(t, v)
			same("in the mount after the upload", view)
			same("on the remote", remote)
		}
	}
	// rename moves name, with something in the way of newName or of a file in it.
	rename := func(op, name, newName string, in []string) error {
		var target string
		if rnd.Intn(3) > 0 {
			target = in[rnd.Intn(len(in))]
		}
		f.hook = func(ctx context.Context, got, remote string) error {
			if got == op && target != "" {
				put(target, target != newName || op == "moved")
			}
			return nil
		}
		err := v.Rename(name, newName)
		f.hook = nil
		step("rename %s to %s: %v", name, newName, err)
		return err
	}
	free := func(prefix string, used func(name string) bool) string {
		for {
			if name := fmt.Sprint(prefix, rnd.Intn(8)); !used(name) {
				return name
			}
		}
	}

	for range 80 {
		if t.Failed() {
			return
		}
		s := files[rnd.Intn(len(files))]
		switch op := rnd.Intn(20); {
		case op < 4:
			flags := []int{os.O_RDONLY, os.O_RDWR, os.O_RDWR | os.O_APPEND}[rnd.Intn(3)]
			h, err := v.OpenFile(s.path(), flags, 0)
			step("open %s, flags %x: %v", s.path(), flags, err)
			require.True(t, allowed(err), "open: %v", err)
			if err == nil {
				handles = append(handles, &blockedHandle{h, s, flags, s.path()})
			}
		case op < 12 && len(handles) > 0:
			h := handles[rnd.Intn(len(handles))]
			if op < 7 || h.flags == os.O_RDONLY {
				got, err := io.ReadAll(io.NewSectionReader(h, 0, 2*size))
				step("read %s (%s): %v", h.file.path(), h.opened, err)
				assert.True(t, allowed(err), "read: %v", err)
				assert.True(t, err != nil || string(got) == h.file.contents, "read %q, not %q", shortened(string(got)), shortened(h.file.contents))
				break
			}
			text, off := fmt.Sprintf("<%d>", rnd.Intn(1000)), rnd.Intn(size)
			old := h.file.contents
			var err error
			if h.flags&os.O_APPEND != 0 {
				off = len(old)
				_, err = h.Write([]byte(text))
			} else {
				_, err = h.WriteAt([]byte(text), int64(off))
			}
			step("write %s to %s (%s) at %d: %v", text, h.file.path(), h.opened, off, err)
			assert.True(t, allowed(err), "write: %v", err)
			if err == nil {
				h.file.contents = old[:off] + text + old[min(off+len(text), len(old)):]
			} else {
				assert.NotContains(t, err.Error(), "replaced on the remote")
			}
		case op < 13 && len(handles) > 0:
			i := rnd.Intn(len(handles))
			err := handles[i].Close()
			step("close %s (%s): %v", handles[i].file.path(), handles[i].opened, err)
			assert.True(t, allowed(err), "close: %v", err)
			handles = slices.Delete(handles, i, i+1)
		case op < 15:
			dir := folders[rnd.Intn(len(folders))]
			if rnd.Intn(4) == 0 {
				dir = ""
			}
			to := *s
			to.dir = dir
			to.leaf = free("f", func(leaf string) bool {
				return slices.ContainsFunc(files, func(s *blockedFile) bool { return s.leaf == leaf })
			})
			err := rename("moved", s.path(), to.path(), []string{to.path()})
			if err != nil { // changes stay with the old name, and go over the version that has moved
				unblock()
				require.NoError(t, v.Rename(s.path(), to.path()))
				step("rename again")
			}
			s.dir, s.leaf = to.dir, to.leaf
		case op < 18:
			i := rnd.Intn(len(folders))
			name := folders[i]
			newName := free("d", func(dir string) bool { return slices.Contains(folders, dir) })
			in := []string{newName}
			var inside []*blockedFile
			for _, s := range files {
				if s.dir == name {
					inside = append(inside, s)
					in = append(in, path.Join(newName, s.leaf))
				}
			}
			if err := rename("dirmoved", name, newName, in); err != nil {
				unblock()
				if _, err := v.Stat(newName); err != nil {
					require.NoError(t, v.Rename(name, newName))
				} else {
					for _, s := range inside {
						if _, err := v.Stat(s.path()); err == nil {
							require.NoError(t, v.Rename(s.path(), path.Join(newName, s.leaf)))
						}
					}
					require.NoError(t, v.Remove(name))
				}
				step("rename again")
			}
			for _, s := range inside {
				s.dir = newName
			}
			folders[i] = newName
		case op < 19:
			unblock()
		case rnd.Intn(2) == 0:
			check()
		default:
			if rnd.Intn(2) == 0 {
				unblock() // else a file that closes loses its place in the cache
			}
			closeAll()
			check()
			step("restart")
			v = restartVFS(t, v)
		}
	}
	unblock()
	closeAll()
	check()
}

// shortened gives the start and the end of the contents and what is not one letter.
func shortened(s string) string {
	if len(s) < 40 {
		return s
	}
	return fmt.Sprintf("%s…%s (%d)", s[:15], s[len(s)-15:], len(s))
}
