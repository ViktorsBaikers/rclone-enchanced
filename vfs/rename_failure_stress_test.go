package vfs

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	stressTime = flag.Duration("rename-stress-time", time.Second, "How long to run TestRenameStressWithFailures and TestBlockedRenameStress")
	stressSeed = flag.Int64("rename-stress-seed", 0, "The only seed of TestBlockedRenameStress")
)

// Files are changed, renamed, uploaded and removed from the cache at once, and
// folders renamed, while something is in the way of some new names in the cache. A
// file has its contents under the new name after a rename without an error, else
// under the old one. After the failed rename of its folder that is so only if it has
// changes. TMPDIR on a disk in memory gives many more renames.
func TestRenameStressWithFailures(t *testing.T) {
	const size = 16 << 10
	r, f, v := newHookVFS(t)
	v = restartVFS(t, v, func(opt *vfscommon.Options) {
		opt.WriteBack, opt.CachePollInterval = fs.Duration(time.Millisecond), fs.Duration(time.Millisecond)
		opt.CacheMaxSize = size // so open files are reset all the time
	})
	cacheDir := v.cache.Stats()["path"].(string)
	seed := time.Now().UnixNano()
	t.Log("seed", seed)

	var mu sync.Mutex
	targets := map[string]bool{} // of renames that run, true to block them
	f.hook = func(ctx context.Context, op, remote string) error {
		mu.Lock()
		defer mu.Unlock()
		if targets[remote] && (op == "moved" || op == "dirmoved") {
			osPath := filepath.Join(cacheDir, remote)
			if op == "dirmoved" {
				_ = os.RemoveAll(osPath)
				_ = os.WriteFile(osPath, []byte("blocks"), 0o600)
			} else if os.MkdirAll(osPath, 0o700) == nil {
				_ = os.WriteFile(filepath.Join(osPath, "blocks"), nil, 0o600)
			}
		}
		return nil
	}
	rename := func(rnd *rand.Rand, name, newName string) error {
		mu.Lock()
		targets[newName] = rnd.Intn(6) == 0
		mu.Unlock()
		err := v.Rename(name, newName)
		mu.Lock()
		defer mu.Unlock()
		if targets[newName] {
			osPath := filepath.Join(cacheDir, newName)
			if fi, statErr := os.Lstat(osPath); statErr == nil && fi.Mode().IsRegular() && path.Dir(newName) == "." {
				_ = os.Remove(osPath)
			} else if os.Remove(filepath.Join(osPath, "blocks")) == nil {
				_ = os.Remove(osPath)
			}
		}
		delete(targets, newName)
		return err
	}

	type state struct{ dir, leaf, contents string }
	files := make([]state, 12)
	folders := []string{"a0", "b0", "c0"}
	for i := range files {
		s := &files[i]
		s.dir, s.leaf, s.contents = folders[i%3], fmt.Sprintf("f%d.0", i), strings.Repeat(fmt.Sprint(i), size)
		r.WriteObject(context.Background(), path.Join(s.dir, s.leaf), s.contents, time.Now().Add(-time.Hour))
	}
	read := func(s state) (string, error) {
		b, err := v.ReadFile(path.Join(s.dir, s.leaf))
		return string(b), err
	}
	left := map[string]bool{} // what half-done renames left on the remote
	var moving sync.RWMutex   // a folder: its files are only written meanwhile
	var failed, renames int
	end := time.Now().Add(*stressTime)
	var wg sync.WaitGroup
	wg.Go(func() {
		rnd := rand.New(rand.NewSource(seed))
		for n := 1; time.Now().Before(end) && !t.Failed(); n++ {
			time.Sleep(time.Duration(rnd.Intn(4)) * time.Millisecond)
			i := rnd.Intn(len(folders))
			moving.Lock()
			name, newName := folders[i], fmt.Sprint(folders[i][:1], n)
			err := rename(rnd, name, newName)
			mu.Lock()
			renames++
			if err != nil {
				failed++
			}
			mu.Unlock()
			if _, statErr := v.Stat(newName); err == nil || statErr == nil {
				for j := range files {
					s := &files[j]
					if s.dir != name {
						continue
					}
					if err != nil {
						if _, statErr := v.Stat(path.Join(name, s.leaf)); statErr == nil {
							left[path.Join(newName, s.leaf)] = true
							// move it after its folder, also over its version there
							assert.NoError(t, v.Rename(path.Join(name, s.leaf), path.Join(newName, s.leaf)))
						}
					}
					s.dir = newName
				}
				for file := range left {
					if rest, ok := strings.CutPrefix(file, name+"/"); ok {
						left[path.Join(newName, rest)] = true
					}
				}
				folders[i] = newName
			} else {
				assert.ErrorIs(t, statErr, ENOENT)
			}
			moving.Unlock()
		}
	})
	for i := range files {
		wg.Go(func() {
			rnd := rand.New(rand.NewSource(seed + int64(i) + 1))
			s := &files[i]
			for n := 1; time.Now().Before(end) && !t.Failed(); n++ {
				moving.RLock()
				name := path.Join(s.dir, s.leaf)
				switch rnd.Intn(4) {
				case 0:
					got, err := read(*s)
					assert.NoError(t, err)
					assert.True(t, s.contents == got, "%s: wrong contents", name)
				case 1:
					to := state{folders[rnd.Intn(len(folders))], fmt.Sprintf("f%d.%d", i, n), s.contents}
					err := rename(rnd, name, path.Join(to.dir, to.leaf))
					mu.Lock()
					renames++
					if err != nil {
						failed++
						left[path.Join(to.dir, to.leaf)] = true
					}
					mu.Unlock()
					if err == nil {
						*s = to
					}
				default:
					h, err := v.OpenFile(name, os.O_RDWR, 0)
					if !assert.NoError(t, err) {
						break
					}
					locked := rnd.Intn(2) == 0
					if !locked {
						moving.RUnlock()
					}
					if _, err := h.ReadAt(make([]byte, 10), 0); err == nil {
						time.Sleep(time.Duration(rnd.Intn(4)) * time.Millisecond) // the cleaner may take the data
					}
					text, off := fmt.Sprintf("<%d>", n), rnd.Intn(size-10)
					_, err = h.WriteAt([]byte(text), int64(off))
					closeErr := h.Close()
					if !locked {
						moving.RLock()
					}
					if err == nil && closeErr == nil {
						s.contents = s.contents[:off] + text + s.contents[off+len(text):]
					} else if locked || !strings.Contains(fmt.Sprint(err), "the data can not have its name") {
						assert.NoError(t, errors.Join(err, closeErr), name)
					} // else something is still in the way of the new name of its folder
				}
				moving.RUnlock()
			}
		})
	}
	wg.Wait()
	t.Logf("%d renames, %d failed", renames, failed)
	if t.Failed() {
		return
	}
	waitForUploads(t, v)
	view, remote := everyFile(t, v)
	for _, s := range files {
		name := path.Join(s.dir, s.leaf)
		assert.True(t, s.contents == view[name], "%s in the mount", name)
		assert.True(t, s.contents == remote[name], "%s on the remote", name)
		delete(view, name)
		delete(remote, name)
	}
	for name := range view {
		assert.True(t, left[name], "%s is in the mount too", name)
	}
	for name := range remote {
		assert.True(t, left[name], "%s is on the remote too", name)
	}
	require.Empty(t, v.cache.Queue()["queue"])
}
