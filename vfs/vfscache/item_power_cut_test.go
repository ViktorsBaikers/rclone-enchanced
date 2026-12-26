package vfscache

import (
	"bytes"
	"context"
	"errors"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// powerCuts collects what the cache directory can look like after a power cut:
// every name and all metadata as they are, but of the data only what was
// synced and zeros for the rest.
type powerCuts struct {
	t      *testing.T
	c      *Cache
	synced []syncedData
	images []string
	syncs  int
	mu     sync.Mutex // a delayed save syncs too
	dirs   []string   // the directories that were synced
	off    bool       // a restarted cache syncs too
}

type syncedData struct {
	fi    os.FileInfo
	body  []byte
	image int // the first image with this data
}

func watchPowerCuts(t *testing.T, c *Cache) *powerCuts {
	p := &powerCuts{t: t, c: c}
	previous := fsync
	fsync = func(f *os.File) error {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.off {
			return nil
		}
		p.syncs++
		fi, err := f.Stat()
		if err != nil {
			return err
		}
		if fi.Mode().IsRegular() && !strings.HasPrefix(filepath.Base(f.Name()), ".admission-") {
			body, err := io.ReadAll(io.NewSectionReader(f, 0, fi.Size()))
			if err != nil {
				return err
			}
			p.synced = append(p.synced, syncedData{fi: fi, body: body, image: len(p.images)})
		}
		if fi.IsDir() {
			p.dirs = append(p.dirs, f.Name())
		}
		p.image()
		return nil
	}
	t.Cleanup(func() { fsync = previous })
	return p
}

// cut saves an image of the cache directory.
func (p *powerCuts) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.image()
}

func (p *powerCuts) image() {
	image, old := p.t.TempDir(), config.GetCacheDir()
	err := filepath.WalkDir(old, func(path string, d iofs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.HasPrefix(path, p.c.root+string(filepath.Separator)) {
			fi, err := d.Info()
			if err != nil {
				return err
			}
			clear(body)
			for _, s := range p.synced {
				if os.SameFile(s.fi, fi) {
					clear(body)
					copy(body, s.body)
				}
			}
		}
		body = bytes.ReplaceAll(body, []byte(bootID()), []byte("earlier")) // the machine restarts after a power cut
		rel, err := filepath.Rel(old, path)
		if err != nil {
			return err
		}
		if err = os.MkdirAll(filepath.Dir(filepath.Join(image, rel)), 0o700); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(image, rel), body, 0o600)
	})
	require.NoError(p.t, err)
	moveRecordsTo(p.t, image)
	p.images = append(p.images, image)
}

// restart starts a cache on an image and lets it upload what it finds.
func (p *powerCuts) restart(image string, use func(c *Cache)) {
	t := p.t
	setOff := func(off bool) {
		p.mu.Lock()
		p.off = off
		p.mu.Unlock()
	}
	setOff(true)
	defer setOff(false)
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(image))
	defer func() { require.NoError(t, config.SetCacheDir(previous)) }()
	opt := *p.c.opt
	opt.WriteBack = 1
	ctx, cancel := context.WithCancel(context.Background())
	c, err := New(ctx, p.c.fremote, &opt, addVirtual)
	require.NoError(t, err)
	defer c.Wait()
	defer cancel()
	if use != nil {
		use(c)
	}
	require.Eventually(t, func() bool {
		uploading, queued := c.writeback.Stats()
		return uploading+queued == 0
	}, 10*time.Second, time.Millisecond)
}

func keptData(t *testing.T, dir string) (kept []string) {
	require.NoError(t, filepath.WalkDir(dir, func(path string, d iofs.DirEntry, err error) error {
		if err == nil && strings.Contains(path, unreadableMetaSuffix) {
			body, readErr := os.ReadFile(path)
			kept, err = append(kept, string(body)), readErr
		}
		return err
	}))
	return kept
}

func readRemote(t *testing.T, r *fstest.Run, name string) string {
	o, err := r.Fremote.NewObject(context.Background(), name)
	if err != nil {
		return ""
	}
	in, err := o.Open(context.Background())
	require.NoError(t, err)
	body, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	return string(body)
}

// Whenever the power goes while a file is changed, the remote file is
// afterwards made of its old bytes and the new ones, never of data which did
// not reach the disk.
func TestPowerCutWhileChanging(t *testing.T) {
	const size = 64 << 10
	original := strings.Repeat("o", size)
	old := time.Now().Add(-time.Hour)
	write := func(n int, off int64) func(*testing.T, *Item) {
		return func(t *testing.T, item *Item) {
			_, err := item.WriteAt(bytes.Repeat([]byte("n"), n), off)
			require.NoError(t, err)
		}
	}
	truncate := func(size int64) func(*testing.T, *Item) {
		return func(t *testing.T, item *Item) { require.NoError(t, item.Truncate(size)) }
	}
	for name, steps := range map[string][]func(*testing.T, *Item){
		"edit":    {write(100, 1000), write(100, 40000), write(100, 1050)},
		"extend":  {write(5000, size-100), write(5000, size+4900)},
		"shrink":  {truncate(1000), write(100, 950)},
		"rewrite": {truncate(0), write(3000, 0), write(3000, 3000)},
		"many": {func(t *testing.T, item *Item) {
			for i := range int64(20) {
				write(1000, i*1000)(t, item)
			}
			time.Sleep(saveInterval + 100*time.Millisecond)
		}, write(1000, 30000)},
		"set_time": {write(100, 0), func(t *testing.T, item *Item) { item.setModTime(old, nil) }},
	} {
		t.Run(name, func(t *testing.T) {
			r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
			r.WriteObject(context.Background(), "f", original, old)
			obj, err := c.fremote.NewObject(context.Background(), "f")
			require.NoError(t, err)
			item, _ := c.get("f")
			require.NoError(t, item.Open(obj))
			// This part is in the cache, but not on the disk.
			_, err = item.ReadAt(make([]byte, 20000), 20000)
			require.NoError(t, err)
			p := watchPowerCuts(t, c)
			for _, step := range steps {
				step(t, item)
				p.cut()
				assert.Contains(t, p.dirs, c.metaRoot)
			}
			require.NoError(t, item.Close(nil))
			p.cut()
			info, err := os.Stat(c.toOSPath("f"))
			require.NoError(t, err)
			final := info.Size()

			for i, image := range p.images {
				r.WriteObject(context.Background(), "f", original, old)
				p.restart(image, nil)
				got := readRemote(t, r, "f")
				assert.Equal(t, len(got), strings.Count(got, "o")+strings.Count(got, "n"), "cut %d of %d", i+1, len(p.images))
				assert.Empty(t, keptData(t, image))
				if i == len(p.images)-1 {
					assert.Equal(t, int(final), len(got))
					assert.Contains(t, got, "n")
				}
			}
		})
	}
}

// A dirty file which is renamed, over a good file or not, is after a power cut
// found under one of the names and complete.
func TestPowerCutWhileRenaming(t *testing.T) {
	const older, newer = "old content of the target", "new content which is only here"
	for _, open := range []bool{false, true} {
		for _, target := range []string{"remote", "cached", "dirty"} {
			t.Run(target+map[bool]string{true: "_open"}[open], func(t *testing.T) {
				r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
				r.WriteObject(context.Background(), "d/f", older, time.Now())
				obj, err := c.fremote.NewObject(context.Background(), "d/f")
				require.NoError(t, err)
				p := watchPowerCuts(t, c)
				if target != "remote" {
					item, _ := c.get("d/f")
					require.NoError(t, item.Open(obj))
					_, err = item.ReadAt(make([]byte, len(older)), 0)
					require.NoError(t, err)
					if target == "dirty" {
						_, err = item.WriteAt([]byte("OLD"), 0)
						require.NoError(t, err)
					}
					require.NoError(t, item.Close(nil))
				}
				item, _ := c.get("tmp/g")
				require.NoError(t, item.Open(nil))
				_, err = item.WriteAt([]byte(newer), 0)
				require.NoError(t, err)
				if !open {
					require.NoError(t, item.Close(nil))
				}
				p.dirs = nil
				require.NoError(t, c.Rename("tmp/g", "d/f", nil))
				p.cut()
				// The record is there before the data moves, and the data is
				// before there is new metadata.
				assert.Equal(t, []string{c.metaTmp, c.toOSPath("d"), c.toOSPathMeta("d")}, p.dirs)
				if open {
					_, err = item.WriteAt([]byte("new"), 0)
					require.NoError(t, err)
					require.NoError(t, item.Close(nil))
					p.cut()
				}
				assert.Empty(t, keptData(t, c.root))

				first := slices.IndexFunc(p.synced, func(s syncedData) bool { return string(s.body) == newer })
				require.GreaterOrEqual(t, first, 0)
				for i, image := range p.images {
					if i < p.synced[first].image {
						continue // the new file was not synced before the rename
					}
					r.WriteObject(context.Background(), "d/f", older, time.Now())
					_ = os.Remove(filepath.Join(r.Fremote.Root(), "tmp/g"))
					p.restart(image, nil)
					gotF, gotG := readRemote(t, r, "d/f"), readRemote(t, r, "tmp/g")
					assert.Contains(t, []string{older, "OLD" + older[3:], newer}, gotF)
					assert.True(t, gotF == newer || gotG == newer, "cut %d of %d: %q %q", i+1, len(p.images), gotF, gotG)
				}
			})
		}
	}
}

// A file which was in the cache before a power cut can have lost its data. An
// edit does not send that.
func TestEditAfterPowerCut(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	original := strings.Repeat("o", 1000)
	r.WriteObject(context.Background(), "f", original, time.Now())
	obj, err := c.fremote.NewObject(context.Background(), "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	_, err = item.ReadAt(make([]byte, len(original)), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	p := watchPowerCuts(t, c)
	p.cut()
	p.restart(p.images[0], func(c *Cache) {
		item, found := c.get("f")
		require.True(t, found)
		require.NoError(t, item.Open(obj))
		_, err = item.WriteAt([]byte("n"), 500)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	})
	assert.Equal(t, original[:500]+"n"+original[501:], readRemote(t, r, "f"))
}

// A new file can replace nothing good, so it costs no sync unless a program
// asks for it.
func TestNewFileIsNotSynced(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	p := watchPowerCuts(t, c)
	item, _ := c.get("d/new")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	assert.Zero(t, p.syncs)
	require.NoError(t, item.Sync())
	assert.Contains(t, p.dirs, c.toOSPath("d"))
	assert.Contains(t, p.dirs, c.toOSPathMeta("d"))
	p.cut()
	require.NoError(t, item.Close(nil))
	p.restart(p.images[len(p.images)-1], nil)
	assert.Equal(t, "contents", readRemote(t, r, "d/new"))
	p.syncs = 0
	item, _ = c.get("d/other")
	require.NoError(t, item.Open(nil))
	_, err = item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	require.NoError(t, c.DirRename("d", "e", nil))
	assert.Zero(t, p.syncs)
}

// A new file is safe from a power cut shortly after its close, also under a new
// name, and closing the cache waits for a running sync.
func TestNewFileIsSyncedSoon(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	c.syncDelay = time.Millisecond
	p := watchPowerCuts(t, c)
	synced := func(dir string) {
		for _, want := range []string{c.toOSPath(dir), c.toOSPathMeta(dir)} {
			assert.Eventually(t, func() bool {
				p.mu.Lock()
				defer p.mu.Unlock()
				return slices.Contains(p.dirs, want)
			}, 10*time.Second, time.Millisecond, want)
		}
	}
	item, _ := c.get("d/new")
	require.NoError(t, item.Open(nil))
	_, err := item.WriteAt([]byte("contents"), 0)
	require.NoError(t, err)
	require.NoError(t, item.Close(nil))
	synced("d")
	require.NoError(t, c.Rename("d/new", "e/new", nil))
	synced("e")
	p.cut()
	p.restart(p.images[len(p.images)-1], nil)
	assert.Equal(t, "contents", readRemote(t, r, "e/new"))
}

// Closing the cache waits for a running sync and starts no other.
func TestCloseWaitsForBackgroundSync(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	previous := fsync
	t.Cleanup(func() { fsync = previous })
	started := make(chan struct{})
	var calls, ended atomic.Int32
	fsync = func(f *os.File) error {
		if calls.Add(1) == 1 {
			close(started)
		}
		time.Sleep(50 * time.Millisecond)
		ended.Add(1)
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c, err := New(ctx, c.fremote, c.opt, addVirtual)
	require.NoError(t, err)
	c.syncDelay = 20 * time.Millisecond
	for i := range 10 {
		item, _ := c.get("f" + strconv.Itoa(i))
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("contents"), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	<-started
	before := calls.Load() // on a slow machine some have started while the files were written
	cancel()
	c.Wait()
	assert.Equal(t, calls.Load(), ended.Load())
	assert.Less(t, calls.Load()-before, int32(4), "one file has two syncs, and the next can have started before the end")
}

// Before the first change of a file its data is synced, without blocking other
// users of the file. Reading a changed file syncs nothing.
func TestSyncBeforeChange(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	r.WriteObject(context.Background(), "f", "contents", time.Now())
	obj, err := c.fremote.NewObject(context.Background(), "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	_, err = item.ReadAt(make([]byte, 8), 0)
	require.NoError(t, err)
	previous := fsync
	t.Cleanup(func() { fsync = previous })
	syncs := 0
	fsync = func(f *os.File) error {
		if syncs++; syncs == 1 {
			assert.Equal(t, c.toOSPath("f"), f.Name())
			if assert.True(t, item.mu.TryLock(), "a long sync blocks readers") {
				item.mu.Unlock()
			}
		}
		return nil
	}
	_, err = item.WriteAt([]byte("n"), 0)
	require.NoError(t, err)
	assert.NotZero(t, syncs)
	require.NoError(t, item.Close(nil))
	syncs = 0
	for range 3 {
		require.NoError(t, item.Open(obj))
		_, err = item.ReadAt(make([]byte, 8), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	assert.Zero(t, syncs)
}

// A rename that fails on the disk leaves both files as they were.
func TestFailedRenameKeepsBothFiles(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	for name, body := range map[string]string{"f": "changes of f", "g": "changes of g"} {
		item, _ := c.get(name)
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte(body), 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
	}
	previous := fsync
	t.Cleanup(func() { fsync = previous })
	fsync = func(f *os.File) error {
		if strings.HasPrefix(filepath.Base(f.Name()), ".admission-") {
			return errors.New("no space left")
		}
		return nil
	}
	require.ErrorContains(t, c.Rename("g", "f", nil), "no space left")
	fsync = previous
	_, queued := c.writeback.Stats()
	assert.Equal(t, 2, queued)
	assert.Empty(t, keptData(t, c.root))
	for _, info := range c.writeback.Queue() {
		require.NoError(t, c.writeback.SetExpiry(info.ID, time.Now(), 0))
	}
	require.Eventually(t, func() bool {
		uploading, queued := c.writeback.Stats()
		return uploading+queued == 0
	}, 10*time.Second, time.Millisecond)
	assert.Equal(t, "changes of f", readRemote(t, r, "f"))
	assert.Equal(t, "changes of g", readRemote(t, r, "g"))
}

// A start after a crash at any step of a rename over another file finds the
// file under the new name and sends it.
func TestCrashWhileRenaming(t *testing.T) {
	const older, newer = "old changes which are longer", "new contents"
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	p := watchPowerCuts(t, c)
	for name, body := range map[string]string{"d/f": older, "tmp/g": newer} {
		item, _ := c.get(name)
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte(body), 0)
		require.NoError(t, err)
		require.NoError(t, item.Sync())
		require.NoError(t, item.Close(nil))
	}
	item, _ := c.get("tmp/g")
	item.mu.Lock()
	record, err := item._recordMove("tmp/g", "d/f", false, nil)
	item.mu.Unlock()
	require.NoError(t, err)
	rel, err := filepath.Rel(config.GetCacheDir(), record)
	require.NoError(t, err)
	p.images = nil
	p.cut()
	assert.FileExists(t, filepath.Join(p.images[0], rel))
	require.NoError(t, os.Rename(c.toOSPath("tmp/g"), c.toOSPath("d/f")))
	p.cut()
	require.NoError(t, os.Remove(c.toOSPathMeta("tmp/g")))
	p.cut()
	body, err := os.ReadFile(record)
	require.NoError(t, err)
	require.NoError(t, os.Rename(record, c.toOSPathMeta("d/f")))
	p.cut()
	for i, image := range p.images {
		p.restart(image, nil)
		assert.Equal(t, newer, readRemote(t, r, "d/f"), "crash %d", i)
		assert.Empty(t, readRemote(t, r, "tmp/g"))
		assert.Empty(t, keptData(t, image))
		_, err = os.Stat(filepath.Join(image, rel))
		assert.ErrorIs(t, err, os.ErrNotExist)
		require.NoError(t, r.Fremote.Mkdir(context.Background(), "d"))
		require.NoError(t, os.Remove(filepath.Join(r.Fremote.Root(), "d/f")))
	}

	// Half a record is one of a rename that has not begun.
	image := p.images[3]
	require.NoError(t, os.WriteFile(filepath.Join(image, rel), body[:len(body)/2], 0o600))
	p.restart(image, nil)
	_, err = os.Stat(filepath.Join(image, rel))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

// The system reports a failed write to the disk only once, so a later sync that
// succeeds does not say that the data is there.
func TestNoSyncedAfterFailedSync(t *testing.T) {
	_, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	previous := fsync
	t.Cleanup(func() { fsync = previous })
	for _, fail := range []bool{false, true} {
		name := "f" + strconv.FormatBool(fail)
		var failed atomic.Bool
		fsync = func(f *os.File) error {
			if fail && f.Name() == c.toOSPath(name) && !failed.Swap(true) {
				return errors.New("input/output error")
			}
			return nil
		}
		item, _ := c.get(name)
		require.NoError(t, item.Open(nil))
		_, err := item.WriteAt([]byte("contents"), 0)
		require.NoError(t, err)
		if fail {
			require.Error(t, item.Sync())
		}
		require.NoError(t, item.Sync())
		var info Info
		_, err = info.read(c.toOSPathMeta(name))
		require.NoError(t, err)
		assert.Equal(t, fail, info.Synced.IsZero())
		require.NoError(t, item.Close(nil))
	}
}
