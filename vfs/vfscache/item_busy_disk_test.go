package vfscache

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A busy disk can take seconds for the save of which parts are cached and for the
// write of a download. The cached part is read meanwhile. What changes the file or
// its name waits, so that neither of them undoes it.
func TestBusyDisk(t *testing.T) {
	const size, cached = 1 << 20, 256 << 10
	film := bytes.Repeat([]byte("film "), size/5+1)[:size]
	ctx := context.Background()
	write := func(b []byte, off int, s string) []byte {
		b = bytes.Clone(b)
		copy(b[off:], s)
		return b
	}
	for _, act := range []struct {
		name string
		do   func(t *testing.T, c *Cache, item *Item) *Item
		now  string // the name after it
		want []byte
	}{
		{"nothing", func(t *testing.T, c *Cache, item *Item) *Item { return item }, "f", film},
		{"write", func(t *testing.T, c *Cache, item *Item) *Item {
			_, err := item.WriteAt([]byte("NEW"), cached+100)
			require.NoError(t, err)
			return item
		}, "f", write(film, cached+100, "NEW")},
		{"truncate", func(t *testing.T, c *Cache, item *Item) *Item {
			require.NoError(t, item.Truncate(cached+100))
			require.NoError(t, item.Truncate(size))
			return item
		}, "f", append(bytes.Clone(film[:cached+100]), make([]byte, size-cached-100)...)},
		{"rename", func(t *testing.T, c *Cache, item *Item) *Item {
			obj := item.o
			require.NoError(t, c.Rename("f", "g", obj))
			return item
		}, "g", film},
		{"replace", func(t *testing.T, c *Cache, item *Item) *Item {
			other, _ := c.get("other")
			require.NoError(t, other.Open(nil))
			_, err := other.WriteAt([]byte("OTHER"), 0)
			require.NoError(t, err)
			require.NoError(t, c.Rename("other", "f", nil))
			return other
		}, "f", []byte("OTHER")},
		{"remove", func(t *testing.T, c *Cache, item *Item) *Item {
			c.Remove("f")
			other, _ := c.get("f")
			require.NoError(t, other.Open(nil))
			_, err := other.WriteAt([]byte("OTHER"), 0)
			require.NoError(t, err)
			return other
		}, "f", []byte("OTHER")},
		{"reset", func(t *testing.T, c *Cache, item *Item) *Item {
			_, _, err := item.Reset()
			require.NoError(t, err)
			return item
		}, "f", film},
		{"close", func(t *testing.T, c *Cache, item *Item) *Item {
			require.NoError(t, item.Close(nil))
			require.NoError(t, item.Open(item.o))
			return item
		}, "f", film},
	} {
		for _, busy := range []string{"save", "download"} {
			t.Run(busy+"/"+act.name, func(t *testing.T) {
				r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
				r.WriteObject(ctx, "f", string(film), time.Now().Add(-time.Hour))
				obj, err := c.fremote.NewObject(ctx, "f")
				require.NoError(t, err)
				item, _ := c.get("f")
				require.NoError(t, item.Open(obj))
				_, _, err = item.WriteAtNoOverwrite(film[:cached], 0)
				require.NoError(t, err)

				begun, goOn, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var once atomic.Bool
				wait := func() {
					if once.CompareAndSwap(false, true) {
						close(begun)
						<-goOn
					}
				}
				oldStart, oldWrite := startWrite, writeDownload
				defer func() { startWrite, writeDownload = oldStart, oldWrite }()
				if busy == "save" {
					startWrite = func(f *os.File) { wait(); oldStart(f) }
					go func() { defer close(ended); item.saveRead() }()
				} else {
					writeDownload = func(f *os.File, b []byte, off int64) (int, error) {
						wait()
						return oldWrite(f, b, off)
					}
					go func() { defer close(ended); _, _, _ = item.WriteAtNoOverwrite(film[cached:], cached) }()
				}
				<-begun
				release := time.AfterFunc(5*time.Second, func() { close(goOn) })
				saved := make(chan struct{})
				go func() { defer close(saved); item.saveRead() }() // does not make readers wait for the download
				time.Sleep(20 * time.Millisecond)
				start, got := time.Now(), make([]byte, 1000)
				_, err = item.ReadAt(got, 100)
				require.NoError(t, err)
				assert.Less(t, time.Since(start), 3*time.Second)
				assert.True(t, bytes.Equal(film[100:1100], got))

				acted := make(chan *Item)
				go func() { acted <- act.do(t, c, item) }()
				time.Sleep(100 * time.Millisecond)
				if release.Stop() {
					close(goOn)
				}
				now := <-acted
				<-ended
				<-saved

				look := func() {
					if act.now != "f" {
						assert.NoFileExists(t, c.toOSPathMeta("f"))
					}
					var info Info
					exists, err := info.read(c.toOSPathMeta(act.now))
					require.NoError(t, err)
					require.True(t, exists)
					now.mu.Lock()
					defer now.mu.Unlock()
					assert.Equal(t, now.info.Dirty, info.Dirty)
					assert.Equal(t, now.info.Size, info.Size)
					for _, r := range info.Rs {
						assert.True(t, now.info.Rs.Present(r), "%v is not cached", r)
					}
				}
				look() // as after a kill
				got = make([]byte, len(act.want)+1)
				n, _ := now.ReadAt(got, 0)
				assert.True(t, bytes.Equal(act.want, got[:n]), "wrong bytes")
				require.NoError(t, now.Close(nil))
				look()
			})
		}
	}
}

// The first change of a file is on the disk as a change before its first byte is
// written. An older save which is still under way does not come after that.
func TestBusyDiskDirtyBeforeTheFirstByte(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	r.WriteObject(ctx, "f", "contents", time.Now().Add(-time.Hour))
	obj, err := c.fremote.NewObject(ctx, "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	_, _, err = item.WriteAtNoOverwrite([]byte("contents"), 0)
	require.NoError(t, err)
	begun, goOn := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	previous := startWrite
	defer func() { startWrite = previous }()
	startWrite = func(f *os.File) {
		if once.CompareAndSwap(false, true) {
			close(begun)
			<-goOn
		}
	}
	look := func() (data string, dirty bool) {
		b, err := os.ReadFile(c.toOSPath("f"))
		assert.NoError(t, err)
		var info Info
		_, err = info.read(c.toOSPathMeta("f"))
		assert.NoError(t, err)
		return string(b), info.Dirty
	}
	previousSync := fsync
	defer func() { fsync = previousSync }()
	seen := 0
	fsync = func(f *os.File) error { // the save after the write syncs too
		if data, dirty := look(); data != "contents" {
			seen++
			assert.True(t, dirty)
		}
		return previousSync(f)
	}
	saved := make(chan struct{})
	go func() { defer close(saved); item.saveRead() }()
	<-begun
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		_, err := item.WriteAt([]byte("X"), 0)
		assert.NoError(t, err)
	}()
	time.Sleep(50 * time.Millisecond)
	close(goOn)
	<-saved
	<-wrote
	data, dirty := look()
	assert.Equal(t, "Xontents", data)
	assert.True(t, dirty)
	assert.NotZero(t, seen)
	require.NoError(t, item.Close(nil))
}

// What is saved while a program begins to change the file does not come from the
// item without its lock, which the race detector sees.
func TestBusyDiskSaveTakesNothingLater(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	r.WriteObject(ctx, "f", "contents", time.Now().Add(-time.Hour))
	obj, err := c.fremote.NewObject(ctx, "f")
	require.NoError(t, err)
	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	_, _, err = item.WriteAtNoOverwrite([]byte("contents"), 0)
	require.NoError(t, err)
	oldStart, oldSync := startWrite, fsync
	defer func() { startWrite, fsync = oldStart, oldSync }()
	startWrite = func(*os.File) { time.Sleep(50 * time.Millisecond) }
	fsync = func(*os.File) error { return nil }
	saved := make(chan struct{})
	go func() { defer close(saved); item.saveRead() }()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.savingRead
	}, 10*time.Second, time.Millisecond)
	_, err = item.WriteAt([]byte("X"), 0)
	require.NoError(t, err)
	<-saved
	require.NoError(t, item.Close(nil))
}

// A download which is under way when the file is cut neither makes it longer
// again nor counts as cached, and a write in the same place comes after it.
func TestBusyDiskDownloadIsUndone(t *testing.T) {
	r, c := newWrappedCache(t, func(f fs.Fs) fs.Fs { return f }, 24*time.Hour)
	ctx := context.Background()
	old := bytes.Repeat([]byte("o"), 1000)
	r.WriteObject(ctx, "f", string(old), time.Now().Add(-time.Hour))
	obj, err := c.fremote.NewObject(ctx, "f")
	require.NoError(t, err)
	previous := writeDownload
	defer func() { writeDownload = previous }()
	during := func(item *Item, act func()) {
		begun, ended, acted := make(chan struct{}), make(chan struct{}), make(chan struct{})
		writeDownload = func(f *os.File, b []byte, off int64) (int, error) {
			writeDownload = previous
			close(begun)
			time.Sleep(50 * time.Millisecond)
			return previous(f, b, off)
		}
		go func() {
			defer close(ended)
			n, _, err := item.WriteAtNoOverwrite(old[100:], 100)
			assert.NoError(t, err)
			assert.Equal(t, 900, n)
		}()
		<-begun
		go func() { defer close(acted); act() }()
		<-acted
		<-ended
	}

	item, _ := c.get("f")
	require.NoError(t, item.Open(obj))
	during(item, func() {
		item.mu.Lock()
		defer item.mu.Unlock()
		assert.NoError(t, item._truncate(200))
	})
	fi, err := os.Stat(c.toOSPath("f"))
	require.NoError(t, err)
	assert.EqualValues(t, 200, fi.Size())
	item.mu.Lock()
	assert.Equal(t, "[{100 100}]", fmt.Sprint(item.info.Rs))
	require.NoError(t, item._truncate(1000))
	item.info.Rs = nil
	item.mu.Unlock()

	_, err = item.WriteAt([]byte("n"), 0)
	require.NoError(t, err)
	during(item, func() {
		_, err := item.WriteAt([]byte("new"), 500)
		assert.NoError(t, err)
	})
	got := make([]byte, 5)
	_, err = item.ReadAt(got, 499)
	require.NoError(t, err)
	assert.Equal(t, "onewo", string(got))
	require.NoError(t, item.Close(nil))
}
