package vfscache

import (
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/vfs/vfscache/downloaders"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gatedFs holds back every Open until the gate is opened.
type gatedFs struct {
	fs.Fs
	opening chan struct{} // receives one value per Open which waits
	gate    chan struct{}
}

type gatedObject struct {
	fs.Object
	f *gatedFs
}

func (f *gatedFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &gatedObject{Object: o, f: f}, nil
}

func (o *gatedObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	select {
	case o.f.opening <- struct{}{}:
	default:
	}
	select {
	case <-o.f.gate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return o.Object.Open(ctx, options...)
}

func newGatedCache(t *testing.T) (*fstest.Run, *Cache, *gatedFs) {
	var f *gatedFs
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs {
		f = &gatedFs{Fs: inner, opening: make(chan struct{}, 1), gate: make(chan struct{})}
		return f
	}, 24*time.Hour)
	return r, c, f
}

// whileBusy calls also again and again until act has returned.
func whileBusy(t *testing.T, act, also func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				also()
			}
		}
	})
	act()
	close(done)
	wg.Wait()
}

// A reader which waits for a range while the downloaders are closed or the
// item loses its file gets the right bytes or an error, never the hole of the
// sparse cache file.
func TestItemWaitingReaderNeverReadsHole(t *testing.T) {
	const size, off, length = 2 << 20, 4096, 1 << 20
	contents := strings.Repeat(random.String(1021), size/1021+1)[:size]
	for _, test := range []struct {
		name     string
		act      func(t *testing.T, c *Cache, item *Item)
		mustRead bool
	}{
		{"rename", func(t *testing.T, c *Cache, item *Item) {
			obj, err := c.fremote.NewObject(context.Background(), "new.bin")
			require.NoError(t, err)
			require.NoError(t, c.Rename("file.bin", "new.bin", obj))
		}, true},
		{"rename_without_object", func(t *testing.T, c *Cache, item *Item) {
			require.NoError(t, c.Rename("file.bin", "new.bin", nil))
		}, true},
		{"remove", func(t *testing.T, c *Cache, item *Item) {
			c.Remove("file.bin")
		}, true},
		{"truncate", func(t *testing.T, c *Cache, item *Item) {
			require.NoError(t, item.Truncate(off+100))
		}, false},
		{"truncate_meanwhile", func(t *testing.T, c *Cache, item *Item) {
			require.NoError(t, item.Truncate(off+100))
		}, false},
		{"truncate_and_stat", func(t *testing.T, c *Cache, item *Item) {
			whileBusy(t, func() { require.NoError(t, item.Truncate(off+100)) }, func() {
				_, err := item.GetSize()
				assert.NoError(t, err)
			})
		}, false},
		{"truncate_and_open", func(t *testing.T, c *Cache, item *Item) {
			o, err := c.fremote.NewObject(context.Background(), "file.bin")
			require.NoError(t, err)
			whileBusy(t, func() { require.NoError(t, item.Truncate(off+100)) }, func() {
				if assert.NoError(t, item.Open(o)) {
					assert.NoError(t, item.Close(nil))
				}
			})
		}, false},
		{"reset", func(t *testing.T, c *Cache, item *Item) {
			rr, _, err := item.Reset()
			require.NoError(t, err)
			require.Equal(t, SkippedPendingAccess, rr)
		}, true},
		{"last_close", func(t *testing.T, c *Cache, item *Item) {
			_ = item.Close(nil)
		}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, c, f := newGatedCache(t)
			r.WriteObject(context.Background(), "file.bin", contents, time.Now())
			r.WriteObject(context.Background(), "new.bin", contents, time.Now())
			item, _ := c.get("file.bin")
			obj, err := c.fremote.NewObject(context.Background(), "file.bin")
			require.NoError(t, err)
			require.NoError(t, item.Open(obj))
			// A range at the start, so that the item is not empty.
			item.mu.Lock()
			_, err = item.fd.WriteAt([]byte(contents[:100]), 0)
			item._written(0, 100)
			item.mu.Unlock()
			require.NoError(t, err)

			var n int
			buf := make([]byte, length)
			var wg sync.WaitGroup
			wg.Go(func() { n, err = item.ReadAt(buf, off) })
			<-f.opening
			require.Eventually(t, func() bool {
				item.mu.Lock()
				defer item.mu.Unlock()
				return item.pendingAccesses > 0
			}, 10*time.Second, time.Millisecond)
			acted := make(chan struct{})
			go func() {
				defer close(acted)
				test.act(t, c, item)
			}()
			wait := 100 * time.Millisecond
			if strings.HasPrefix(test.name, "truncate_") {
				wait = time.Millisecond // the file is not cut yet when the reader wakes up
			}
			select {
			case <-acted:
			case <-time.After(wait):
			}
			close(f.gate)
			<-acted
			wg.Wait()

			assert.True(t, contents[off:off+n] == string(buf[:n]), "wrong bytes")
			if test.mustRead {
				require.NoError(t, err)
				assert.Equal(t, length, n)
			}
			if test.name == "last_close" {
				assert.Error(t, err)
				assert.Nil(t, item.downloaders)
				return
			}
			// A second reader is served as well.
			if test.mustRead {
				n, err = item.ReadAt(buf, 2*off)
				require.NoError(t, err)
				assert.True(t, contents[2*off:2*off+n] == string(buf[:n]), "wrong bytes")
			}
			require.NoError(t, item.Close(nil))
		})
	}
}

// A close does not wait for ever for a source that hangs, and also ends the
// downloaders which a waiting reader made while it was waiting.
func TestItemCloseWithHangingSource(t *testing.T) {
	r, c, f := newGatedCache(t)
	r.WriteObject(context.Background(), "file.bin", "contents", time.Now())
	item, _ := c.get("file.bin")
	obj, err := c.fremote.NewObject(context.Background(), "file.bin")
	require.NoError(t, err)
	require.NoError(t, item.Open(obj))
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = item.ReadAt(make([]byte, 8), 0) })
	<-f.opening
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = item.Close(nil)
	}()
	require.Eventually(t, func() bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		if item.downloaders != nil {
			return false
		}
		item.downloaders = downloaders.New(c.ctx, item, c.opt, item.name, obj)
		return true
	}, 10*time.Second, time.Millisecond)
	select {
	case <-closed:
	case <-time.After(30 * time.Second):
		t.Fatal("the close hangs")
	}
	wg.Wait()
	assert.Nil(t, item.downloaders)
}

// A rename waits for the remote with the uploads paused. An edited file is read
// from the cache meanwhile.
func TestItemReadDoesNotWaitForPausedUploads(t *testing.T) {
	r, c, f := newGatedCache(t)
	close(f.gate)
	r.WriteObject(context.Background(), "file.bin", "contents", time.Now())
	item, _ := c.get("file.bin")
	obj, err := c.fremote.NewObject(context.Background(), "file.bin")
	require.NoError(t, err)
	require.NoError(t, item.Open(obj))
	_, err = item.WriteAt([]byte("more"), 8)
	require.NoError(t, err)
	pause := c.PauseUploads("file.bin")
	resume := time.AfterFunc(5*time.Second, pause.Resume)
	start, buf := time.Now(), make([]byte, 12)
	n, err := item.ReadAt(buf, 0)
	assert.Less(t, time.Since(start), 3*time.Second)
	require.NoError(t, err)
	assert.Equal(t, "contentsmore", string(buf[:n]))
	if resume.Stop() {
		pause.Resume()
	}
	require.NoError(t, item.Close(nil))
}
