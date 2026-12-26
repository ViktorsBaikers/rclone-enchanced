package vfscache

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowFs sends each range with about 16 MiB/s and notes how far it was asked.
type slowFs struct {
	fs.Fs
	mu  sync.Mutex
	end int64
}

type slowObject struct {
	fs.Object
	f *slowFs
}

type slowBody struct{ io.ReadCloser }

func (f *slowFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &slowObject{Object: o, f: f}, nil
}

func (f *slowFs) asked() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.end
}

func (o *slowObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	for _, option := range options {
		if r, ok := option.(*fs.RangeOption); ok {
			o.f.mu.Lock()
			o.f.end = max(o.f.end, r.End+1)
			o.f.mu.Unlock()
		}
	}
	in, err := o.Object.Open(ctx, options...)
	return slowBody{in}, err
}

func (b slowBody) Read(p []byte) (int, error) {
	time.Sleep(4 * time.Millisecond)
	return b.ReadCloser.Read(p[:min(len(p), 64*1024)])
}

// The read ahead ends with the last close, but the file stays open for a while,
// and whatever comes next gets the right bytes.
func TestItemLastCloseEndsTheReadAhead(t *testing.T) {
	ctx := context.Background()
	const mib = 1 << 20
	const size, begun, window = 48 * mib, 6 * mib, 16 * mib
	contents := strings.Repeat(random.String(1021), size/1021+1)[:size]
	f := &slowFs{}
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { f.Fs = inner; return f }, 24*time.Hour)
	c.opt.HandleCaching = fs.Duration(time.Minute)
	c.opt.ChunkSize, c.opt.ChunkStreams, c.opt.ReadAhead = mib, 4, window
	require.NoError(t, r.Fremote.Mkdir(ctx, ""))
	require.NoError(t, os.WriteFile(filepath.Join(r.Fremote.Root(), "film"), []byte(contents), 0o600))
	obj, err := c.fremote.NewObject(ctx, "film")
	require.NoError(t, err)
	read := func(t *testing.T, item *Item, pos, n int64) {
		buf := make([]byte, n)
		_, err := item.ReadAt(buf, pos)
		require.NoError(t, err)
		assert.True(t, contents[pos:pos+n] == string(buf), "wrong bytes")
	}
	grace := func(item *Item) bool {
		item.mu.Lock()
		defer item.mu.Unlock()
		return item.fd != nil && item.downloaders != nil && item.graceTimer != nil
	}
	for _, test := range []struct {
		name string
		then func(t *testing.T, item *Item)
	}{
		{"open again and read all", func(t *testing.T, item *Item) {
			require.NoError(t, item.Open(obj))
			for pos := int64(0); pos < size; pos += mib {
				read(t, item, pos, mib)
			}
			require.NoError(t, item.Close(nil))
		}},
		{"one of two closes", func(t *testing.T, item *Item) {
			require.NoError(t, item.Open(obj))
			require.NoError(t, item.Open(obj))
			read(t, item, begun, mib)
			require.NoError(t, item.Close(nil))
			require.Eventually(t, func() bool { return f.asked() >= begun+4*4*mib }, 10*time.Second, time.Millisecond)
			require.NoError(t, item.Close(nil))
		}},
		{"write", func(t *testing.T, item *Item) {
			require.NoError(t, item.Open(obj))
			_, err := item.WriteAt([]byte(contents[10:20]), 10)
			require.NoError(t, err)
			require.NoError(t, item.Close(nil)) // loads the rest
			item.mu.Lock()
			assert.True(t, item.info.Rs.Present(ranges.Range{Pos: 0, Size: size}))
			item.mu.Unlock()
		}},
		{"reset", func(t *testing.T, item *Item) {
			rr, _, err := item.Reset()
			require.NoError(t, err)
			assert.Equal(t, SkippedGrace, rr)
			item.closeAfterGrace()
			rr, _, err = item.Reset()
			require.NoError(t, err)
			assert.Equal(t, RemovedNotInUse, rr)
		}},
		{"remove", func(_ *testing.T, item *Item) { c.Remove(item.name) }},
		{"the cache stops", func(t *testing.T, item *Item) {
			item.endGrace()
			assert.False(t, grace(item))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c.Remove("film")
			f.mu.Lock()
			f.end = 0
			f.mu.Unlock()
			item, _ := c.get("film")
			require.NoError(t, item.Open(obj))
			for pos := int64(0); pos < begun; pos += mib {
				read(t, item, pos, mib)
			}
			require.NoError(t, item.Close(nil))
			time.Sleep(50 * time.Millisecond)
			asked := f.asked()
			time.Sleep(500 * time.Millisecond)
			assert.LessOrEqual(t, f.asked(), asked+mib, "it only stops with a chunk in hand")
			assert.True(t, grace(item), "the file stays open")
			test.then(t, item)
			c.Remove("film")
		})
	}
}

// The end of the read ahead needs locks which a running write holds while it
// waits for the item, so the close must not wait for it with the item locked.
func TestItemCloseWhileItLoads(t *testing.T) {
	ctx := context.Background()
	const mib = 1 << 20
	f := &slowFs{}
	r, c := newWrappedCache(t, func(inner fs.Fs) fs.Fs { f.Fs = inner; return f }, 24*time.Hour)
	c.opt.HandleCaching = fs.Duration(time.Minute)
	c.opt.ChunkSize, c.opt.ChunkStreams, c.opt.ReadAhead = mib, 4, 16*mib
	require.NoError(t, r.Fremote.Mkdir(ctx, ""))
	require.NoError(t, os.WriteFile(filepath.Join(r.Fremote.Root(), "film"), make([]byte, 32*mib), 0o600))
	obj, err := c.fremote.NewObject(ctx, "film")
	require.NoError(t, err)
	item, _ := c.get("film")
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		for i := range int64(200) {
			assert.NoError(t, item.Open(obj))
			_, err := item.ReadAt(buf, i*64*1024)
			assert.NoError(t, err)
			assert.NoError(t, item.Close(nil))
			time.Sleep(time.Millisecond)
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("a close hangs")
	}
}
