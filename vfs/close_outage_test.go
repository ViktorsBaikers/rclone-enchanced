package vfs

import (
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/lib/atexit"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// outageFs answers no reads while down is set.
type outageFs struct {
	fs.Fs
	down atomic.Bool // answers with an error
	mute atomic.Bool // does not answer
	puts atomic.Int32
}

func (f *outageFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	f.puts.Add(1)
	return f.Fs.Put(ctx, in, src, options...)
}

func (o *outageObject) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	o.f.puts.Add(1)
	return o.Object.Update(ctx, in, src, options...)
}

type outageObject struct {
	fs.Object
	f *outageFs
}

func (f *outageFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &outageObject{Object: o, f: f}, nil
}

func (f *outageFs) List(ctx context.Context, dir string) (entries fs.DirEntries, err error) {
	entries, err = f.Fs.List(ctx, dir)
	for i, entry := range entries {
		if o, ok := entry.(fs.Object); ok {
			entries[i] = &outageObject{Object: o, f: f}
		}
	}
	return entries, err
}

func (o *outageObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if o.f.mute.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if o.f.down.Load() {
		return nil, errors.New("server is down")
	}
	return o.Object.Open(ctx, options...)
}

// A changed file which is closed while the server does not answer stays usable
// and is uploaded complete once the server is back.
func TestCloseDuringOutage(t *testing.T) {
	testCloseDuringOutage(t, func(f *outageFs) *atomic.Bool { return &f.down })
}

// The same, but the server accepts the request and does not answer: the close
// ends after the limit for a read without data.
func TestCloseWhileServerIsSilent(t *testing.T) {
	// What lives as long as the process must not belong to the test bubble.
	_ = pool.Global()
	atexit.Unregister(atexit.Register(func() {}))
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		testCloseDuringOutage(t, func(f *outageFs) *atomic.Bool { return &f.mute })
		assert.Less(t, time.Since(start), 2*time.Minute)
	})
}

func testCloseDuringOutage(t *testing.T, broken func(f *outageFs) *atomic.Bool) {
	const size = 4 << 20
	r := fstest.NewRun(t)
	contents := random.String(size)
	putRemote(t, r, "f", contents)
	f := &outageFs{Fs: r.Fremote}
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.WriteBack = fs.Duration(24 * time.Hour)
	opt.ReadAhead = 0
	v := New(context.Background(), f, &opt)
	t.Cleanup(func() { cleanupVFS(t, v) })
	h, err := v.OpenFile("f", os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = h.WriteAt([]byte("tag"), 0)
	require.NoError(t, err)
	broken(f).Store(true)
	require.NoError(t, h.Close())
	assert.Equal(t, 1, v.cache.Stats()["uploadsQueued"])

	broken(f).Store(false)
	uploadNow(t, v)
	want := "tag" + contents[3:]
	assert.True(t, want == getRemote(t, r, "f"), "the upload is not complete")
	assert.Nil(t, v.cache.DirtyItem("f"))
	assert.Equal(t, int32(1), f.puts.Load())
	got, err := v.ReadFile("f")
	require.NoError(t, err)
	assert.True(t, want == string(got))
}
