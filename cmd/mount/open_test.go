//go:build linux

package mount

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// While a writer bypasses the page cache no other handle of the file uses it.
func TestOpenFlags(t *testing.T) {
	f, err := fs.NewFs(context.Background(), t.TempDir())
	require.NoError(t, err)
	vfsOpt := vfscommon.Opt
	vfsOpt.CacheMode = vfscommon.CacheModeFull
	v := vfs.New(context.Background(), f, &vfsOpt)
	defer v.Shutdown()
	node, err := v.OpenFile("file", os.O_WRONLY|os.O_CREATE, 0600)
	require.NoError(t, err)
	require.NoError(t, node.Close())

	const r, w, rw = fuse.OpenReadOnly, fuse.OpenWriteOnly, fuse.OpenReadWrite
	for _, test := range []struct {
		name      string
		opt       mountlib.Options
		open      []fuse.OpenFlags
		direct    []bool
		closed    int // this one is closed then
		then      fuse.OpenFlags
		thenFlags bool
	}{
		{"writer closed", mountlib.Options{}, []fuse.OpenFlags{w}, []bool{true}, 0, r, false},
		{"readers during a write", mountlib.Options{}, []fuse.OpenFlags{w, r, rw}, []bool{true, true, true}, 0, r, true},
		{"reader stays after a write", mountlib.Options{}, []fuse.OpenFlags{w, r}, []bool{true, true}, 0, w, false},
		{"writer after a reader", mountlib.Options{}, []fuse.OpenFlags{r, w}, []bool{false, false}, 0, r, false},
		{"reads and writes", mountlib.Options{}, []fuse.OpenFlags{rw, w}, []bool{false, false}, 1, w, false},
		{"write-back cache", mountlib.Options{WritebackCache: true}, []fuse.OpenFlags{w, r}, []bool{false, false}, 1, w, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			fsys := NewFS(v, &test.opt)
			open := func(flags fuse.OpenFlags) (*FileHandle, bool) {
				h, err := v.OpenFile("file", int(flags), 0600)
				require.NoError(t, err)
				var resp fuse.OpenResponse
				return fsys.newHandle(h, flags, &resp), resp.Flags&fuse.OpenDirectIO != 0
			}
			var handles []*FileHandle
			for i, flags := range test.open {
				fh, direct := open(flags)
				assert.Equal(t, test.direct[i], direct, "handle %d", i)
				handles = append(handles, fh)
			}
			require.NoError(t, handles[test.closed].Release(context.Background(), nil))
			fh, direct := open(test.then)
			assert.Equal(t, test.thenFlags, direct, "last handle")
			handles[test.closed] = fh
			for _, fh := range handles {
				require.NoError(t, fh.Release(context.Background(), nil))
			}
			assert.Empty(t, fsys.openFiles.files)
		})
	}
}

// A program that opens a file right after it has written it gets a handle with
// the page cache, though the kernel sends the release of the writer late.
func TestOpenWaitsForRelease(t *testing.T) {
	f, err := fs.NewFs(context.Background(), t.TempDir())
	require.NoError(t, err)
	vfsOpt := vfscommon.Opt
	vfsOpt.CacheMode = vfscommon.CacheModeFull
	v := vfs.New(context.Background(), f, &vfsOpt)
	defer v.Shutdown()
	for _, test := range []struct {
		name           string
		flush, more    bool // the writer is closed once, and writes again then
		release        bool
		direct, atOnce bool
	}{
		{name: "closed", flush: true, release: true},
		{name: "one of two descriptors closed", flush: true, direct: true},
		{name: "writes after that", flush: true, more: true, direct: true, atOnce: true},
		{name: "open", direct: true, atOnce: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fsys := NewFS(v, &mountlib.Options{})
			open := func(flags fuse.OpenFlags) (*FileHandle, bool) {
				h, err := v.OpenFile("file", int(flags)|os.O_CREATE, 0600)
				require.NoError(t, err)
				var resp fuse.OpenResponse
				return fsys.newHandle(h, flags, &resp), resp.Flags&fuse.OpenDirectIO != 0
			}
			w, direct := open(fuse.OpenWriteOnly)
			require.True(t, direct)
			if test.flush {
				require.NoError(t, w.Flush(context.Background(), nil))
			}
			if test.more {
				require.NoError(t, w.Write(context.Background(), &fuse.WriteRequest{Data: []byte("x")}, &fuse.WriteResponse{}))
			}
			var wg sync.WaitGroup
			release := func() { assert.NoError(t, w.Release(context.Background(), nil)) }
			if test.release {
				wg.Go(func() {
					time.Sleep(releaseWait / 5)
					release()
				})
			}
			start := time.Now()
			r, direct := open(fuse.OpenReadOnly)
			assert.Equal(t, test.direct, direct)
			if test.atOnce {
				assert.Less(t, time.Since(start), releaseWait)
			}
			if direct { // the writer stays, so the next ones don't wait for it
				start = time.Now()
				next, _ := open(fuse.OpenReadOnly)
				assert.Less(t, time.Since(start), releaseWait)
				require.NoError(t, next.Release(context.Background(), nil))
			}
			wg.Wait()
			if !test.release {
				release()
			}
			require.NoError(t, r.Release(context.Background(), nil))
			assert.Empty(t, fsys.openFiles.files)
		})
	}
}

// Programs that read a file while it is written see the bytes written so far,
// never the zeros of a page that ended with the file.
func TestReadDuringWrite(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
	releaseAtDeadline(t)
	f, err := fs.NewFs(context.Background(), t.TempDir())
	require.NoError(t, err)
	vfsOpt := vfscommon.Opt
	vfsOpt.CacheMode = vfscommon.CacheModeFull
	v := vfs.New(context.Background(), f, &vfsOpt)
	defer v.Shutdown()
	opt := mountlib.Opt
	opt.DeviceName = "test"
	mountpoint := t.TempDir()
	errChan, unmount, _, err := mount(v, mountpoint, &opt)
	require.NoError(t, err)
	// This process serves its own calls, so it must not end during one: from
	// here on nothing stops the test before the unmount.
	defer func() {
		assert.NoError(t, unmount())
		assert.NoError(t, <-errChan)
	}()

	want := make([]byte, 3<<20)
	_, _ = rand.New(rand.NewSource(1)).Read(want)
	for i := range want {
		want[i] |= 1 // no zeros
	}
	path := filepath.Join(mountpoint, "file")
	for _, step := range []int{1000, 5000, 100_000} {
		w, err := syscall.Open(path, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_TRUNC|syscall.O_CLOEXEC, 0600) // see TestReadBuffers
		if !assert.NoError(t, err) {
			return
		}
		var written atomic.Int64
		var stop atomic.Bool
		var wg sync.WaitGroup
		for i := range 4 {
			wg.Go(func() {
				fd := -1
				defer func() { _ = syscall.Close(fd) }()
				b := make([]byte, 20_000)
				for n := 0; !stop.Load(); n++ {
					if fd < 0 || i%2 == 0 && n%5 == 0 { // the others keep the first handle
						_ = syscall.Close(fd)
						var err error
						fd, err = syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
						if !assert.NoError(t, err) {
							return
						}
					}
					off := max(written.Load()-int64(len(b)/2), 0)
					got, err := syscall.Pread(fd, b, off)
					if !assert.NoError(t, err) || !assert.True(t, string(b[:got]) == string(want[off:off+int64(got)]), "step %d reader %d: wrong bytes in %d at %d", step, i, got, off) {
						return
					}
				}
			})
		}
		for off := 0; off < min(len(want), step*500); off += step {
			end := min(off+step, len(want))
			n, err := syscall.Write(w, want[off:end])
			if !assert.NoError(t, err) || !assert.Equal(t, end-off, n) {
				break
			}
			written.Store(int64(end))
		}
		stop.Store(true)
		wg.Wait()
		assert.NoError(t, syscall.Close(w))
	}
}
