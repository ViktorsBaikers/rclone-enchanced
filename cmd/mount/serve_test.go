//go:build linux

package mount

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"bazil.org/fuse"
	fusefs "bazil.org/fuse/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// releaseAtDeadline closes the FUSE device shortly before the time limit ends
// the test. This process serves its own calls, so it could not end while one of
// them waits for an answer.
func releaseAtDeadline(t *testing.T) {
	deadline, ok := t.Deadline()
	if !ok {
		return
	}
	timer := time.AfterFunc(time.Until(deadline)-3*time.Second, func() {
		fds, _ := os.ReadDir("/proc/self/fd")
		for _, fd := range fds {
			if name, _ := os.Readlink("/proc/self/fd/" + fd.Name()); name == "/dev/fuse" {
				n, _ := strconv.Atoi(fd.Name())
				_ = syscall.Close(n)
			}
		}
	})
	t.Cleanup(func() { timer.Stop() })
}

// stuckFS has two files: reads of "stuck" wait until release is closed, "file"
// answers and remembers the largest write.
type stuckFS struct {
	waiting atomic.Int32
	release chan struct{}
	largest atomic.Int64
}

type stuckNode struct {
	fs    *stuckFS
	stuck bool
}

func (f *stuckFS) Root() (fusefs.Node, error) { return f, nil }

func (f *stuckFS) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Mode = os.ModeDir | 0700
	return nil
}

func (f *stuckFS) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	return &stuckNode{f, name == "stuck"}, nil
}

func (n *stuckNode) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Mode, a.Size = 0600, 1<<20
	return nil
}

func (n *stuckNode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	resp.Flags |= fuse.OpenDirectIO
	return n, nil
}

func (n *stuckNode) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	if n.stuck {
		n.fs.waiting.Add(1)
		<-n.fs.release
	}
	resp.Data = resp.Data[:req.Size]
	return nil
}

func (n *stuckNode) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	resp.Size = len(req.Data)
	n.fs.largest.Store(max(n.fs.largest.Load(), int64(len(req.Data))))
	return nil
}

// Reads that get no answer do not keep other requests waiting, and a write of
// 1 MiB is one request.
func TestServeBesideStuckReads(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
	releaseAtDeadline(t)
	mountpoint := t.TempDir()
	c, err := fuse.Mount(mountpoint, fuse.Subtype("rclone"), fuse.FSName("test"))
	require.NoError(t, err)
	filesys := &stuckFS{release: make(chan struct{})}
	errChan := make(chan error, 1)
	go func() {
		errChan <- fusefs.New(c, nil).Serve(filesys)
		_ = c.Close()
	}()

	const stuck = 48
	var wg sync.WaitGroup
	for range stuck {
		wg.Go(func() {
			fd, err := syscall.Open(filepath.Join(mountpoint, "stuck"), syscall.O_RDONLY|syscall.O_CLOEXEC, 0) // see TestReadBuffers
			if assert.NoError(t, err) {
				_, err = syscall.Pread(fd, make([]byte, 4096), 0)
				assert.NoError(t, err)
				assert.NoError(t, syscall.Close(fd))
			}
		})
	}
	assert.Eventually(t, func() bool { return filesys.waiting.Load() == stuck }, 10*time.Second, time.Millisecond)

	var done atomic.Int32
	const others, rounds = 8, 200
	for range others {
		wg.Go(func() {
			fd, err := syscall.Open(filepath.Join(mountpoint, "file"), syscall.O_RDWR|syscall.O_CLOEXEC, 0)
			if !assert.NoError(t, err) {
				return
			}
			b := make([]byte, 1<<20)
			for range rounds {
				n, err := syscall.Pread(fd, b[:4096], 0)
				assert.NoError(t, err)
				assert.Equal(t, 4096, n)
				n, err = syscall.Pwrite(fd, b, 0)
				assert.NoError(t, err)
				assert.Equal(t, len(b), n)
			}
			assert.NoError(t, syscall.Close(fd))
			done.Add(1)
		})
	}
	assert.Eventually(t, func() bool { return done.Load() == others }, 20*time.Second, time.Millisecond, "requests wait for the stuck reads")
	close(filesys.release)
	wg.Wait()

	// A buffer that does not start at a page needs one page more.
	want := int64(128 << 10)
	if c.Protocol().GE(fuse.Protocol{Major: 7, Minor: 28}) {
		want = 1<<20 - int64(os.Getpagesize())
	}
	assert.GreaterOrEqual(t, filesys.largest.Load(), want, "largest write")
	assert.NoError(t, fuse.Unmount(mountpoint))
	assert.NoError(t, <-errChan)
}
