//go:build linux

package mount

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Reads of all sizes at the same time get their own bytes, although the
// buffers are used again, and a read does not leave its size as garbage.
func TestReadBuffers(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
	releaseAtDeadline(t)
	want := make([]byte, 16<<20+4321)
	_, _ = rand.New(rand.NewSource(1)).Read(want)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), want, 0600))
	f, err := fs.NewFs(context.Background(), dir)
	require.NoError(t, err)
	VFS := vfs.New(context.Background(), f, nil)
	defer VFS.Shutdown()
	opt := mountlib.Opt
	opt.DeviceName = "test"
	opt.DirectIO = true // each read reaches rclone with its own size
	mountpoint := t.TempDir()
	errChan, unmount, _, err := mount(VFS, mountpoint, &opt)
	require.NoError(t, err)

	// Not os.Open: it would poll the file from this process, which serves it.
	open := func() int {
		fd, err := syscall.Open(filepath.Join(mountpoint, "file"), syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		require.NoError(t, err)
		return fd
	}
	var wg sync.WaitGroup
	for i := range 4 {
		fd := open()
		wg.Go(func() {
			defer func() { _ = syscall.Close(fd) }()
			sizes := []int{128 << 10, 4096, 1, 100_000, 300_000}
			for off, n := 0, i; off < len(want); n++ {
				b := make([]byte, sizes[n%len(sizes)])
				got, err := syscall.Pread(fd, b, int64(off))
				if !assert.NoError(t, err) || !assert.Equal(t, min(len(b), len(want)-off), got) ||
					!assert.True(t, string(b[:got]) == string(want[off:off+got]), "wrong bytes at %d", off) {
					return
				}
				off += got
			}
		})
	}
	wg.Wait()

	for _, size := range []int{128 << 10, 256 << 10, 1 << 20} { // cat reads 256 KiB at once
		fd := open()
		b := make([]byte, size)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for off := 0; off < len(want); off += len(b) {
			_, err := syscall.Pread(fd, b, int64(off))
			require.NoError(t, err)
		}
		runtime.ReadMemStats(&after)
		require.NoError(t, syscall.Close(fd))
		assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(len(want)), "bytes allocated to read %d bytes in parts of %d", len(want), size)
	}

	require.NoError(t, unmount())
	require.NoError(t, <-errChan)
}
