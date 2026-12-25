//go:build linux

package mount2

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Another client replaces a file which is open: the kernel must not give the
// pages of one version to a program that reads the other.
func TestReplacedWhileOpen(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
	ctx := context.Background()
	older, newer := strings.Repeat("1", 1<<20), strings.Repeat("2", 1<<20+5000)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), []byte(older), 0600))
	f, err := fs.NewFs(ctx, dir)
	require.NoError(t, err)
	vfsOpt := vfscommon.Opt
	vfsOpt.CacheMode = vfscommon.CacheModeFull
	VFS := vfs.New(ctx, f, &vfsOpt)
	defer VFS.Shutdown()
	opt := mountlib.Opt
	opt.DeviceName = "test"
	opt.AttrTimeout = 0
	mountpoint := t.TempDir()
	errChan, unmount, _, err := mount(VFS, mountpoint, &opt)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, unmount())
		require.NoError(t, <-errChan)
	}()

	// Not os.Open: it would poll the file from this process, which serves it.
	open := func() int {
		fd, err := syscall.Open(filepath.Join(mountpoint, "file"), syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		require.NoError(t, err)
		return fd
	}
	read := func(fd int) string {
		b := make([]byte, len(newer))
		n := 0
		for {
			got, err := syscall.Pread(fd, b[n:], int64(n))
			require.NoError(t, err)
			if n += got; got == 0 {
				return string(b[:n])
			}
		}
	}
	old := open()
	defer func() { _ = syscall.Close(old) }()
	assert.True(t, read(old) == older)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "new"), []byte(newer), 0600))
	require.NoError(t, os.Chtimes(filepath.Join(dir, "new"), time.Time{}, time.Now().Add(time.Hour)))
	require.NoError(t, os.Rename(filepath.Join(dir, "new"), filepath.Join(dir, "file")))
	_, err = rc.Calls.Get("vfs/refresh").Fn(ctx, rc.Params{"fs": fs.ConfigString(f)})
	require.NoError(t, err)

	fd := open()
	defer func() { _ = syscall.Close(fd) }()
	for range 2 {
		assert.True(t, read(old) == older, "the old version")
		assert.True(t, read(fd) == newer, "the new version")
	}
}
