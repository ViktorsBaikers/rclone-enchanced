//go:build linux

package mount

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/rclone/rclone/vfs/vfstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestMount(t *testing.T) {
	vfstest.RunTests(t, false, vfscommon.CacheModeOff, true, mount)
}

// The kernel lets so many reads of slow files wait side by side.
func TestMaxBackground(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
	f, err := fs.NewFs(context.Background(), t.TempDir())
	require.NoError(t, err)
	VFS := vfs.New(context.Background(), f, nil)
	defer VFS.Shutdown()
	opt := mountlib.Opt
	opt.DeviceName = "test"
	mountpoint := t.TempDir()
	errChan, unmount, _, err := mount(VFS, mountpoint, &opt)
	require.NoError(t, err)
	info, err := os.Stat(mountpoint)
	require.NoError(t, err)
	for name, want := range map[string]int{"max_background": 128, "congestion_threshold": 96} {
		path := fmt.Sprintf("/sys/fs/fuse/connections/%d/%s", unix.Minor(info.Sys().(*syscall.Stat_t).Dev), name)
		if got, err := os.ReadFile(path); assert.NoError(t, err) {
			assert.Equal(t, fmt.Sprint(want), strings.TrimSpace(string(got)), name)
		}
	}
	require.NoError(t, unmount())
	require.NoError(t, <-errChan)
}

// A folder and a link made here are gone as soon as any other one when another
// computer renames them.
func TestMadeHereRenamedElsewhere(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
	remote := t.TempDir()
	f, err := fs.NewFs(context.Background(), remote)
	require.NoError(t, err)
	vfsOpt := vfscommon.Opt
	vfsOpt.Links = true
	vfsOpt.DirCacheTime = 0
	VFS := vfs.New(context.Background(), f, &vfsOpt)
	defer VFS.Shutdown()
	opt := mountlib.Opt
	opt.DeviceName = "test"
	opt.AttrTimeout = fs.Duration(10 * time.Millisecond)
	mountpoint := t.TempDir()
	errChan, unmount, _, err := mount(VFS, mountpoint, &opt)
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(filepath.Join(mountpoint, "dir"), 0o777))
	require.NoError(t, os.Symlink("dir", filepath.Join(mountpoint, "link")))
	for name, leaf := range map[string]string{"dir": "dir", "link": "link" + fs.LinkSuffix} {
		require.NoError(t, os.Rename(filepath.Join(remote, leaf), filepath.Join(remote, "new "+leaf)))
		assert.Eventually(t, func() bool {
			_, err := os.Lstat(filepath.Join(mountpoint, name))
			return os.IsNotExist(err)
		}, 5*time.Second, 20*time.Millisecond, name)
	}
	require.NoError(t, unmount())
	require.NoError(t, <-errChan)
}
