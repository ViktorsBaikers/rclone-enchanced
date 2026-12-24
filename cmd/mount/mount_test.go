//go:build linux

package mount

import (
	"context"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"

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
