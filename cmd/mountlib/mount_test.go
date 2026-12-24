package mountlib_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A mount that could not be unmounted goes on, and so does its VFS, until the
// mount ends.
func TestFailedUnmountKeepsVFS(t *testing.T) {
	f, err := fs.NewFs(context.Background(), t.TempDir())
	require.NoError(t, err)
	busy := errors.New("busy")
	errChan := make(chan error)
	mount := func(*vfs.VFS, string, *mountlib.Options) (<-chan error, func() error, string, error) {
		return errChan, func() error { return busy }, "", nil
	}
	mnt := mountlib.NewMountPoint(mount, t.TempDir(), f, &mountlib.Opt, &vfscommon.Opt)
	_, err = mnt.Mount()
	require.NoError(t, err)

	require.ErrorIs(t, mnt.Unmount(), busy)
	if assert.True(t, mnt.VFS.Hold(), "the VFS was shut down under a mount") {
		mnt.VFS.Shutdown()
	}
	close(errChan)
	require.NoError(t, mnt.Wait())
	assert.False(t, mnt.VFS.Hold(), "the VFS goes on after its mount")

	mnt = mountlib.NewMountPoint(mount, t.TempDir(), f, &mountlib.Opt, &vfscommon.Opt)
	_, err = mnt.Mount()
	require.NoError(t, err)
	mnt.UnmountFn = func() error { return nil }
	require.NoError(t, mnt.Unmount())
	assert.False(t, mnt.VFS.Hold(), "the VFS goes on after an unmount")
}
