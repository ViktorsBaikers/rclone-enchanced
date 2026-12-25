//go:build linux

package mount

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"bazil.org/fuse"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func skipWithoutFUSE(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("no FUSE")
	}
}

// deadMount leaves a mount behind as an rclone does that is killed.
func deadMount(t *testing.T, dir, subtype string) {
	c, err := fuse.Mount(dir, fuse.Subtype(subtype), fuse.FSName("earlier:"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = fuse.Unmount(dir) })
	require.NoError(t, c.Close())
	_, err = os.ReadDir(dir)
	require.ErrorContains(t, err, "not connected")
}

// unmount tries again for a while, because another program can look into a new
// mount and keep it busy for a moment.
func unmount(t *testing.T, unmountFn func() error) {
	err := unmountFn()
	for start := time.Now(); err != nil && time.Since(start) < 5*time.Second; err = unmountFn() {
		t.Logf("unmount again: %v", err)
		time.Sleep(50 * time.Millisecond)
	}
	require.NoError(t, err)
}

func newMount(t *testing.T, dir string) *mountlib.MountPoint {
	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, "film"), []byte("film"), 0o600))
	f, err := fs.NewFs(context.Background(), source)
	require.NoError(t, err)
	opt := mountlib.Opt
	return mountlib.NewMountPoint(mount, dir, f, &opt, &vfscommon.Opt)
}

// requireFilm reads in a process of its own: this one serves the mount, and if it
// waited for itself in the kernel, nothing could end it.
func requireFilm(t *testing.T, dir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	got, err := exec.CommandContext(ctx, "cat", filepath.Join(dir, "film")).Output()
	require.NoError(t, err)
	require.Equal(t, "film", string(got))
}

func TestMountOnDeadMount(t *testing.T) {
	skipWithoutFUSE(t)
	t.Run("own", func(t *testing.T) {
		dir := t.TempDir()
		deadMount(t, dir, "rclone")
		mnt := newMount(t, dir)
		_, err := mnt.Mount()
		require.NoError(t, err)
		requireFilm(t, dir)
		unmount(t, mnt.Unmount)
		require.NoError(t, mnt.Wait())
	})
	t.Run("of another program", func(t *testing.T) {
		dir := t.TempDir()
		deadMount(t, dir, "other")
		_, err := newMount(t, dir).Mount()
		require.ErrorContains(t, err, "already mounted")
		require.Error(t, mountlib.CheckMountEmpty(dir), "unmounted")
	})
	t.Run("alive", func(t *testing.T) {
		dir := t.TempDir()
		mnt := newMount(t, dir)
		_, err := mnt.Mount()
		require.NoError(t, err)
		_, err = newMount(t, dir).Mount()
		require.ErrorContains(t, err, "already mounted")
		requireFilm(t, dir)
		unmount(t, mnt.Unmount)
		require.NoError(t, mnt.Wait())
	})
	t.Run("folder with files", func(t *testing.T) {
		dir := t.TempDir()
		deadMount(t, dir, "rclone")
		unmount(t, func() error { return fuse.Unmount(dir) })
		require.NoError(t, os.WriteFile(filepath.Join(dir, "a"), nil, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "b"), nil, 0o600))
		_, err := newMount(t, dir).Mount()
		require.ErrorContains(t, err, "holds 2 files or folders")
	})
}

// At its end rclone takes away its mount also if it is in use, but no other one
// at the same place.
func TestMountInUseAtEnd(t *testing.T) {
	skipWithoutFUSE(t)
	dir := t.TempDir()
	var conn *fuse.Conn
	ended := make(chan error, 1)
	mnt := newMount(t, dir)
	mnt.MountFn = func(*vfs.VFS, string, *mountlib.Options) (_ <-chan error, _ func() error, _ string, err error) {
		conn, err = fuse.Mount(dir, fuse.Subtype("rclone"))
		return ended, func() error { return fuse.Unmount(dir) }, dir, err
	}
	_, err := mnt.Mount()
	require.NoError(t, err)
	t.Cleanup(func() { _ = fuse.Unmount(dir) })
	user, err := unix.Open(dir, unix.O_PATH, 0)
	require.NoError(t, err)
	defer func() { _ = unix.Close(user) }()
	require.ErrorContains(t, mnt.Unmount(), "busy")
	require.NoError(t, conn.Close())
	ended <- nil
	require.NoError(t, mnt.Wait())
	require.NoError(t, mountlib.CheckMountEmpty(dir), "left behind")

	next := newMount(t, dir)
	_, err = next.Mount()
	require.NoError(t, err)
	mnt = newMount(t, t.TempDir())
	mnt.MountFn = func(*vfs.VFS, string, *mountlib.Options) (<-chan error, func() error, string, error) {
		return ended, func() error { return fuse.Unmount(dir) }, dir, nil
	}
	_, err = mnt.Mount()
	require.NoError(t, err)
	ended <- nil
	require.NoError(t, mnt.Wait())
	requireFilm(t, dir)
	unmount(t, next.Unmount)
	require.NoError(t, next.Wait())
}

// A living rclone answers for statfs only when its remote has answered, and a
// process that waits for that cannot be ended.
func TestMountOnLivingMountAsksNoRemote(t *testing.T) {
	skipWithoutFUSE(t)
	dir := t.TempDir()
	conn, err := fuse.Mount(dir, fuse.Subtype("rclone"))
	require.NoError(t, err)
	asked := make(chan bool)
	go func() {
		remote := false
		for {
			req, err := conn.ReadRequest()
			if err != nil {
				asked <- remote
				return
			}
			switch req := req.(type) {
			case *fuse.GetattrRequest:
				req.Respond(&fuse.GetattrResponse{Attr: fuse.Attr{Mode: os.ModeDir | 0o700}})
			case *fuse.StatfsRequest:
				remote = true
				req.Respond(&fuse.StatfsResponse{})
			default:
				req.RespondError(fuse.Errno(unix.ENOSYS))
			}
		}
	}()
	_, err = newMount(t, dir).Mount()
	require.ErrorContains(t, err, "already mounted")
	unmount(t, func() error { return fuse.Unmount(dir) })
	require.False(t, <-asked)
	require.NoError(t, conn.Close())
}

// mountAtOnce mounts on all dirs at the same time and unmounts what it got.
func mountAtOnce(t *testing.T, dirs ...string) (mounted int) {
	var wg sync.WaitGroup
	mounts := make([]*mountlib.MountPoint, len(dirs))
	for i, dir := range dirs {
		mnt := newMount(t, dir)
		wg.Go(func() {
			if _, err := mnt.Mount(); err != nil {
				t.Logf("%s: %v", filepath.Base(dir), err)
				return
			}
			mounts[i] = mnt
		})
	}
	wg.Wait()
	mounts = slices.DeleteFunc(mounts, func(mnt *mountlib.MountPoint) bool { return mnt == nil })
	// If they lie on top of each other, each unmount takes away the top one,
	// so none may wait for its own end before all are unmounted.
	for _, mnt := range mounts {
		unmount(t, mnt.Unmount)
	}
	for _, mnt := range mounts {
		require.NoError(t, mnt.Wait())
	}
	return len(mounts)
}

func TestMountBelowOneFolderAtOnce(t *testing.T) {
	skipWithoutFUSE(t)
	for range 10 {
		above := t.TempDir()
		dirs := []string{filepath.Join(above, "a"), filepath.Join(above, "b"), filepath.Join(above, "c")}
		for _, dir := range dirs {
			require.NoError(t, os.Mkdir(dir, 0o700))
			deadMount(t, dir, "rclone")
		}
		require.Equal(t, len(dirs), mountAtOnce(t, dirs...))
	}
}

func TestMountAtOnePlaceAtOnce(t *testing.T) {
	skipWithoutFUSE(t)
	for range 10 {
		dir := t.TempDir()
		require.Equal(t, 1, mountAtOnce(t, dir, dir, dir, dir, dir, dir))
	}
}
