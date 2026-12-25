//go:build linux

package mount

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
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
		require.NoError(t, mnt.Unmount())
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
		require.NoError(t, mnt.Unmount())
		require.NoError(t, mnt.Wait())
	})
	t.Run("folder with files", func(t *testing.T) {
		dir := t.TempDir()
		deadMount(t, dir, "rclone")
		require.NoError(t, fuse.Unmount(dir))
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
	require.NoError(t, next.Unmount())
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
				req.RespondError(fuse.ENOSYS)
			}
		}
	}()
	_, err = newMount(t, dir).Mount()
	require.ErrorContains(t, err, "already mounted")
	require.NoError(t, fuse.Unmount(dir))
	require.False(t, <-asked)
	require.NoError(t, conn.Close())
}

func TestMountSeveralAtOnce(t *testing.T) {
	skipWithoutFUSE(t)
	start := func(dirs ...string) (mounted []*mountlib.MountPoint) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		for _, dir := range dirs {
			mnt := newMount(t, dir)
			wg.Go(func() {
				if _, err := mnt.Mount(); err == nil {
					mu.Lock()
					mounted = append(mounted, mnt)
					mu.Unlock()
				} else {
					t.Logf("%s: %v", filepath.Base(dir), err)
				}
			})
		}
		wg.Wait()
		return mounted
	}
	end := func(mounted []*mountlib.MountPoint) {
		for _, mnt := range mounted {
			require.NoError(t, mnt.Unmount())
			require.NoError(t, mnt.Wait())
		}
	}
	for range 10 {
		above := t.TempDir()
		dirs := []string{filepath.Join(above, "a"), filepath.Join(above, "b"), filepath.Join(above, "c")}
		for _, dir := range dirs {
			require.NoError(t, os.Mkdir(dir, 0o700))
			deadMount(t, dir, "rclone")
		}
		mounted := start(dirs...)
		end(mounted)
		require.Len(t, mounted, len(dirs), "below one folder")

		dir := t.TempDir()
		mounted = start(dir, dir, dir, dir, dir, dir)
		end(mounted)
		require.Len(t, mounted, 1, "at one place")
	}
}
