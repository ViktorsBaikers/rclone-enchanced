//go:build linux

package mountlib

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moby/sys/mountinfo"
	"github.com/rclone/rclone/fs"
	"golang.org/x/sys/unix"
)

// deadTimeout is how long to wait for a mount to say that it is dead, one that
// hangs says nothing and is not dead, and for the lock of the folder above it.
const deadTimeout = 5 * time.Second

// topMount is the mount on top of a mount point. Until close its ID is not
// given to another mount.
type topMount struct {
	*mountinfo.Info
	fd       int
	children []string // mount points of the mounts in it
}

// openTopMount returns the mount on top of mountpoint, nil if there is none. It
// asks nothing of the server of the mount, which may hang.
func openTopMount(mountpoint string) *topMount {
	fd, err := unix.Open(mountpoint, unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil
	}
	m := &topMount{fd: fd}
	path, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
	fdinfo, infoErr := os.ReadFile(fmt.Sprintf("/proc/self/fdinfo/%d", fd))
	id := -1
	if err == nil && infoErr == nil {
		for line := range strings.Lines(string(fdinfo)) {
			if value, found := strings.CutPrefix(line, "mnt_id:"); found {
				if n, err := strconv.Atoi(strings.TrimSpace(value)); err == nil {
					id = n
				}
			}
		}
	}
	infos, _ := mountinfo.GetMounts(func(info *mountinfo.Info) (skip, stop bool) {
		return id < 0 || info.ID != id && info.Parent != id, false
	})
	for _, info := range infos {
		if info.ID != id {
			m.children = append(m.children, info.Mountpoint)
		} else if info.Mountpoint == path && info.Root == "/" {
			m.Info = info
		}
	}
	if m.Info == nil {
		m.close()
		return nil
	}
	return m
}

func (m *topMount) close() {
	_ = unix.Close(m.fd)
}

// isDead reports whether m is a mount of an rclone which is gone. The kernel
// answers for it then, so this is never true for a mount with a server.
func (m *topMount) isDead() bool {
	if m.FSType != "fuse.rclone" {
		return false
	}
	fd, err := unix.FcntlInt(uintptr(m.fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return false
	}
	answer := make(chan error, 1)
	go func() {
		// Not statfs: for that a living rclone asks its remote, and if that is
		// away this process could not even be killed before the answer comes.
		var stat unix.Statx_t
		err := unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_STATX_FORCE_SYNC, unix.STATX_INO, &stat)
		_ = unix.Close(fd)
		answer <- err
	}()
	select {
	case err := <-answer:
		return errors.Is(err, unix.ENOTCONN)
	case <-time.After(deadTimeout):
		return false
	}
}

// detach unmounts m also if it is in use.
func (m *topMount) detach() error {
	if m.FSType != "fuse.rclone" {
		return fmt.Errorf("not a mount of rclone but %s", m.FSType)
	}
	if len(m.children) != 0 {
		return fmt.Errorf("there are other mounts in it: %q", m.children)
	}
	err := unix.Unmount(m.Mountpoint, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
	if err == nil {
		return nil // as root
	}
	for _, name := range []string{"fusermount3", "fusermount"} {
		if _, lookErr := exec.LookPath(name); lookErr != nil {
			continue
		}
		output, err := exec.Command(name, "-u", "-z", "--", m.Mountpoint).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(output)))
		}
		return nil
	}
	return err
}

// lockFolder waits for the lock of the folder above mountpoint. With it one rclone
// after the other looks at what is mounted there and changes it.
func lockFolder(mountpoint string) (unlock func(), err error) {
	unlock = func() {}
	fd, err := unix.Open(mountpoint, unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		return unlock, err
	}
	path, err := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd))
	_ = unix.Close(fd)
	if err != nil {
		return unlock, err
	}
	folder, err := os.Open(filepath.Dir(path))
	if err != nil {
		return unlock, err
	}
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		err = unix.Flock(int(folder.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return func() { _ = folder.Close() }, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) || time.Since(start) > deadTimeout {
			_ = folder.Close()
			return unlock, fmt.Errorf("cannot lock the folder above: %w", err)
		}
	}
}

// removeDeadMounts unmounts what an rclone that crashed or was killed left at
// mountpoint. It leaves everything else as it is.
func removeDeadMounts(mountpoint string) error {
	for {
		removed, err := removeDeadMount(mountpoint)
		if err != nil {
			return fmt.Errorf("cannot unmount the dead mount of an earlier rclone at %s: %w", mountpoint, err)
		}
		if !removed {
			return nil
		}
	}
}

func removeDeadMount(mountpoint string) (removed bool, err error) {
	dead := openTopMount(mountpoint)
	if dead == nil {
		return false, nil
	}
	defer dead.close()
	if !dead.isDead() {
		return false, nil
	}
	// Another rclone that starts now must not lose its new mount to this one
	unlock, err := lockFolder(dead.Mountpoint)
	if err != nil {
		return false, err
	}
	defer unlock()
	now := openTopMount(mountpoint)
	if now == nil {
		return false, nil
	}
	defer now.close()
	if now.ID != dead.ID {
		return false, nil
	}
	if err := now.detach(); err != nil {
		return false, err
	}
	fs.Logf(mountpoint, "Unmounted the dead mount of an earlier rclone (%s)", dead.Source)
	return true, nil
}

// mountID identifies the mount at mountpoint as long as it is there.
func mountID(mountpoint string) int {
	m := openTopMount(mountpoint)
	if m == nil {
		return -1
	}
	defer m.close()
	return m.ID
}

// isMounted reports whether the mount with the ID is still at mountpoint. If its
// server has ended, another mount may have the ID by now, but that is not dead.
func isMounted(mountpoint string, id int, ended bool) bool {
	m := openTopMount(mountpoint)
	if m == nil {
		return false
	}
	defer m.close()
	return m.ID == id && strings.Contains(m.FSType, "rclone") && (!ended || m.isDead())
}

// detachMount unmounts the mount with the ID also if it is in use.
func detachMount(mountpoint string, id int) error {
	m := openTopMount(mountpoint)
	if m == nil {
		return errors.New("not mounted any more")
	}
	defer m.close()
	if m.ID != id {
		return errors.New("another mount is there")
	}
	return m.detach()
}
