package local

import (
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// showsEveryChange reports whether each change of the open file fd from now on
// gives it another ctime than info has.
func showsEveryChange(fd *os.File, info os.FileInfo) bool {
	// ctime has the resolution of a clock tick. A ctime in the future comes
	// from another clock, which could show this one again.
	if time.Since(readTime(cTime, info)) < time.Second {
		return false
	}
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(fd.Fd()), &stat); err != nil {
		return false
	}
	switch stat.Type {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC:
	default: // the ctime of network, FUSE, overlay and memory file systems proves less
		return false
	}
	// A page that is mapped already can be written without a new ctime. The
	// kernel gives no read lease while a writer or such a mapping exists, nor
	// for the file of another user. A writer that opens the file now makes it
	// send SIGIO, which ends a program that has no handler for it: SIGURG does not.
	if _, err := unix.FcntlInt(fd.Fd(), unix.F_SETSIG, int(unix.SIGURG)); err != nil {
		return false
	}
	if _, err := unix.FcntlInt(fd.Fd(), unix.F_SETLEASE, unix.F_RDLCK); err != nil {
		return false
	}
	_, err := unix.FcntlInt(fd.Fd(), unix.F_SETLEASE, unix.F_UNLCK)
	return err == nil
}
