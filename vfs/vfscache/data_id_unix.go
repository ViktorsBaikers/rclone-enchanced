//go:build unix

package vfscache

import (
	"fmt"
	"os"
	"syscall"
)

// dataID identifies the file at osPath whatever name it gets. A copy of the file
// has another number, but the same size and time.
func dataID(osPath string) (string, error) {
	fi, err := os.Stat(osPath)
	if os.IsNotExist(err) {
		return noData, nil
	} else if err != nil {
		return "", err
	}
	return fmt.Sprint(fi.Sys().(*syscall.Stat_t).Ino, fi.Size(), fi.ModTime().UnixNano()), nil
}

// sizeOnDisk returns what the file takes on the disk, which is less than its
// size if it has holes.
func sizeOnDisk(fi os.FileInfo) int64 {
	return min(fi.Size(), int64(fi.Sys().(*syscall.Stat_t).Blocks)*512) //nolint:unconvert // not int64 everywhere
}
