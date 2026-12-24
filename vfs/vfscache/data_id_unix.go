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
