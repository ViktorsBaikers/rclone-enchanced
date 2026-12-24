//go:build unix

package vfscache

import (
	"fmt"
	"os"
	"syscall"
)

// dataID identifies the file at osPath whatever name it gets.
func dataID(osPath string) (string, error) {
	fi, err := os.Stat(osPath)
	if os.IsNotExist(err) {
		return noData, nil
	} else if err != nil {
		return "", err
	}
	return fmt.Sprint(fi.Sys().(*syscall.Stat_t).Ino), nil
}
