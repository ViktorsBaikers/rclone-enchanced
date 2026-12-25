//go:build !linux

package mountlib

import "errors"

// Only Linux tells a dead mount from one that hangs.
func removeDeadMounts(mountpoint string) error { return nil }

func mountID(mountpoint string) int { return 0 }

func isMounted(mountpoint string, id int, ended bool) bool { return true }

func detachMount(mountpoint string, id int) error {
	return errors.New("a lazy unmount is not supported here")
}

func lockFolder(mountpoint string) (unlock func(), err error) { return func() {}, nil }
