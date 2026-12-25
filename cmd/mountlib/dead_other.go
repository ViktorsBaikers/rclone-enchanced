//go:build !linux

package mountlib

// Only Linux tells a dead mount from one that hangs.
func removeDeadMounts(mountpoint string) error { return nil }
