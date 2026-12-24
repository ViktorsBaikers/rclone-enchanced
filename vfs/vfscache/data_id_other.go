//go:build !unix && !windows

package vfscache

import "os"

// dataID tells here only whether there is a file at osPath.
func dataID(osPath string) (string, error) {
	if _, err := os.Stat(osPath); os.IsNotExist(err) {
		return noData, nil
	} else if err != nil {
		return "", err
	}
	return "some", nil
}
