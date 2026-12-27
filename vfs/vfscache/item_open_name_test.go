package vfscache

import (
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The name of a file changes while an open fails. This needs -race.
func TestOpenFailsDuringRename(t *testing.T) {
	_, c := newItemTestCache(t)
	names := [2]string{"x/film", "y/film"}
	for _, dir := range []string{"x", "y"} {
		require.NoError(t, os.WriteFile(c.toOSPath(dir), nil, 0o600)) // in the way
	}
	item := c.Item(names[0])
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 200 {
			assert.NoError(t, c.Rename(names[i%2], names[1-i%2], nil))
		}
	})
	for range 200 {
		assert.Error(t, item.Open(nil))
	}
	wg.Wait()
}
