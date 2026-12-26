package vfscache

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Something can look at an item that a deleted folder left just when a file takes
// the name of the folder. The item still has to go.
func TestMakeRoomOfBusyItem(t *testing.T) {
	c := newBusyItemCache(t)
	for i := range 200 {
		name := fmt.Sprintf("name%d", i)
		changed := writeItem(t, c, "changed")
		left := writeItem(t, c, name+"/left")
		left.mu.Lock()
		left.info.Dirty = false
		left.mu.Unlock()
		stop := make(chan struct{})
		var asking sync.WaitGroup
		for range 2 {
			asking.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
						left.IsDirty()
					}
				}
			})
		}
		if i%2 == 0 {
			assert.NoError(t, c.Rename("changed", name, nil))
			assert.Same(t, changed, c.DirtyItem(name))
		} else {
			assert.Same(t, writeItem(t, c, name), c.DirtyItem(name))
		}
		close(stop)
		asking.Wait()
		require.False(t, t.Failed(), "round %d", i)
		assert.False(t, c.has(name+"/left"))
	}
}

// The unsent changes of an item in the way stay.
func TestMakeRoomKeepsChanges(t *testing.T) {
	c := newBusyItemCache(t)
	changed, inTheWay := writeItem(t, c, "changed"), writeItem(t, c, "name/changed")
	require.Error(t, c.Rename("changed", "name", nil))
	assert.Same(t, changed, c.DirtyItem("changed"))
	assert.Same(t, inTheWay, c.DirtyItem("name/changed"))
	assert.FileExists(t, c.toOSPath("name/changed"))
}
