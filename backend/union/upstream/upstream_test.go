package upstream

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Readers that find the usage cache expired start one refresh between them.
func TestUpdateUsageRefreshesOnce(t *testing.T) {
	root, err := mockfs.NewFs(context.Background(), "mock", "", nil)
	require.NoError(t, err)
	var calls atomic.Int32
	var failing atomic.Bool
	entered, release := make(chan struct{}, 100), make(chan struct{})
	root.Features().About = func(context.Context) (*fs.Usage, error) {
		if calls.Add(1) > 1 {
			entered <- struct{}{}
			<-release
		}
		if failing.Load() {
			return nil, errors.New("synthetic failure")
		}
		return &fs.Usage{}, nil
	}
	f := &Fs{RootFs: root}
	require.NoError(t, f.updateUsage())
	refresh := func() {
		before := calls.Load()
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() { assert.NoError(t, f.updateUsage()) })
		}
		wg.Wait()
		<-entered
		assert.Equal(t, before+1, calls.Load())
		release <- struct{}{}
		for f.cacheUpdate.Load() {
			runtime.Gosched()
		}
	}
	refresh()
	failing.Store(true)
	refresh()
	refresh()
}
