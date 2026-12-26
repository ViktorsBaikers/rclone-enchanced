package downloaders

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

// In the pause before a retry there is no downloader which could end the waiter.
func TestCancelBeforeRetry(t *testing.T) {
	src := &failingOpenObject{
		Object:   mockobject.New("f").WithContent(make([]byte, mib), mockobject.SeekModeNone),
		failures: 100, err: errors.New("source down"),
	}
	opt := vfscommon.Opt
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dls := New(ctx, &testItem{t: t, size: mib}, &opt, "f", src)
	ended := download(dls, ranges.Range{Size: 10})
	require.Eventually(t, func() bool {
		dls.mu.Lock()
		defer dls.mu.Unlock()
		if dls.retryTimer == nil {
			return false
		}
		cancel()
		return true
	}, 10*time.Second, time.Millisecond)
	require.ErrorIs(t, waitFor(t, ended, 5*time.Second, "the waiter"), context.Canceled)
}
