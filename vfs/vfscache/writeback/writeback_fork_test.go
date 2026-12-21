package writeback

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/accounting"
	"github.com/stretchr/testify/require"
)

type countingPut struct {
	mu    sync.Mutex
	calls int
	fail  int // number of leading calls that fail
	err   error
}

func (p *countingPut) put(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.calls <= p.fail {
		return p.err
	}
	return nil
}

func (p *countingPut) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func finished(wb *WriteBack, id Handle) bool {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return wb.lookup[id] == nil
}

// Without guarded upload a fatal error is retried with backoff, as upstream.
func TestWriteBackFatalRetriedWhenUnguarded(t *testing.T) {
	wb, cancel := newTestWriteBack(t)
	defer cancel()
	p := &countingPut{fail: 1, err: accounting.ErrorMaxTransferLimitReachedFatal}
	id := wb.Add(0, "fatal", 4, true, p.put)
	require.Eventually(t, func() bool { return finished(wb, id) }, 5*time.Second, time.Millisecond)
	require.Equal(t, 2, p.count())
}

// A terminally stopped item is queued again by a later modifying Add.
func TestWriteBackTerminalRequeuedOnAdd(t *testing.T) {
	wb, cancel := newTestWriteBack(t)
	wb.SetTerminalStops(true)
	defer cancel()
	p := &countingPut{fail: 1, err: accounting.ErrorMaxTransferLimitReachedFatal}
	id := wb.Add(0, "terminal", 4, true, p.put)
	require.Eventually(t, func() bool {
		wb.mu.Lock()
		defer wb.mu.Unlock()
		item := wb.lookup[id]
		return item != nil && item.tries == 1 && !item.uploading && !item.onHeap
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, 1, p.count())
	require.Equal(t, id, wb.Add(id, "terminal", 4, true, p.put))
	require.Eventually(t, func() bool { return finished(wb, id) }, 5*time.Second, time.Millisecond)
	require.Equal(t, 2, p.count())
}

// A terminally stopped item is queued again by a Rename.
func TestWriteBackTerminalRequeuedOnRename(t *testing.T) {
	wb, cancel := newTestWriteBack(t)
	wb.SetTerminalStops(true)
	defer cancel()
	p := &countingPut{fail: 1, err: accounting.ErrorMaxTransferLimitReachedFatal}
	id := wb.Add(0, "terminal", 4, true, p.put)
	require.Eventually(t, func() bool {
		wb.mu.Lock()
		defer wb.mu.Unlock()
		item := wb.lookup[id]
		return item != nil && item.tries == 1 && !item.uploading && !item.onHeap
	}, 5*time.Second, time.Millisecond)
	wb.Rename(id, "renamed")
	require.Eventually(t, func() bool { return finished(wb, id) }, 5*time.Second, time.Millisecond)
	require.Equal(t, 2, p.count())
}

// An item-level cancellation (as Item.rename's storeCancel) that ends the
// upload before Rename reaches the queue must not strand the item: the
// renamed item is uploaded, with and without terminal stops.
func TestWriteBackRenameAfterItemCancelUploads(t *testing.T) {
	for _, stops := range []bool{false, true} {
		wb, cancel := newTestWriteBack(t)
		wb.SetTerminalStops(stops)

		var mu sync.Mutex
		var itemCancel context.CancelFunc
		started, returned := make(chan struct{}), make(chan struct{})
		calls := 0
		id := wb.Add(0, "old", 4, true, func(ctx context.Context) error {
			mu.Lock()
			calls++
			n := calls
			ctx, itemCancel = context.WithCancel(ctx)
			mu.Unlock()
			if n > 1 {
				return nil
			}
			close(started)
			<-ctx.Done()
			defer close(returned)
			return ctx.Err()
		})
		<-started
		mu.Lock()
		itemCancel()
		mu.Unlock()
		<-returned
		require.Eventually(t, func() bool {
			wb.mu.Lock()
			defer wb.mu.Unlock()
			return !wb.lookup[id].uploading
		}, 5*time.Second, time.Millisecond)
		wb.Rename(id, "new")
		require.Eventually(t, func() bool { return finished(wb, id) }, 5*time.Second, time.Millisecond, "stops=%v", stops)
		mu.Lock()
		require.Equal(t, 2, calls)
		mu.Unlock()
		cancel()
	}
}
