package vfscache

import (
	"context"
	"fmt"

	"github.com/rclone/rclone/fs"
)

type reloadRetryKey struct{}

// lookupFailed handles a dirty item whose destination lookup failed at
// reload. A fully cached item proceeds to upload as upstream does. Otherwise
// the missing ranges cannot be filled, so the item stays dirty and listed
// and the reload is retried through the write-back queue with its backoff.
func (item *Item) lookupFailed(ctx context.Context, lookupErr error) (proceed bool, err error) {
	if ctx.Value(reloadRetryKey{}) != nil {
		return false, lookupErr
	}
	item.mu.Lock()
	present := item._present()
	item.lookupPending = !present
	item.mu.Unlock()
	if present && !fs.IsUploadAdmissionError(lookupErr) {
		fs.Errorf(item.name, "vfs cache: destination lookup failed, uploading cached file: %v", lookupErr)
		return true, nil
	}
	fs.Errorf(item.name, "vfs cache: destination lookup failed, retrying before upload: %v", lookupErr)
	size, err := item._getSize()
	if err != nil {
		return false, fmt.Errorf("reload: failed to read size: %w", err)
	}
	if err = item.c.AddVirtual(item.name, size, false); err != nil {
		return false, fmt.Errorf("reload: failed to add virtual dir entry: %w", err)
	}
	// A separate handle: the real upload is queued under item.writeBackID once the lookup succeeds.
	item.c.writeback.Add(0, item.name, size, true, func(ctx context.Context) error {
		if !item.IsDirty() {
			return nil
		}
		return item.reload(context.WithValue(ctx, reloadRetryKey{}, true))
	})
	return false, nil
}
