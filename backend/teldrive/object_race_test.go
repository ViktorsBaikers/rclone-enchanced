package teldrive

import (
	"context"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
)

// The event stream refreshes an object while the mount asks for its size.
func TestObjectIsReadWhileItIsRefreshed(t *testing.T) {
	o := &Object{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 1000 {
			o.applyFileInfo(&api.FileInfo{Size: int64(i), ModTime: time.Unix(int64(i), 0)})
		}
	}()
	for range 1000 {
		_, _, _ = o.Size(), o.ModTime(context.Background()), o.MimeType(context.Background())
	}
	<-done
}
