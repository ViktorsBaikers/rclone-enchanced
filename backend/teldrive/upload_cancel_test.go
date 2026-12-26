package teldrive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The server finishes a completion which it is working on, also for a client
// that is gone. The upload is canceled for a rename, which moves the file only
// if it is there by then.
func TestCancelWaitsForCompletion(t *testing.T) {
	for _, test := range []struct {
		name string
		work time.Duration
		ok   bool
	}{
		{"finishes", 300 * time.Millisecond, true},
		{"hangs", time.Minute, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
				var manifest api.UploadCompleteRequest
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&manifest))
				_, _ = io.Copy(io.Discard, r.Body)
				cancel()
				if !test.ok {
					<-r.Context().Done()
					return
				}
				time.Sleep(test.work)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "file", "size": manifest.Size, "hash": manifest.Hash})
			})
			info := &uploadInfo{uploadID: "upload", expectedSize: 0, chunkSize: 16 << 20, source: object.NewStaticObjectInfo("file.txt", time.Now(), 0, true, nil, nil)}
			start := time.Now()
			file, err := o.completeUpload(ctx, info)
			assert.Less(t, time.Since(start), completeGrace+5*time.Second)
			if test.ok {
				require.NoError(t, err)
				assert.Equal(t, "file", file.Id)
				assert.Same(t, o, (&objectChunkWriter{o: o, uploadInfo: info}).StoredObject())
				assert.Equal(t, "file", o.id)
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}
