package teldrive

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/fserrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A part whose reader cannot start again fails at once and does not wait for
// a Retry-After first.
func TestPartWithoutSeekDoesNotWait(t *testing.T) {
	puts := 0
	o := newUploadTestObject(t, func(w http.ResponseWriter, _ *http.Request) {
		puts++
		w.Header().Set("Retry-After", "20")
		apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
	})
	start := time.Now()
	_, err := o.putUploadPart(context.Background(), &uploadInfo{uploadID: "upload"}, 1, io.MultiReader(strings.NewReader("x")), 1)
	require.Error(t, err)
	assert.True(t, fserrors.IsRetryError(err))
	assert.Less(t, time.Since(start), 10*time.Second)
	assert.Equal(t, 1, puts)
}
