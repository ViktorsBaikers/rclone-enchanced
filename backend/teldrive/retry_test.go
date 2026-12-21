package teldrive

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/rclone/rclone/lib/pacer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShouldRetryHonoursRetryAfter(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name       string
		ctx        context.Context
		status     int
		header     string
		retry      bool
		retryAfter time.Duration
		hasAfter   bool
	}{
		{"429 seconds", context.Background(), 429, "7", true, 7 * time.Second, true},
		{"503 http date", context.Background(), 503, time.Now().Add(5 * time.Second).UTC().Format(http.TimeFormat), true, 5 * time.Second, true},
		{"429 capped", context.Background(), 429, "3600", true, retryAfterCap, true},
		{"429 junk", context.Background(), 429, "junk", true, 0, false},
		{"500 ignores header", context.Background(), 500, "7", true, 0, false},
		{"cancelled", cancelled, 429, "7", false, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{StatusCode: tc.status, Header: http.Header{"Retry-After": {tc.header}}}
			retry, err := shouldRetry(tc.ctx, resp, errors.New("http error"))
			assert.Equal(t, tc.retry, retry)
			after, ok := pacer.IsRetryAfter(err)
			require.Equal(t, tc.hasAfter, ok)
			if tc.status == 503 {
				assert.InDelta(t, tc.retryAfter, after, float64(1500*time.Millisecond))
			} else {
				assert.Equal(t, tc.retryAfter, after)
			}
		})
	}
}
