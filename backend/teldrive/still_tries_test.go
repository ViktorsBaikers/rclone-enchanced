package teldrive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A read goes on waiting for a TelDrive that works, unless it has refused the read.
func TestStillTries(t *testing.T) {
	var answer atomic.Pointer[http.HandlerFunc]
	me := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"userId":1}`) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/me" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		(*answer.Load())(w, r)
	}))
	defer server.Close()
	answer.Store(&me)
	made, err := NewFs(t.Context(), "still-tries", "", configmap.Simple{"api_host": server.URL, "api_key": "fixture-key"})
	require.NoError(t, err)
	refusal := func(status int, code string) error {
		return fmt.Errorf("failed to open: %w", &apiError{StatusCode: status, Code: code})
	}
	for name, test := range map[string]struct {
		answer http.HandlerFunc
		err    error
		want   bool
	}{
		"no error":                {me, nil, true},
		"timeout":                 {me, errors.New("i/o timeout"), true},
		"cut off":                 {me, io.ErrUnexpectedEOF, true},
		"Telegram says Timeout":   {me, refusal(502, "telegram_part_unavailable"), true},
		"TelDrive cannot read it": {me, refusal(502, "telegram_read_failed"), false},
		"content is lost":         {me, refusal(410, "content_unavailable"), false},
		"proxy without TelDrive":  {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(502) }, nil, false},
		"page of a proxy":         {func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "{}") }, nil, false},
		"no answer":               {func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			answer.Store(&test.answer)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			assert.Equal(t, test.want, made.(*Fs).StillTries(ctx, test.err))
		})
	}
}
