package teldrive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// b4LogCapture records every rclone log record for assertion.
type b4LogCapture struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *b4LogCapture) Enabled(context.Context, slog.Level) bool { return true }

func (h *b4LogCapture) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *b4LogCapture) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *b4LogCapture) WithGroup(string) slog.Handler { return h }

func (h *b4LogCapture) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	messages := make([]string, 0, len(h.records))
	for _, r := range h.records {
		messages = append(messages, r.Message)
	}
	return messages
}

// TestMoveTypeMismatchLogHidesPath proves the two type-mismatch debug lines
// name the rejected Go type and never the remote-relative path.
func TestMoveTypeMismatchLogHidesPath(t *testing.T) {
	o := newUploadTestObject(t, func(http.ResponseWriter, *http.Request) {
		t.Error("type mismatch contacted the server")
	})

	sink := &b4LogCapture{}
	fs.SetLogger(sink)
	cfg := fs.GetConfig(context.Background())
	oldLevel := cfg.LogLevel
	cfg.LogLevel = fs.LogLevelDebug
	t.Cleanup(func() { fs.GetConfig(context.Background()).LogLevel = oldLevel })

	const planted = "planted-name"
	foreign := mockobject.New("dir/" + planted + ".mkv")
	_, err := o.fs.Move(context.Background(), foreign, "dst.mkv")
	require.ErrorIs(t, err, fs.ErrorCantMove)

	srcFs, err := mockfs.NewFs(context.Background(), "mock", "dir/"+planted, nil)
	require.NoError(t, err)
	err = o.fs.DirMove(context.Background(), srcFs, "dir/"+planted, "dst")
	require.ErrorIs(t, err, fs.ErrorCantDirMove)

	messages := sink.messages()
	joined := strings.Join(messages, "\n")
	assert.Contains(t, joined, "Can't move - not same remote type")
	assert.Contains(t, joined, "Can't move directory - not same remote type")
	assert.Contains(t, joined, "mockobject.Object")
	assert.Contains(t, joined, "mockfs.Fs")
	assert.NotContains(t, joined, planted)
}

// TestUploadAndOpenLogsHideNames proves the upload and Open stage lines carry
// ids, sizes, ranges and status but never a name, path or credential.
func TestUploadAndOpenLogsHideNames(t *testing.T) {
	const (
		apiKey = "api-key-planted"
		bearer = "Bearer token-planted"
		remote = "secret-dir/secret-name.mkv"
	)
	data := bytes.Repeat([]byte{'x'}, tdhash.BlockSize+4)
	parts := [][]byte{data[:tdhash.BlockSize], data[tdhash.BlockSize:]}
	part1Attempts := 0
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && (r.URL.Path == "/api/v1/uploads" || r.URL.Path == "/api/v1/files"):
			_, _ = io.WriteString(w, `{"items":[]}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/folders":
			_, _ = io.WriteString(w, `{"id":"dir-id","name":"secret-dir","type":"folder"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads":
			_, _ = fmt.Fprintf(w, `{"id":"upload","name":"secret-name.mkv","partSize":%d,"expectedSize":%d,"modTime":"2026-01-01T00:00:00Z","encryption":false,"conflictPolicy":"replace","state":"open","expiresAt":"2036-01-01T00:00:00Z","createdAt":"2026-01-01T00:00:00Z","requiresCompletionManifest":true}`, tdhash.BlockSize, len(data))
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/v1/uploads/upload/parts/"):
			partNo, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/api/v1/uploads/upload/parts/"))
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, r.Body)
			if partNo == 1 {
				part1Attempts++
				if part1Attempts == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
			}
			part := parts[partNo-1]
			_, _ = fmt.Fprintf(w, `{"uploadId":"upload","partNo":%d,"state":"stored","plainSize":%d,"checksum":%q}`, partNo, len(part), tdhash.SumString(part))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/upload/complete":
			var manifest api.UploadCompleteRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&manifest))
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "file-id", "size": manifest.Size, "hash": manifest.Hash})
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	o.remote = remote
	o.fs.opt.APIKey = apiKey
	o.fs.srv.SetHeader(apiKeyHeaderName, apiKey).SetHeader("Authorization", bearer)
	require.NotContains(t, o.fs.String(), "secret")

	sink := &b4LogCapture{}
	fs.SetLogger(sink)
	cfg := fs.GetConfig(context.Background())
	oldLevel := cfg.LogLevel
	cfg.LogLevel = fs.LogLevelDebug
	t.Cleanup(func() { fs.GetConfig(context.Background()).LogLevel = oldLevel })

	ctx := context.Background()
	src := object.NewStaticObjectInfo(remote, time.Now(), int64(len(data)), true, nil, nil)
	require.NoError(t, o.Update(ctx, bytes.NewReader(data), src))
	assert.Equal(t, 2, part1Attempts)

	var ifRanges []string
	opened := newVersionedObject(t, "h1", []versionedReply{{etag: `"h1"`, status: http.StatusPartialContent}}, &ifRanges)
	opened.remote, opened.name = remote, "secret-name.mkv"
	opened.fs.srv.SetHeader(apiKeyHeaderName, apiKey).SetHeader("Authorization", bearer)
	in, err := opened.Open(ctx, &fs.RangeOption{Start: 3, End: 6})
	require.NoError(t, err)
	got, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	assert.Equal(t, "3456", string(got))

	sink.mu.Lock()
	var lines []string
	for _, r := range sink.records {
		line := r.Message
		r.Attrs(func(a slog.Attr) bool {
			line += " " + a.String()
			return true
		})
		lines = append(lines, line)
	}
	sink.mu.Unlock()
	joined := strings.Join(lines, "\n")
	for _, stage := range []string{"upload session created", "upload part 1", "upload part 2", "upload complete", "upload finished", "open range"} {
		assert.Contains(t, joined, stage)
	}
	for _, secret := range []string{"secret-name", "secret-dir", apiKey, "token-planted"} {
		assert.NotContains(t, joined, secret)
	}
	t.Log(joined)
}
