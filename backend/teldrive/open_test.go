package teldrive

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAlignChunkSizeLeavesTelegramHeadroom(t *testing.T) {
	assert.Equal(t, maxChunkSize, alignChunkSize(maxChunkSize*3))
	assert.Less(t, int64(maxChunkSize), int64(2000*fs.Mebi))
}

func TestObjectOpenValidatesRangeResponse(t *testing.T) {
	const size = 10
	tests := []struct {
		name             string
		hasRange         bool
		seek             int64
		start            int64
		end              int64
		status           int
		contentRange     string
		contentLength    string
		body             string
		wantErr          bool
		wantRangeIgnored bool
	}{
		{
			name: "valid partial", hasRange: true, start: 3, end: 6,
			status: http.StatusPartialContent, contentRange: "bytes 3-6/10", contentLength: "4", body: "defg",
		},
		{
			name: "valid full", status: http.StatusOK, contentLength: "10", body: "0123456789",
		},
		{
			name: "full body response to partial request", hasRange: true, start: 3, end: 6,
			status: http.StatusOK, contentLength: "10", body: "0123456789",
			wantErr: true, wantRangeIgnored: true,
		},
		{
			name: "wrong start", hasRange: true, start: 3, end: 6,
			status: http.StatusPartialContent, contentRange: "bytes 2-6/10", contentLength: "5", body: "cdefg",
			wantErr: true,
		},
		{
			name: "wrong end", hasRange: true, start: 3, end: 6,
			status: http.StatusPartialContent, contentRange: "bytes 3-5/10", contentLength: "3", body: "def",
			wantErr: true,
		},
		{
			name: "wrong total", hasRange: true, start: 3, end: 6,
			status: http.StatusPartialContent, contentRange: "bytes 3-6/11", contentLength: "4", body: "defg",
			wantErr: true,
		},
		{
			name: "missing content range", hasRange: true, start: 3, end: 6,
			status: http.StatusPartialContent, contentLength: "4", body: "defg",
			wantErr: true,
		},
		{
			name: "content length mismatch", hasRange: true, start: 3, end: 6,
			status: http.StatusPartialContent, contentRange: "bytes 3-6/10", contentLength: "5", body: "defg",
			wantErr: true,
		},
		{
			name: "open-ended seek", seek: 4,
			status: http.StatusPartialContent, contentRange: "bytes 4-9/10", contentLength: "6", body: "456789",
		},
		{
			name: "range not satisfiable", hasRange: true, start: 3, end: 6,
			status:  http.StatusRequestedRangeNotSatisfiable,
			body:    `{"error":{"code":"range_not_satisfiable","message":"range invalid"}}`,
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var gotRange string
			o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
				gotRange = r.Header.Get("Range")
				if test.contentRange != "" {
					w.Header().Set("Content-Range", test.contentRange)
				}
				if test.contentLength != "" {
					w.Header().Set("Content-Length", test.contentLength)
				}
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			})
			o.id = "file-id"
			o.size = size
			options := []fs.OpenOption{}
			if test.hasRange {
				options = append(options, &fs.RangeOption{Start: test.start, End: test.end})
			}
			if test.seek > 0 {
				options = append(options, &fs.SeekOption{Offset: test.seek})
			}
			rc, err := o.Open(context.Background(), options...)
			if test.hasRange {
				assert.Equal(t, fmt.Sprintf("bytes=%d-%d", test.start, test.end), gotRange)
			}
			if test.seek > 0 {
				// FixRangeOption bounds a seek to the known object size.
				assert.Equal(t, fmt.Sprintf("bytes=%d-%d", test.seek, size-1), gotRange)
			}
			if test.wantErr {
				require.Error(t, err)
				if test.wantRangeIgnored {
					assert.ErrorIs(t, err, fs.ErrorRangeIgnored)
				}
				if rc != nil {
					_ = rc.Close()
				}
				return
			}
			require.NoError(t, err)
			defer func() { assert.NoError(t, rc.Close()) }()
			got, err := io.ReadAll(rc)
			require.NoError(t, err)
			assert.Equal(t, test.body, string(got))
		})
	}
}

func TestOpenRejectsPartialResponseWithoutContentRange(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		contentRange string
		body         string
	}{
		{name: "partial without content range", status: http.StatusPartialContent, body: "defg"},
		{name: "foreign range", status: http.StatusPartialContent, contentRange: "bytes 0-3/10", body: "abcd"},
		{name: "full body to range request", status: http.StatusOK, body: "0123456789"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
				if test.contentRange != "" {
					w.Header().Set("Content-Range", test.contentRange)
				}
				w.Header().Set("Content-Length", fmt.Sprint(len(test.body)))
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			})
			o.id = "file-id"
			o.size = 10
			rc, err := o.Open(context.Background(), &fs.RangeOption{Start: 3, End: 6})
			require.Error(t, err)
			assert.Nil(t, rc)
		})
	}
}

func TestOpenUsesNamedContentPath(t *testing.T) {
	var gotPath string
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.EscapedPath()
		w.Header().Set("Content-Length", "4")
		_, _ = io.WriteString(w, "data")
	})
	o.id = "file-id"
	o.name = "my movie #1.mkv"
	o.size = 4
	rc, err := o.Open(context.Background())
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "/api/v1/files/file-id/content/my%20movie%20%231.mkv", gotPath)
}

func TestPageSizeAcceptsUpTo2000(t *testing.T) {
	for _, valid := range []int64{1, 200, 2000} {
		assert.NoError(t, checkPageSize(valid), valid)
	}
	for _, invalid := range []int64{0, 2001} {
		assert.Error(t, checkPageSize(invalid), invalid)
	}
	_, err := NewFs(context.Background(), "test", "", configmap.Simple{"api_host": "http://127.0.0.1:1", "page_size": "2001"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "page_size")
}

// legacyContentPath maps the named content route onto the legacy one the
// fixtures route on; the server serves both.
func legacyContentPath(p string) string {
	if before, _, ok := strings.Cut(p, "/content/"); ok {
		return before + "/content"
	}
	return p
}
