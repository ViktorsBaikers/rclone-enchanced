package teldrive

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/rclone/rclone/fs"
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
			rc, err := o.Open(context.Background(), options...)
			if test.hasRange {
				assert.Equal(t, fmt.Sprintf("bytes=%d-%d", test.start, test.end), gotRange)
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
