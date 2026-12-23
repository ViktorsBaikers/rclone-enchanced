package teldrive

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/rest"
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
		unknownSize      bool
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
			// Production always knows the size, so FixRangeOption closes the
			// range; an unknown size leaves the literal bytes=N- for the validator.
			name: "literal open-ended range", hasRange: true, start: 4, end: -1, unknownSize: true,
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
			if test.unknownSize {
				o.size = -1
			}
			options := []fs.OpenOption{}
			if test.hasRange {
				options = append(options, &fs.RangeOption{Start: test.start, End: test.end})
			}
			if test.seek > 0 {
				options = append(options, &fs.SeekOption{Offset: test.seek})
			}
			rc, err := o.Open(context.Background(), options...)
			if test.hasRange && test.end >= 0 {
				assert.Equal(t, fmt.Sprintf("bytes=%d-%d", test.start, test.end), gotRange)
			}
			if test.hasRange && test.end < 0 {
				assert.Equal(t, fmt.Sprintf("bytes=%d-", test.start), gotRange)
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
	for name, want := range map[string]string{
		"my movie #1/50%?.mkv": "/api/v1/files/file-id/content/my%20movie%20%231%2F50%25%3F.mkv",
		".":                    "/api/v1/files/file-id/content",
		"..":                   "/api/v1/files/file-id/content",
	} {
		o.name = name
		o.size = 4
		rc, err := o.Open(context.Background())
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		assert.Equal(t, want, gotPath, name)
	}
}

func TestPageSizeClampsToServerMaximum(t *testing.T) {
	for _, test := range []struct{ configured, want string }{
		{"", "2000"}, {"2000", "2000"}, {"2001", "2000"}, {"5000", "2000"}, {"500", "500"},
	} {
		t.Run(test.configured, func(t *testing.T) {
			var gotLimit string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v1/me":
					_, _ = io.WriteString(w, `{"userId":1}`)
				case "/api/v1/files":
					gotLimit = r.URL.Query().Get("limit")
					_, _ = io.WriteString(w, `{"files":[]}`)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(server.Close)
			config := configmap.Simple{"api_host": server.URL, "api_key": "test"}
			if test.configured != "" {
				config.Set("page_size", test.configured)
			}
			info, err := fs.Find("teldrive")
			require.NoError(t, err)
			f, err := NewFs(context.Background(), "test", "", fs.ConfigMap("", info.Options, "test", config))
			require.NoError(t, err)
			_, err = f.List(context.Background(), "")
			require.NoError(t, err)
			assert.Equal(t, test.want, gotLimit)
		})
	}
}

// legacyContentPath maps the named content route onto the legacy one the
// fixtures route on; the server serves both.
func legacyContentPath(p string) string {
	if before, _, ok := strings.Cut(p, "/content/"); ok {
		return before + "/content"
	}
	return p
}

type versionedReply struct {
	etag   string
	status int
}

func newVersionedObject(t *testing.T, hash string, replies []versionedReply, ifRanges *[]string) *Object {
	t.Helper()
	var calls int
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		*ifRanges = append(*ifRanges, r.Header.Get("If-Range"))
		reply := replies[min(calls, len(replies)-1)]
		calls++
		if reply.etag != "" {
			w.Header().Set("ETag", reply.etag)
		}
		if reply.status == http.StatusOK || r.Header.Get("Range") == "" {
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "0123456789")
			return
		}
		w.Header().Set("Content-Range", "bytes 3-6/10")
		w.Header().Set("Content-Length", "4")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "3456")
	})
	o.id = "file-id"
	o.size = 10
	o.hash = hash
	return o
}

func openRange(o *Object) (io.ReadCloser, error) {
	return o.Open(context.Background(), &fs.RangeOption{Start: 3, End: 6})
}

func requireOpenRange(t *testing.T, o *Object) {
	t.Helper()
	rc, err := openRange(o)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
}

func TestOpenSendsIfRangeWithContentHash(t *testing.T) {
	var ifRanges []string
	o := newVersionedObject(t, "h1", []versionedReply{{etag: `"h1"`}}, &ifRanges)
	requireOpenRange(t, o)
	rc, err := o.Open(context.Background())
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, []string{`"h1"`, ""}, ifRanges)
}

func TestOpenRejectsChangedContentVersion(t *testing.T) {
	for name, reply := range map[string]versionedReply{
		"partial with other hash":   {etag: `"h2"`, status: http.StatusPartialContent},
		"full body with other hash": {etag: `"h2"`, status: http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			var ifRanges []string
			o := newVersionedObject(t, "h1", []versionedReply{reply}, &ifRanges)
			rc, err := openRange(o)
			assert.ErrorIs(t, err, errContentChanged)
			assert.False(t, fserrors.IsRetryError(err))
			assert.Nil(t, rc)
		})
	}
}

func TestOpenRejectsFullBodyWhenIfRangeMismatched(t *testing.T) {
	var ifRanges []string
	o := newVersionedObject(t, "h1", []versionedReply{{etag: `"h1"`, status: http.StatusOK}}, &ifRanges)
	rc, err := openRange(o)
	assert.ErrorIs(t, err, errContentChanged)
	assert.Nil(t, rc)
}

func TestOpenAcceptsMissingETag(t *testing.T) {
	var ifRanges []string
	o := newVersionedObject(t, "h1", []versionedReply{{}}, &ifRanges)
	requireOpenRange(t, o)
	requireOpenRange(t, o)
}

func TestOpenHashlessObjectIgnoresGenerationChange(t *testing.T) {
	var ifRanges []string
	o := newVersionedObject(t, "", []versionedReply{{etag: `"1"`}, {etag: `"2"`}}, &ifRanges)
	requireOpenRange(t, o)
	requireOpenRange(t, o)
	assert.Equal(t, []string{"", ""}, ifRanges)
}

func TestOpenAfterMoveAndSetModTimeSucceeds(t *testing.T) {
	var ifRanges []string
	o := newVersionedObject(t, "h1", []versionedReply{{etag: `"h1"`}}, &ifRanges)
	requireOpenRange(t, o)
	moved, err := o.fs.Move(context.Background(), o, "renamed.txt")
	require.NoError(t, err)
	requireOpenRange(t, moved.(*Object))
	require.NoError(t, o.SetModTime(context.Background(), time.Now()))
	requireOpenRange(t, o)
	assert.Equal(t, []string{`"h1"`, `"h1"`, `"h1"`}, ifRanges)
}

func TestOpenNewObjectAfterChangeSucceeds(t *testing.T) {
	var ifRanges []string
	o := newVersionedObject(t, "h1", []versionedReply{{etag: `"h2"`}}, &ifRanges)
	_, err := openRange(o)
	require.ErrorIs(t, err, errContentChanged)
	requireOpenRange(t, &Object{fs: o.fs, remote: o.remote, id: o.id, size: o.size, hash: "h2"})
}

func TestNewObjectWithInfoKeepsGeneration(t *testing.T) {
	obj, err := (&Fs{}).newObjectWithInfo(context.Background(), "f", &api.FileInfo{Id: "x", Generation: 7})
	require.NoError(t, err)
	assert.Equal(t, int64(7), obj.(*Object).generation)
}

func TestOpenRetriesOn5xxThenSucceeds(t *testing.T) {
	var requests atomic.Int32
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) <= 2 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Range", "bytes 3-6/10")
		w.Header().Set("Content-Length", "4")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "defg")
	})
	o.id, o.size = "file-id", 10
	rc, err := o.Open(context.Background(), &fs.RangeOption{Start: 3, End: 6})
	require.NoError(t, err)
	body, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "defg", string(body))
	assert.Equal(t, int32(3), requests.Load())
}

type countingTransport struct {
	attempts atomic.Int32
	reply    func(*http.Request) (*http.Response, error)
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.attempts.Add(1)
	return c.reply(r)
}

// The context is cancelled while the request is in flight. Whether the
// transport then fails with the context error or a retryable 502 races the
// cancel, Open must return after exactly one attempt.
func TestOpenStopsOnCancel(t *testing.T) {
	for name, raced := range map[string]*http.Response{"held": nil, "502 races cancel": {StatusCode: http.StatusBadGateway}} {
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			transport := &countingTransport{reply: func(r *http.Request) (*http.Response, error) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-r.Context().Done()
				if raced == nil {
					return nil, r.Context().Err()
				}
				return &http.Response{StatusCode: raced.StatusCode, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
			}}
			o := newUploadTestObject(t, nil)
			o.fs.srv = rest.NewClient(&http.Client{Transport: transport}).SetRoot("http://teldrive.invalid").SetErrorHandler(errorHandler)
			o.id, o.size = "file-id", 10
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				rc, err := o.Open(ctx)
				if rc != nil {
					_ = rc.Close()
				}
				result <- err
			}()
			<-entered
			cancel()
			select {
			case err := <-result:
				require.Error(t, err)
				if raced == nil {
					require.ErrorIs(t, err, context.Canceled)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Open did not return after cancel")
			}
			assert.Equal(t, int32(1), transport.attempts.Load())
		})
	}
}

func TestOpenShortBodyIsAnError(t *testing.T) {
	for name, test := range map[string]struct {
		status       int
		contentRange string
		body         string
		options      []fs.OpenOption
	}{
		"full read":  {status: http.StatusOK, body: strings.Repeat("x", 40)},
		"range read": {status: http.StatusPartialContent, contentRange: "bytes 10-59/100", body: strings.Repeat("x", 20), options: []fs.OpenOption{&fs.RangeOption{Start: 10, End: 59}}},
	} {
		t.Run(name, func(t *testing.T) {
			o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
				if test.contentRange != "" {
					w.Header().Set("Content-Range", test.contentRange)
				}
				w.Header().Set("Content-Length", fmt.Sprint(len(test.body)))
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			})
			o.id, o.size = "file-id", 100
			rc, err := o.Open(context.Background(), test.options...)
			require.Error(t, err)
			assert.Nil(t, rc)
		})
	}
}
