package teldrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/rest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const findParent = "11111111-1111-4111-8111-111111111111"

func newFindTestFs(t *testing.T, handler http.HandlerFunc) *Fs {
	t.Helper()
	f := newUploadTestObject(t, handler).fs
	f.opt.Enc = encoder.Standard | encoder.EncodeBackSlash | encoder.EncodeLeftSpace | encoder.EncodeRightSpace | encoder.EncodeInvalidUtf8
	return f
}

func TestFindObjectSendsExactName(t *testing.T) {
	const leaf = `50%_a\b ?#é.mkv`
	for _, tc := range []struct {
		name, root, parentID, path string
	}{
		{"account root", "", "", "/"},
		{"subfolder root", "sub", findParent, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queries []url.Values
			var raw []string
			var f *Fs
			f = newFindTestFs(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				queries = append(queries, q)
				raw = append(raw, r.URL.RawQuery)
				file := api.FileInfo{Id: "f1", Name: f.opt.Enc.FromStandardName(leaf), Kind: "file"}
				if q.Get("name") == "sub" {
					file = api.FileInfo{Id: findParent, Name: "sub", Kind: "folder"}
				}
				_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{file}})
			})
			f.root = tc.root
			f.dirCache = dircache.NewPinned(tc.root, rootID, f)
			require.NoError(t, f.dirCache.FindRoot(t.Context(), false))
			queries, raw = nil, nil
			encoded := f.opt.Enc.FromStandardName(leaf)
			require.NotEqual(t, leaf, encoded)
			o, err := f.NewObject(t.Context(), leaf)
			require.NoError(t, err)
			assert.Equal(t, "f1", o.(*Object).id)
			want := url.Values{"limit": {"200"}, "name": {encoded}}
			if tc.path != "" {
				want.Set("path", tc.path)
			}
			if tc.parentID != "" {
				want.Set("parentId", tc.parentID)
			}
			assert.Equal(t, []url.Values{want}, queries)
			for _, query := range raw {
				assert.NotContains(t, query, "#")
				assert.NotContains(t, query, " ")
			}
		})
	}
}

func TestFindObjectFallsBackOnServerWithoutNameFilter(t *testing.T) {
	for _, tc := range []struct {
		name     string
		parent   string
		leaf     string
		sendName bool
	}{
		{"short name", findParent, "target.mkv", true},
		{"name over 255 bytes", findParent, strings.Repeat("é", 128) + ".mkv", false},
		{"root name over 255 bytes", rootID, strings.Repeat("é", 128) + ".mkv", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			var sawName atomic.Bool
			f := newFindTestFs(t, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.Query().Has("name") {
					sawName.Store(true)
				}
				page, _ := strconv.Atoi(r.URL.Query().Get("cursor"))
				resp := api.ReadMetadataResponse{Files: []api.FileInfo{}}
				for i := range 200 {
					resp.Files = append(resp.Files, api.FileInfo{Id: "x", Name: "other-" + strconv.Itoa(page*200+i), Kind: "file"})
				}
				if page == 2 {
					resp.Files[150] = api.FileInfo{Id: "target", Name: tc.leaf, Kind: "file"}
				} else {
					resp.NextCursor = strconv.Itoa(page + 1)
				}
				_ = json.NewEncoder(w).Encode(resp)
			})
			res, err := f.findObject(t.Context(), tc.parent, tc.leaf)
			require.NoError(t, err)
			require.Len(t, res, 1)
			assert.Equal(t, "target", res[0].Id)
			assert.Equal(t, int32(3), requests.Load())
			assert.Equal(t, tc.sendName, sawName.Load())
		})
	}
}

func TestFindObjectIgnoresWrongNameFromServer(t *testing.T) {
	var requests atomic.Int32
	f := newFindTestFs(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{{Id: "f1", Name: "Target.mkv", Kind: "file"}}})
	})
	res, err := f.findObject(t.Context(), findParent, "target.mkv")
	require.NoError(t, err)
	assert.Empty(t, res)
	assert.Equal(t, int32(1), requests.Load())
}

// newRootListing serves a 1000-entry account root the way TelDrive does: a full
// page always carries a cursor. exactName selects a server with the name filter.
func newRootListing(t *testing.T, exactName bool) (*Fs, *[]url.Values) {
	t.Helper()
	var queries []url.Values
	return newFindTestFs(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		queries = append(queries, q)
		resp := api.ReadMetadataResponse{Files: []api.FileInfo{}}
		first, _ := strconv.Atoi(q.Get("cursor"))
		last := min(first+200, 1000)
		filter := exactName && q.Has("name")
		if filter {
			if q.Has("parentId") == q.Has("path") || q.Has("cursor") {
				w.WriteHeader(http.StatusUnprocessableEntity)
				return
			}
			first, last = 0, 1000
		}
		for i := first; i < last; i++ {
			name := fmt.Sprintf("file-%04d.mkv", i)
			if !filter || name == q.Get("name") {
				resp.Files = append(resp.Files, api.FileInfo{Id: name, Name: name, Kind: "file"})
			}
		}
		if !filter && last-first == 200 {
			resp.NextCursor = strconv.Itoa(last)
		}
		_ = json.NewEncoder(w).Encode(resp)
	}), &queries
}

func TestFindObjectInRootSendsPathAndName(t *testing.T) {
	f, queries := newRootListing(t, true)
	o, err := f.NewObject(t.Context(), "file-0999.mkv")
	require.NoError(t, err)
	assert.Equal(t, "file-0999.mkv", o.(*Object).id)
	assert.Len(t, *queries, 1)
	assert.Equal(t, url.Values{"limit": {"200"}, "path": {"/"}, "name": {"file-0999.mkv"}}, (*queries)[0])

	*queries = nil
	_, err = f.NewObject(t.Context(), "absent.mkv")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	assert.Len(t, *queries, 1)
}

func TestFindObjectInRootFallsBackOnOldServer(t *testing.T) {
	f, queries := newRootListing(t, false)
	res, err := f.findObject(t.Context(), rootID, "file-0999.mkv")
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, "file-0999.mkv", res[0].Id)
	require.Len(t, *queries, 5)
	for i, q := range *queries {
		assert.Equal(t, "/", q.Get("path"))
		assert.Equal(t, i > 0, q.Has("cursor"))
	}
}

func TestFindObjectErrorHidesName(t *testing.T) {
	const leaf = "secret-name.mkv"
	sink := &b4LogCapture{}
	previous := slog.Default().Handler()
	fs.SetLogger(sink)
	t.Cleanup(func() { fs.SetLogger(previous) })
	cfg := fs.GetConfig(context.Background())
	oldLevel := cfg.LogLevel
	cfg.LogLevel = fs.LogLevelDebug
	t.Cleanup(func() { cfg.LogLevel = oldLevel })

	for _, tc := range []struct {
		name  string
		reply func(*http.Request) (*http.Response, error)
		is    error
		text  string
		tries int32
	}{
		{"transport", func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "read", Err: syscall.ECONNRESET}
		}, syscall.ECONNRESET, syscall.ECONNRESET.Error(), 2},
		{"cancel", func(*http.Request) (*http.Response, error) {
			return nil, context.Canceled
		}, context.Canceled, "context canceled", 1},
		{"server message", func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNotFound, Request: r, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"not_found","message":"no secret-name.mkv"}}`))}, nil
		}, fs.ErrorObjectNotFound, "TelDrive API error 404 (not_found)", 1},
		{"retry after", func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusTooManyRequests, Request: r, Header: http.Header{"Retry-After": {"0"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"busy","message":"no secret-name.mkv"}}`))}, nil
		}, nil, "TelDrive API error 429 (busy)", 2},
	} {
		for _, parent := range []string{rootID, findParent} {
			t.Run(tc.name+"/"+parent, func(t *testing.T) {
				var tries atomic.Int32
				f := newUploadTestObject(t, nil).fs
				setPacerRetries(f, 2)
				f.srv = rest.NewClient(&http.Client{Transport: uploadTestTransport(func(r *http.Request) (*http.Response, error) {
					tries.Add(1)
					return tc.reply(r)
				})}).SetRoot("http://teldrive.invalid").SetErrorHandler(errorHandler)
				_, err := f.findObject(t.Context(), parent, leaf)
				require.Error(t, err)
				if tc.is != nil {
					assert.ErrorIs(t, err, tc.is)
				}
				assert.Equal(t, tc.tries, tries.Load())
				assert.Equal(t, tc.tries > 1, fserrors.IsRetryError(err))
				assert.Equal(t, "teldrive: lookup failed: "+tc.text, err.Error())
				for _, format := range []string{"%v", "%+v", "%#v"} {
					assert.NotContains(t, fmt.Sprintf(format, err), "secret-name")
				}
			})
		}
	}
	joined := strings.Join(sink.messages(), "\n")
	assert.Contains(t, joined, "low level retry 1/2")
	assert.NotContains(t, joined, "secret-name")
	assert.NotContains(t, joined, "name=")
}

// Every retry decision must be the same for the wrapped and the raw error.
func TestLookupErrorKeepsRetryDecisions(t *testing.T) {
	inURL := func(err error) error { return &url.Error{Op: "Get", URL: "http://h/?name=x", Err: err} }
	for _, raw := range []error{
		inURL(io.EOF),
		inURL(io.ErrUnexpectedEOF),
		inURL(context.Canceled),
		inURL(context.DeadlineExceeded),
		inURL(&net.OpError{Op: "read", Err: syscall.ECONNRESET}),
		inURL(errors.New("http: server closed idle connection")),
		inURL(errors.New("permanent")),
		&apiError{StatusCode: http.StatusNotFound},
		pacer.RetryAfterError(&apiError{StatusCode: http.StatusTooManyRequests}, 7*time.Second),
		fserrors.FatalError(errors.New("fatal")),
		fserrors.NoRetryError(errors.New("no retry")),
		fserrors.NoLowLevelRetryError(io.EOF),
		fserrors.RetryError(errors.New("retry")),
		fserrors.NewErrorRetryAfter(time.Minute),
		dircache.ErrNamespaceChanged,
	} {
		wrapped := error(&lookupError{cause: raw})
		assert.ErrorIs(t, wrapped, raw)
		assert.Equal(t, fserrors.ShouldRetry(raw), fserrors.ShouldRetry(wrapped), raw)
		assert.Equal(t, fserrors.IsRetryError(raw), fserrors.IsRetryError(wrapped), raw)
		assert.Equal(t, fserrors.IsFatalError(raw), fserrors.IsFatalError(wrapped), raw)
		assert.Equal(t, fserrors.IsNoRetryError(raw), fserrors.IsNoRetryError(wrapped), raw)
		assert.Equal(t, fserrors.IsNoLowLevelRetryError(raw), fserrors.IsNoLowLevelRetryError(wrapped), raw)
		assert.Equal(t, fserrors.RetryAfterErrorTime(raw), fserrors.RetryAfterErrorTime(wrapped), raw)
		rawDelay, rawOK := pacer.IsRetryAfter(raw)
		delay, ok := pacer.IsRetryAfter(wrapped)
		assert.Equal(t, rawDelay, delay, raw)
		assert.Equal(t, rawOK, ok, raw)
		for _, sentinel := range []error{context.Canceled, context.DeadlineExceeded, fs.ErrorObjectNotFound, dircache.ErrNamespaceChanged} {
			assert.Equal(t, errors.Is(raw, sentinel), errors.Is(wrapped, sentinel), raw)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for _, err := range []error{raw, wrapped} {
			got := err
			assert.True(t, fserrors.ContextError(ctx, &got))
			assert.Equal(t, err, got)
		}
	}
}
