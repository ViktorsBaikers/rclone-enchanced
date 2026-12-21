package teldrive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/rest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setPacerRetries(f *Fs, retries int) {
	for _, p := range []*fs.Pacer{f.pacer, f.openPacer, f.partPacer} {
		p.SetRetries(retries)
	}
}

// pacerFixture serves the list, content and part routes in memory, so the
// production pacers run on the synctest clock. The first throttle.count
// requests to the throttled route answer 429 with Retry-After.
type pacerFixture struct {
	o                    *Object
	lists, opens, probes atomic.Int32
}

type throttle struct {
	route      string
	count      int32
	retryAfter string
}

func newPacerFixture(t *testing.T, limit throttle) *pacerFixture {
	t.Helper()
	// Virtual time stops once the test returns: let the pacers refill first.
	t.Cleanup(func() { time.Sleep(time.Minute) })
	x := &pacerFixture{}
	serve := func(w http.ResponseWriter, r *http.Request) {
		throttled := func(route string, n int32) bool {
			if route != limit.route || n > limit.count {
				return false
			}
			w.Header().Set("Retry-After", limit.retryAfter)
			w.WriteHeader(http.StatusTooManyRequests)
			return true
		}
		switch {
		case r.URL.Path == "/api/v1/files":
			if !throttled("list", x.lists.Add(1)) {
				_, _ = io.WriteString(w, `{"files":[]}`)
			}
		case strings.HasSuffix(r.URL.Path, "/content"):
			if !throttled("open", x.opens.Add(1)) {
				_, _ = io.WriteString(w, "data")
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
			x.probes.Add(1)
			w.Header().Set(uploadGuardHeader, "1")
			_ = json.NewEncoder(w).Encode(guardedSessionBody("upload", "file.txt", "", 1, "", "open"))
		case r.Method == http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			_, _ = io.WriteString(w, uploadAck("x"))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}
	transport := &countingTransport{reply: func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.Header().Set("Content-Type", "application/json")
		serve(w, r)
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return w.Result(), nil
	}}
	ctx := context.Background()
	f := &Fs{
		opt:       Options{HashEnabled: true, ChunkSize: defaultChunkSize, PageSize: 100},
		pacer:     fs.NewPacer(ctx, pacer.NewDefault()),
		openPacer: fs.NewPacer(ctx, pacer.NewDefault()),
		partPacer: fs.NewPacer(ctx, pacer.NewDefault()),
		srv:       rest.NewClient(&http.Client{Transport: transport}).SetRoot("http://teldrive.invalid").SetErrorHandler(errorHandler),
	}
	x.o = &Object{fs: f, remote: "file.txt", id: "file-id", size: 4}
	return x
}

func (x *pacerFixture) list() error {
	_, err := x.o.fs.findObject(context.Background(), rootID, "file.txt")
	return err
}

func (x *pacerFixture) open() error {
	rc, err := x.o.Open(context.Background())
	if err != nil {
		return err
	}
	return rc.Close()
}

func (x *pacerFixture) putPart(guarded *guardedIntent) error {
	info := &uploadInfo{uploadID: "upload", guarded: guarded}
	_, err := x.o.putUploadPart(context.Background(), info, 1, strings.NewReader("x"), 1)
	return err
}

type timedResult struct {
	err     error
	elapsed time.Duration
}

func timed(call func() error) <-chan timedResult {
	result := make(chan timedResult, 1)
	start := time.Now()
	go func() {
		err := call()
		result <- timedResult{err, time.Since(start)}
	}()
	return result
}

func requireThrottled(t *testing.T, call func() error, requests *atomic.Int32) <-chan timedResult {
	t.Helper()
	result := timed(call)
	time.Sleep(100 * time.Millisecond)
	synctest.Wait()
	require.EqualValues(t, 2, requests.Load())
	return result
}

func assertFast(t *testing.T, result <-chan timedResult) {
	t.Helper()
	got := <-result
	assert.NoError(t, got.err)
	assert.Less(t, got.elapsed, 500*time.Millisecond)
}

func assertWaited(t *testing.T, result <-chan timedResult, atLeast time.Duration) {
	t.Helper()
	got := <-result
	assert.NoError(t, got.err)
	assert.GreaterOrEqual(t, got.elapsed, atLeast)
}

func TestNewFsUsesSeparatePacers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"userId":1}`)
	}))
	t.Cleanup(server.Close)
	remote, err := NewFs(context.Background(), "test", "", configmap.Simple{"api_host": server.URL, "api_key": "test"})
	require.NoError(t, err)
	f := remote.(*Fs)
	require.NotNil(t, f.openPacer)
	require.NotNil(t, f.partPacer)
	assert.NotSame(t, f.pacer, f.openPacer)
	assert.NotSame(t, f.pacer, f.partPacer)
	assert.NotSame(t, f.openPacer, f.partPacer)
}

func TestOpenNotStalledByListRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{"list", 2, "5"})
		list := requireThrottled(t, x.list, &x.lists)
		var opens []<-chan timedResult
		for range 4 {
			opens = append(opens, timed(x.open))
		}
		for _, open := range opens {
			assertFast(t, open)
		}
		assertWaited(t, list, 5*time.Second)
	})
}

func TestOpenRetryAfterStaysOnOpenPacer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{"open", 1, "2"})
		// The retry of the throttled call itself uses the token already in the
		// pacer; Retry-After delays the call after it.
		require.NoError(t, x.open())
		next := timed(x.open)
		assertFast(t, timed(x.list))
		assertWaited(t, next, 2*time.Second)
	})
}

func TestPartUploadNotStalledByOpenBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{"open", 2, "5"})
		open := requireThrottled(t, x.open, &x.opens)
		assertFast(t, timed(func() error { return x.putPart(nil) }))
		assertWaited(t, open, 5*time.Second)
	})
}

// A guarded part probes its upload origin first; the probe must not wait for
// metadata either.
func TestGuardedPartUploadNotStalledByListRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{"list", 2, "5"})
		list := requireThrottled(t, x.list, &x.lists)
		assertFast(t, timed(func() error { return x.putPart(&guardedIntent{incarnation: guardedIncarnationFixture}) }))
		assert.EqualValues(t, 1, x.probes.Load())
		assertWaited(t, list, 5*time.Second)
	})
}
