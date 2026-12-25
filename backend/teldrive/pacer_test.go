package teldrive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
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
// requests to the throttled route answer 429, with Retry-After if set.
type pacerFixture struct {
	ctx                         context.Context
	o                           *Object
	lists, opens, probes, parts atomic.Int32
	bads                        atomic.Int32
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
	x := &pacerFixture{ctx: context.Background()}
	serve := func(w http.ResponseWriter, r *http.Request) {
		throttled := func(route string, n int32) bool {
			if route != limit.route || n > limit.count {
				return false
			}
			if limit.retryAfter != "" {
				w.Header().Set("Retry-After", limit.retryAfter)
			}
			w.WriteHeader(http.StatusTooManyRequests)
			return true
		}
		switch {
		case r.URL.Path == "/api/v1/files" && r.URL.Query().Get("parentId") == findParent:
			x.bads.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		case r.URL.Path == "/api/v1/files":
			if !throttled("list", x.lists.Add(1)) {
				_, _ = io.WriteString(w, `{"files":[]}`)
			}
		case strings.HasPrefix(r.URL.Path, "/api/v1/files/bad"):
			x.bads.Add(1)
			w.WriteHeader(http.StatusBadGateway)
		case strings.HasSuffix(r.URL.Path, "/content"):
			if !throttled("open", x.opens.Add(1)) {
				_, _ = io.WriteString(w, "data")
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
			if throttled("probe", x.probes.Add(1)) {
				return
			}
			w.Header().Set(uploadGuardHeader, "1")
			_ = json.NewEncoder(w).Encode(guardedSessionBody("upload", "file.txt", "", 1, "", "open"))
		case r.Method == http.MethodPut:
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, "x", string(body))
			if !throttled("part", x.parts.Add(1)) {
				_, _ = io.WriteString(w, uploadAck("x"))
			}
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
		partSlots: new(partSlots),
		outage:    new(outage),
		opt:       Options{HashEnabled: true, ChunkSize: defaultChunkSize, PageSize: 100},
		pacer:     fs.NewPacer(ctx, newNamespaceCalculator()),
		openPacer: fs.NewPacer(ctx, pacer.NewDefault()),
		partPacer: fs.NewPacer(ctx, pacer.NewDefault()),
		srv:       rest.NewClient(&http.Client{Transport: transport}).SetRoot("http://teldrive.invalid").SetErrorHandler(errorHandler),
	}
	x.o = &Object{fs: f, remote: "file.txt", id: "file-id", size: 4}
	return x
}

func (x *pacerFixture) list() error {
	_, err := x.o.fs.findObject(x.ctx, rootID, "file.txt")
	return err
}

func (x *pacerFixture) open() error {
	rc, err := x.o.Open(x.ctx)
	if err != nil {
		return err
	}
	return rc.Close()
}

func (x *pacerFixture) putPart(guarded *guardedIntent) error {
	info := &uploadInfo{uploadID: "upload", guarded: guarded}
	_, err := x.o.putUploadPart(x.ctx, info, 1, strings.NewReader("x"), 1)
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
	require.EqualValues(t, 1, requests.Load())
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
		open := requireThrottled(t, x.open, &x.opens)
		assertFast(t, timed(x.list))
		assertWaited(t, open, 2*time.Second)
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

// throttledRoutes are the calls of all three pacers; a guarded part shares the
// part pacer between its probe and its body.
func (x *pacerFixture) throttledRoutes() map[string]func() error {
	return map[string]func() error{
		"list":  x.list,
		"open":  x.open,
		"part":  func() error { return x.putPart(nil) },
		"probe": func() error { return x.putPart(&guardedIntent{incarnation: guardedIncarnationFixture}) },
	}
}

func TestFirstRetryTiming(t *testing.T) {
	for _, route := range []string{"list", "open", "part", "probe"} {
		for _, tc := range []struct {
			name, header string
			wait         time.Duration
		}{
			{"seconds", "7", 7 * time.Second},
			{"capped", "3600", retryAfterCap},
			{"no header", "", 0},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					x := newPacerFixture(t, throttle{route, 1, tc.header})
					call := x.throttledRoutes()[route]
					got := <-timed(call)
					require.NoError(t, got.err)
					assert.GreaterOrEqual(t, got.elapsed, tc.wait)
					// Not applied twice, and not left behind for later calls.
					assert.Less(t, got.elapsed, tc.wait+100*time.Millisecond)
					for range 5 {
						assertFast(t, timed(call))
					}
				})
			})
		}
	}
}

func TestRetryAfterWaitEndsOnCancel(t *testing.T) {
	for _, route := range []string{"list", "open", "part", "probe"} {
		t.Run(route, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				x := newPacerFixture(t, throttle{route, 1, "20"})
				ctx, cancel := context.WithCancel(context.Background())
				x.ctx = ctx
				result := timed(x.throttledRoutes()[route])
				time.Sleep(3 * time.Second)
				cancel()
				got := <-result
				assert.ErrorIs(t, got.err, context.Canceled)
				assert.Equal(t, 3*time.Second, got.elapsed)
				assert.EqualValues(t, 1, max(x.lists.Load(), x.opens.Load(), x.probes.Load(), x.parts.Load()))
			})
		})
	}
}

func TestRetryAfterWaitReleasesConnection(t *testing.T) {
	for _, route := range []string{"list", "open", "part"} {
		t.Run(route, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				x := newPacerFixture(t, throttle{route, 1, "10"})
				for _, p := range []*fs.Pacer{x.o.fs.pacer, x.o.fs.openPacer, x.o.fs.partPacer} {
					p.SetMaxConnections(1)
				}
				call := x.throttledRoutes()[route]
				first := timed(call)
				time.Sleep(100 * time.Millisecond)
				for range 3 {
					assertFast(t, timed(call))
				}
				got := <-first
				require.NoError(t, got.err)
				assert.GreaterOrEqual(t, got.elapsed, 10*time.Second)
				assert.Less(t, got.elapsed, 10*time.Second+100*time.Millisecond)
			})
		})
	}
}

// A file which can not be opened delays no other file, and its reader can
// leave between two tries.
func TestFailedOpenDelaysOnlyItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{})
		ctx, cancel := context.WithCancel(t.Context())
		bad := &Object{fs: x.o.fs, remote: "bad.txt", id: "bad", size: 4}
		result := timed(func() error { _, err := bad.Open(ctx); return err })
		time.Sleep(3 * time.Second)
		start := time.Now()
		for range 10 {
			require.NoError(t, x.open())
		}
		assert.Less(t, time.Since(start), 200*time.Millisecond)
		start = time.Now()
		cancel()
		got := <-result
		assert.ErrorIs(t, got.err, context.Canceled)
		assert.ErrorContains(t, got.err, "502")
		assert.Zero(t, time.Since(start))
	})
}

// However many files are bad, the server gets few repeats, and a good file that
// fails once does not queue behind them.
func TestFailedOpensShareOneRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{"open", 1, ""})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		for i := range 48 {
			bad := &Object{fs: x.o.fs, remote: "bad.txt", id: fmt.Sprint("bad", i), size: 4}
			timed(func() error { _, err := bad.Open(ctx); return err })
		}
		time.Sleep(10 * time.Second)
		assert.InDelta(t, 48+100, x.bads.Load(), 5)
		assertFast(t, timed(x.open))
		assert.EqualValues(t, 2, x.opens.Load())
	})
}

// Calls that succeed do not wait for each other, and the pauses between the
// retries of a call that fails are those of the default pacer.
func TestNamespacePacerOnlyWaitsAfterFailures(t *testing.T) {
	type run struct {
		walk  time.Duration   // 100 calls in a row that succeed
		gaps  []time.Duration // before the second and each later retry of one call
		after time.Duration   // 100 more calls, the pause has to decay first
		burst time.Duration   // 32 calls at once that fail once each
	}
	measure := func(calculator pacer.Calculator) (r run) {
		synctest.Test(t, func(t *testing.T) {
			x := newPacerFixture(t, throttle{})
			x.o.fs.pacer = fs.NewPacer(x.ctx, calculator)
			x.o.fs.pacer.SetRetries(10)
			walk := func() time.Duration {
				start := time.Now()
				for range 100 {
					require.NoError(t, x.list())
				}
				return time.Since(start)
			}
			r.walk = walk()
			time.Sleep(time.Second)
			var last time.Time
			tries := 0
			require.Error(t, x.o.fs.pacer.CallRetryAfter(x.ctx, func() (bool, error) {
				if tries++; tries > 2 {
					r.gaps = append(r.gaps, time.Since(last))
				}
				last = time.Now()
				return true, errors.New("busy")
			}))
			assert.Equal(t, 10, tries)
			time.Sleep(time.Minute)
			r.after = walk()
			time.Sleep(time.Minute)
			start := time.Now()
			var calls sync.WaitGroup
			for range 32 {
				calls.Go(func() {
					failed := false
					assert.NoError(t, x.o.fs.pacer.CallRetryAfter(x.ctx, func() (bool, error) {
						time.Sleep(time.Millisecond)
						if !failed {
							failed = true
							return true, errors.New("busy")
						}
						return false, nil
					}))
				})
			}
			calls.Wait()
			r.burst = time.Since(start)
		})
		return r
	}
	before, now := measure(pacer.NewDefault()), measure(newNamespaceCalculator())
	t.Logf("before %v", before)
	t.Logf("now    %v", now)
	assert.Equal(t, 990*time.Millisecond, before.walk)
	assert.Zero(t, now.walk)
	assert.Equal(t, before.gaps, now.gaps)
	assert.Equal(t, 20*time.Millisecond, now.gaps[0])
	assert.Equal(t, 2*time.Second, now.gaps[len(now.gaps)-1])
	assert.Greater(t, now.after, 5*time.Second)
	assert.GreaterOrEqual(t, now.burst, 100*time.Millisecond)
}

// The server fails for one folder: the readers of all others do not wait for
// the retries.
func TestFailingFolderDoesNotSlowOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newPacerFixture(t, throttle{})
		list := func(id string) error {
			_, err := x.o.fs.readMetaDataForID(x.ctx, id, &api.MetadataRequestOptions{Limit: 100})
			return err
		}
		var broken sync.WaitGroup
		for range 5 {
			broken.Go(func() { assert.Error(t, list(findParent)) })
		}
		start := time.Now()
		for time.Since(start) < 3*time.Second {
			before := time.Now()
			require.NoError(t, list(rootID))
			require.Less(t, time.Since(before), 50*time.Millisecond)
			time.Sleep(100 * time.Millisecond)
		}
		broken.Wait()
		took := time.Since(start)
		require.Less(t, took, time.Minute)
		require.LessOrEqual(t, x.bads.Load(), int32(5+took/(100*time.Millisecond)+1), "retries are limited together")
	})
}

// The log tells of an outage once, however many folders wait for the server.
func TestOutageLoggedOnce(t *testing.T) {
	const folders = 300
	for name, tc := range map[string]struct {
		status, folders int
		body            string
		away            time.Duration
		lines           int
	}{
		"away":            {http.StatusServiceUnavailable, folders, "", time.Minute, 2},
		"proxy":           {http.StatusNotFound, folders, "404 page not found", time.Minute, 2},
		"one folder":      {http.StatusBadGateway, 1, "", time.Minute, 2},
		"blip":            {http.StatusServiceUnavailable, folders, "", time.Second, 0},
		"TelDrive itself": {http.StatusInternalServerError, folders, "", time.Minute, 0},
	} {
		t.Run(name, func(t *testing.T) {
			logs := b3CaptureLogs(t)
			synctest.Test(t, func(t *testing.T) {
				x := newPacerFixture(t, throttle{})
				f, start := x.o.fs, time.Now()
				f.srv = rest.NewClient(&http.Client{Transport: uploadTestTransport(func(r *http.Request) (*http.Response, error) {
					status, body := tc.status, tc.body
					if time.Since(start) >= tc.away {
						status, body = http.StatusOK, `{"items":[]}`
					}
					return &http.Response{StatusCode: status, Request: r, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
				})}).SetRoot("http://teldrive.invalid").SetErrorHandler(errorHandler)
				var waiting sync.WaitGroup
				for i := range tc.folders {
					waiting.Go(func() {
						for {
							if _, err := f.readMetaDataForID(x.ctx, strconv.Itoa(i), &api.MetadataRequestOptions{Limit: 100}); err == nil {
								return
							}
							time.Sleep(time.Second)
						}
					})
				}
				waiting.Wait()
			})
			lines := slices.DeleteFunc(strings.Split(logs.String(), "\n"), func(line string) bool {
				return !strings.Contains(line, "TelDrive cannot be reached") && !strings.Contains(line, "TelDrive answers again")
			})
			require.Len(t, lines, tc.lines)
			if tc.lines == 2 {
				assert.Contains(t, lines[0], "cannot be reached")
				assert.Contains(t, lines[0], strconv.Itoa(tc.status))
				assert.Contains(t, lines[1], "answers again, 1m")
			}
		})
	}
}
