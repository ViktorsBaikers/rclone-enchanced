package teldrive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/backend/crypt"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/rest"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var cacheStatusPath = regexp.MustCompile(`^/api/v1/clients/[0-9a-f]{32}/status$`)

// reportServer is a wrapServer with the route for reports.
type reportServer struct {
	*wrapServer
	answer func(w http.ResponseWriter, r *http.Request) // without it 204

	running, most atomic.Int32 // reports at the same time
	mu            sync.Mutex
	bodies        []string
	paths         []string
	header        http.Header // of the last report
}

func newReportServer(t *testing.T) *reportServer {
	old := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir())) // files of another test would wait there too
	t.Cleanup(func() { _ = config.SetCacheDir(old) })
	s := &reportServer{wrapServer: newWrapServer(t)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/v1/clients/") {
			s.wrapServer.ServeHTTP(w, r)
			return
		}
		s.most.Store(max(s.most.Load(), s.running.Add(1)))
		defer s.running.Add(-1)
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.bodies, s.paths, s.header = append(s.bodies, string(body)), append(s.paths, r.Method+" "+r.URL.Path), r.Header
		s.mu.Unlock()
		if s.answer != nil {
			s.answer(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

func (s *reportServer) reports() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.bodies...)
}

// waitReport waits for a report as wanted and returns its body.
func (s *reportServer) waitReport(t *testing.T, wanted func(api.CacheStatus) bool) (body string) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, body = range s.reports() {
			var report api.CacheStatus
			if json.Unmarshal([]byte(body), &report) == nil && wanted(report) {
				return true
			}
		}
		return false
	}, 20*time.Second, 10*time.Millisecond)
	return body
}

func reportMount(t *testing.T, f fs.Fs, writeBack time.Duration) *vfs.VFS {
	opt := vfscommon.Opt
	opt.CacheMode, opt.WriteBack = vfscommon.CacheModeFull, fs.Duration(writeBack)
	v := vfs.New(wrapContext(t), f, &opt)
	t.Cleanup(v.Shutdown)
	return v
}

func TestCacheStatusOfMount(t *testing.T) {
	_ = b3CaptureLogs(t)
	s := newReportServer(t)
	s.put("films", 0, nil)
	f := s.plain(wrapContext(t), "films", false)
	f.opt.Enc = encoder.Standard | encoder.EncodeBackSlash
	v := reportMount(t, f, time.Hour)
	require.NoError(t, v.WriteFile(`a\b.mkv`, []byte("hello"), 0o600))

	body := s.waitReport(t, func(r api.CacheStatus) bool { return r.WaitingFiles == 1 })
	var fields map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &fields))
	host, err := os.Hostname()
	require.NoError(t, err)
	assert.Greater(t, fields["cacheTotalBytes"], 0.0)
	assert.Greater(t, fields["cacheFreeBytes"], 0.0)
	file := fields["files"].([]any)[0].(map[string]any)
	assert.InDelta(t, 3600, file["dueInSeconds"], 30)
	assert.Contains(t, fields, "cacheUsedBytes")
	for _, changing := range []string{"cacheTotalBytes", "cacheFreeBytes", "cacheUsedBytes"} {
		delete(fields, changing)
	}
	delete(file, "dueInSeconds")
	assert.Equal(t, map[string]any{
		"program": "rclone " + fs.Version, "host": host, "waitingFiles": 1.0, "waitingBytes": 5.0,
		"files": []any{map[string]any{"path": f.opt.Enc.FromStandardPath(`films/a\b.mkv`), "size": 5.0, "tries": 0.0, "uploading": false}},
	}, fields)

	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Equal(t, s.key, s.header.Get(apiKeyHeaderName))
	assert.Equal(t, "application/json", s.header.Get("Content-Type"))
	for _, p := range s.paths {
		method, path, _ := strings.Cut(p, " ")
		assert.Equal(t, http.MethodPut, method)
		assert.Regexp(t, cacheStatusPath, path)
		assert.Equal(t, s.paths[0], p, "one ID for each mount")
	}
}

// The page shows one entry for each ID.
func TestCacheStatusClient(t *testing.T) {
	logs := b3CaptureLogs(t)
	s := newReportServer(t)
	s.put("films", 0, nil)
	client := func(root string) string {
		s.mu.Lock()
		s.paths, s.bodies = nil, nil
		s.mu.Unlock()
		v := reportMount(t, s.plain(wrapContext(t), root, false), time.Hour)
		body := s.waitReport(t, func(api.CacheStatus) bool { return true })
		v.Shutdown()
		assert.NotContains(t, body, config.GetCacheDir())
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.paths[0]
	}
	first := client("")
	assert.Equal(t, first, client(""), "after a restart")
	assert.NotEqual(t, first, client("films"), "another mount")
	assert.NotContains(t, logs.String(), config.GetCacheDir())

	assert.Equal(t, "bf785fcba70f36ae76bea3b96c2535de", cacheStatusClient("host", "/cache/vfs/teldrive"))
	assert.NotEqual(t, cacheStatusClient("host", "/cache"), cacheStatusClient("other", "/cache"))
	assert.NotEqual(t, cacheStatusClient("", "/cache"), cacheStatusClient("", "/cache"), "it can be another computer")
}

func TestCacheStatusOldServer(t *testing.T) {
	logs := b3CaptureLogs(t)
	s := newReportServer(t)
	s.answer = func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }
	f := s.plain(wrapContext(t), "", false)
	// Without a mount, whose upload has errors of its own if a slow machine
	// interrupts it. That of an earlier test can still log its end, but not each time.
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		logs.Reset()
		before := len(s.reports())
		f.reportCacheStatus(ctx, func(int) fs.CacheStatus { return fs.CacheStatus{} }, nil)
		return len(s.reports()) == before+1 && logs.String() == ""
	}, 20*time.Second, 10*time.Millisecond, "each refused report logs something")

	before := len(s.reports())
	v := reportMount(t, f, 20*time.Millisecond)
	require.Eventually(t, func() bool { return len(s.reports()) == before+1 }, 20*time.Second, 10*time.Millisecond)
	require.NoError(t, v.WriteFile("film", []byte("hello"), 0o600))
	s.eventually("film", []byte("hello"))
	time.Sleep(200 * time.Millisecond)
	assert.Len(t, s.reports(), before+1)
}

// A report that the server never answers holds up neither the start nor the end
// of the mount, and no read or upload.
func TestCacheStatusHangingServer(t *testing.T) {
	_ = b3CaptureLogs(t)
	s := newReportServer(t)
	s.put("old", 0, []byte("old content"))
	arrived, cancelled := make(chan struct{}, 10), make(chan struct{}, 10)
	s.answer = func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-r.Context().Done()
		cancelled <- struct{}{}
	}
	f := s.plain(wrapContext(t), "", false)
	start := time.Now()
	v := reportMount(t, f, 20*time.Millisecond)
	<-arrived
	got, err := v.ReadFile("old")
	require.NoError(t, err)
	assert.Equal(t, "old content", string(got))
	require.NoError(t, v.WriteFile("film", []byte("hello"), 0o600))
	s.eventually("film", []byte("hello"))
	v.Shutdown()
	assert.Less(t, time.Since(start), cacheStatusLimit)
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Error("the report goes on after the end of the mount")
	}
	assert.Equal(t, int32(1), s.most.Load())
}

func TestCacheStatusServerAway(t *testing.T) {
	logs := b3CaptureLogs(t)
	server := httptest.NewServer(http.NotFoundHandler())
	f := &Fs{outage: new(outage)}
	f.sseSrv = rest.NewClient(server.Client()).SetRoot(server.URL)
	assert.Equal(t, http.StatusNotFound, f.sendCacheStatus(t.Context(), "id", fs.CacheStatus{}))
	server.Close()
	// The mount of an earlier test can still log its end, but not each time.
	require.Eventually(t, func() bool {
		logs.Reset()
		assert.Zero(t, f.sendCacheStatus(t.Context(), "id", fs.CacheStatus{}))
		return logs.String() == ""
	}, 20*time.Second, 100*time.Millisecond, "each failed report logs something")
	assert.Zero(t, f.outage.since)
}

func TestCacheStatusSize(t *testing.T) {
	s := newReportServer(t)
	f := &Fs{sseSrv: rest.NewClient(http.DefaultClient).SetRoot(s.url)}
	status := fs.CacheStatus{WaitingFiles: 700, WaitingBytes: 7}
	for range cacheStatusFiles {
		status.Files = append(status.Files, fs.WaitingFile{Remote: strings.Repeat("x", 4000), DueIn: -3})
	}
	require.Equal(t, http.StatusNoContent, f.sendCacheStatus(t.Context(), "id", status))
	body := s.reports()[0]
	assert.LessOrEqual(t, len(body), cacheStatusBytes)
	var report api.CacheStatus
	require.NoError(t, json.Unmarshal([]byte(body), &report))
	assert.Equal(t, 700, report.WaitingFiles)
	assert.Len(t, report.Files, cacheStatusFiles/2)
	assert.Zero(t, report.Files[0].DueInSeconds)

	require.Equal(t, http.StatusNoContent, f.sendCacheStatus(t.Context(), "id", fs.CacheStatus{}))
	assert.Contains(t, s.reports()[1], `"files":[]`)

	status.Files = []fs.WaitingFile{{Held: strings.Repeat("ж", 9000)}, {Held: strings.Repeat("ж", cacheStatusHeld)}}
	require.Equal(t, http.StatusNoContent, f.sendCacheStatus(t.Context(), "id", status))
	require.NoError(t, json.Unmarshal([]byte(s.reports()[2]), &report))
	assert.Equal(t, strings.Repeat("ж", cacheStatusHeld)+"…", report.Files[0].Held)
	assert.Equal(t, strings.Repeat("ж", cacheStatusHeld), report.Files[1].Held)
}

// TestCacheStatusTimes checks when reports start, with the clock of synctest.
func TestCacheStatusTimes(t *testing.T) {
	const s = time.Second
	for _, test := range []struct {
		name    string
		waiting int
		code    int           // 0 for no answer
		first   int           // of the first report, if not code
		takes   time.Duration // each report
		changes []time.Duration
		until   time.Duration
		want    []time.Duration
	}{
		{name: "idle", code: 204, until: 130 * s, want: []time.Duration{0, 60 * s, 120 * s}},
		{name: "waiting", waiting: 1, code: 204, until: 40 * s, want: []time.Duration{0, 15 * s, 30 * s}},
		{name: "change", code: 204, changes: []time.Duration{20 * s}, until: 90 * s, want: []time.Duration{0, 20 * s, 80 * s}},
		{name: "many changes", code: 204, changes: []time.Duration{1 * s, 2 * s, 3 * s, 6 * s, 7 * s}, until: 60 * s, want: []time.Duration{0, 5 * s, 10 * s}},
		{name: "slow", waiting: 1, code: 204, takes: 9 * s, changes: []time.Duration{1 * s}, until: 40 * s, want: []time.Duration{0, 14 * s, 38 * s}},
		{name: "too slow", waiting: 1, code: 204, takes: time.Hour, changes: []time.Duration{1 * s}, until: 60 * s, want: []time.Duration{0, 25 * s, 50 * s}},
		{name: "away", waiting: 1, changes: []time.Duration{1 * s, 7 * s}, until: 20 * s, want: []time.Duration{0, 15 * s}},
		{name: "500", code: 500, changes: []time.Duration{1 * s}, until: 70 * s, want: []time.Duration{0, 60 * s}},
		{name: "400", waiting: 1, code: 400, changes: []time.Duration{1 * s}, until: 3700 * s, want: []time.Duration{0, 3600 * s}},
		{name: "401", waiting: 1, code: 401, until: 3700 * s, want: []time.Duration{0, 3600 * s}},
		{name: "403", waiting: 1, code: 403, until: 3700 * s, want: []time.Duration{0, 3600 * s}},
		{name: "404", waiting: 1, code: 404, changes: []time.Duration{1 * s}, until: 3700 * s, want: []time.Duration{0, 3600 * s}},
		{name: "405", waiting: 1, code: 405, until: 3700 * s, want: []time.Duration{0, 3600 * s}},
		{name: "404 of a proxy", waiting: 1, code: 404, first: 204, until: 40 * s, want: []time.Duration{0, 15 * s, 30 * s}},
		{name: "413", waiting: 1, code: 413, until: 3700 * s, want: []time.Duration{0, 3600 * s}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var got []time.Duration
				var mu sync.Mutex
				f := &Fs{sseSrv: rest.NewClient(&http.Client{Transport: uploadTestTransport(func(r *http.Request) (*http.Response, error) {
					mu.Lock()
					got = append(got, time.Since(start))
					code := test.code
					if len(got) == 1 && test.first != 0 {
						code = test.first
					}
					mu.Unlock()
					if !waitSSE(r.Context(), test.takes) {
						return nil, r.Context().Err()
					}
					if code == 0 {
						return nil, errors.New("away")
					}
					return &http.Response{StatusCode: code, Body: http.NoBody, Request: r}, nil
				})}).SetRoot("http://teldrive")}
				changed := make(chan struct{}, 1)
				for _, at := range test.changes {
					time.AfterFunc(at, func() {
						select {
						case changed <- struct{}{}:
						default:
						}
					})
				}
				ctx, cancel := context.WithCancel(t.Context())
				f.ReportCacheStatus(ctx, func(maxFiles int) fs.CacheStatus {
					assert.Equal(t, 500, maxFiles)
					return fs.CacheStatus{WaitingFiles: test.waiting}
				}, changed)
				time.Sleep(test.until)
				cancel()
				synctest.Wait()
				assert.Equal(t, test.want, got)
			})
		})
	}
}

// The server must not learn the names of a crypt remote, and its own paths of
// that remote mean nothing to the user.
func TestCacheStatusNotThroughWrapper(t *testing.T) {
	_ = b3CaptureLogs(t)
	s := newReportServer(t)
	ctx := wrapContext(t)
	require.NotNil(t, s.plain(ctx, "", false).Features().ReportCacheStatus)
	f, err := crypt.NewFs(ctx, "secret", "", configmap.Simple{
		"remote":   ":teldrive,api_key=" + s.key + ",api_host='" + s.url + "':",
		"password": obscure.MustObscure("password"), "filename_encryption": "standard", "filename_encoding": "base32",
	})
	require.NoError(t, err)
	assert.Nil(t, f.Features().ReportCacheStatus)
	v := reportMount(t, f, time.Hour)
	require.NoError(t, v.WriteFile("film", []byte("hello"), 0o600))
	time.Sleep(200 * time.Millisecond)
	assert.Empty(t, s.reports())
}
