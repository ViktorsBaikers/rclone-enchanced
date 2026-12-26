package teldrive

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listRestartFixture serves directory "left" as two pages. hook runs before
// every response with the page number (1 or 2) and that page's call count.
func listRestartFixture(t *testing.T, hook func(f *Fs, r *http.Request, page, call int32)) (*Fs, b3StreamRequest, <-chan fs.ChangeScope, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var first, second atomic.Int32
	var self atomic.Pointer[Fs]
	f, requests := b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("parentId") != b3Left {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		page := api.ReadMetadataResponse{Files: []api.FileInfo{{Id: b3Child, ParentId: b3Left, Name: "one", Kind: "folder"}}, NextCursor: "page-2"}
		if r.URL.Query().Get("cursor") == "" {
			hook(self.Load(), r, 1, first.Add(1))
		} else {
			hook(self.Load(), r, 2, second.Add(1))
			page = api.ReadMetadataResponse{Files: []api.FileInfo{{Id: b3Resource, ParentId: b3Left, Name: "two", Kind: "folder"}}}
		}
		_ = json.NewEncoder(w).Encode(page)
	})
	self.Store(f)
	_, stream, applied := b3StartScopes(t, f, requests)
	f.dirCache.Put("left", b3Left)
	f.dirCache.Put("right", b3Right)
	f.listWait = func(context.Context, time.Duration) bool { return true }
	return f, stream, applied, &first, &second
}

func bumpLeft(f *Fs) { f.dirCache.BumpDir(b3Left) }

// listPAcrossFileEvent sends a file.created in parent while page 2 is in
// flight; the listing must deliver every entry exactly once.
func listPAcrossFileEvent(t *testing.T, parent string) (first, second *atomic.Int32) {
	t.Helper()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	f, stream, applied, first, second := listRestartFixture(t, func(_ *Fs, r *http.Request, page, call int32) {
		if page == 2 && call == 1 {
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	})
	var mu sync.Mutex
	var got []string
	result := make(chan error, 1)
	go func() {
		result <- f.ListP(t.Context(), "left", func(list fs.DirEntries) error {
			mu.Lock()
			defer mu.Unlock()
			for _, entry := range list {
				got = append(got, entry.Remote())
			}
			return nil
		})
	}()
	b3Receive(t, entered)
	stream.send(t, b3Data(11, "file.created", "33333333-3333-4333-8333-000000000011", `"kind":"file","after":`+b3Location(parent, "new")))
	assert.False(t, b3Receive(t, applied).All)
	close(release)
	require.NoError(t, b3Receive(t, result))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"left/one", "left/two"}, got)
	id, ok := f.dirCache.Get("left/two")
	assert.True(t, ok)
	assert.Equal(t, b3Resource, id)
	return first, second
}

func TestListPIgnoresFileEventInOtherDirectory(t *testing.T) {
	first, second := listPAcrossFileEvent(t, b3Right)
	assert.EqualValues(t, 1, first.Load())
	assert.EqualValues(t, 1, second.Load())
}

func TestListPRestartsOnFileEventInSameDirectory(t *testing.T) {
	first, second := listPAcrossFileEvent(t, b3Left)
	assert.EqualValues(t, 2, first.Load())
	assert.EqualValues(t, 2, second.Load())
}

// Restarts back off 50, 100, 200 ms through the injected sleeper, and a
// cancelled sleep ends the listing at once.
func TestListPRestartBackoff(t *testing.T) {
	f, _, _, first, second := listRestartFixture(t, func(f *Fs, _ *http.Request, page, call int32) {
		if page == 2 && call <= 3 {
			bumpLeft(f)
		}
	})
	var waits []time.Duration
	f.listWait = func(_ context.Context, d time.Duration) bool {
		waits = append(waits, d)
		return true
	}
	sink := &b4LogCapture{}
	previous := slog.Default().Handler()
	fs.SetLogger(sink)
	t.Cleanup(func() { fs.SetLogger(previous) })
	cfg := fs.GetConfig(context.Background())
	oldLevel := cfg.LogLevel
	cfg.LogLevel = fs.LogLevelDebug
	t.Cleanup(func() { cfg.LogLevel = oldLevel })
	require.NoError(t, f.ListP(t.Context(), "left", func(fs.DirEntries) error { return nil }))
	logged := strings.Join(sink.messages(), "\n")
	assert.Contains(t, logged, "crossed a namespace event")
	assert.NotContains(t, logged, "left")
	assert.Equal(t, []time.Duration{50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}, waits)
	assert.EqualValues(t, 4, first.Load())

	ctx, cancel := context.WithCancel(t.Context())
	f.listWait = func(context.Context, time.Duration) bool {
		cancel()
		return false
	}
	first.Store(0)
	second.Store(0)
	err := f.ListP(ctx, "left", func(fs.DirEntries) error { return nil })
	require.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 1, first.Load())
}

// ListR fences each listed directory by its own counter.
func TestListRFencesEachListedDirectory(t *testing.T) {
	for _, tc := range []struct {
		dir     string
		wantErr bool
	}{{b3Right, false}, {b3Child, true}, {b3Left, true}} {
		f, _, _, _, _ := listRestartFixture(t, func(f *Fs, _ *http.Request, page, call int32) {
			if page == 2 && call == 1 {
				f.dirCache.BumpDir(tc.dir)
			}
		})
		err := f.ListR(t.Context(), "left", func(fs.DirEntries) error { return nil })
		if tc.wantErr {
			require.ErrorIs(t, err, dircache.ErrNamespaceChanged, tc.dir)
		} else {
			require.NoError(t, err, tc.dir)
		}
	}
}

// An event on every attempt exhausts --low-level-retries and returns
// ErrNamespaceChanged without delivering a partial listing.
func TestListPRestartBoundedUnderChurn(t *testing.T) {
	f, _, _, first, second := listRestartFixture(t, func(f *Fs, _ *http.Request, page, _ int32) {
		if page == 2 {
			bumpLeft(f)
		}
	})
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries = 4
	delivered := 0
	err := f.ListP(ctx, "left", func(list fs.DirEntries) error {
		delivered += len(list)
		return nil
	})
	require.ErrorIs(t, err, dircache.ErrNamespaceChanged)
	assert.Zero(t, delivered)
	assert.EqualValues(t, 4, first.Load())
	assert.EqualValues(t, 4, second.Load())
}

// Cancellation during a restarted listing returns the context error.
func TestListPRestartCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f, _, _, first, _ := listRestartFixture(t, func(f *Fs, _ *http.Request, page, call int32) {
		switch {
		case page == 2:
			bumpLeft(f)
		case call == 2:
			cancel()
		}
	})
	err := f.ListP(ctx, "left", func(fs.DirEntries) error { return nil })
	require.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 2, first.Load())
}

// aliasFixture serves two folders of two pages each: b3Left with a1 and a2,
// b3Right with b1 and b2. "left" starts as b3Left. hook runs before a page of
// b3Left is answered; it reports whether the folder is gone.
func aliasFixture(t *testing.T, hook func(f *Fs, page int32) (gone bool)) *Fs {
	t.Helper()
	var self atomic.Pointer[Fs]
	f, _ := b3StreamFixture(t, "", func(w http.ResponseWriter, r *http.Request) {
		parent, page := r.URL.Query().Get("parentId"), int32(1)
		if r.URL.Query().Get("cursor") != "" {
			page = 2
		}
		names := map[string]string{b3Left: "a", b3Right: "b"}
		if parent == b3Left && hook(self.Load(), page) {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		name := names[parent] + strconv.Itoa(int(page))
		reply := api.ReadMetadataResponse{Files: []api.FileInfo{{Id: name, ParentId: parent, Name: name, Kind: "folder"}}}
		if page == 1 {
			reply.NextCursor = "page-2"
		}
		_ = json.NewEncoder(w).Encode(reply)
	})
	self.Store(f)
	f.dirCache.Put("left", b3Left)
	f.listWait = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }
	return f
}

// A path that moves to another folder between or during pages, without a
// global bump, never yields entries of the old folder or a false "not found".
func TestListingReadsOneFolderAcrossRealias(t *testing.T) {
	for _, tc := range []struct {
		name string
		page int32
		gone bool
	}{{"between pages", 1, false}, {"during last page", 2, false}, {"old folder gone", 2, true}} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := func(t *testing.T) *Fs {
				return aliasFixture(t, func(f *Fs, page int32) bool {
					if page != tc.page {
						return false
					}
					f.dirCache.Put("left", b3Right)
					return tc.gone
				})
			}
			var got []string
			collect := func(list fs.DirEntries) error {
				for _, entry := range list {
					got = append(got, entry.Remote())
				}
				return nil
			}
			f := fixture(t)
			require.NoError(t, f.ListP(t.Context(), "left", collect))
			assert.Equal(t, []string{"left/b1", "left/b2"}, got)
			_, stale := f.dirCache.Get("left/a2")
			assert.False(t, stale)

			got = nil
			require.ErrorIs(t, fixture(t).ListR(t.Context(), "left", collect), dircache.ErrNamespaceChanged)
			assert.Empty(t, got)
		})
	}
}

// Dropping the counter of another directory, last bumped before the listing,
// restarts nothing.
func TestListPIgnoresUnrelatedCounterDrop(t *testing.T) {
	f, _, _, first, second := listRestartFixture(t, func(f *Fs, _ *http.Request, page, call int32) {
		if page == 2 && call == 1 {
			f.dirCache.Put("right", b3Mount)
		}
	})
	f.dirCache.BumpDir(b3Right)
	require.NoError(t, f.ListP(t.Context(), "left", func(fs.DirEntries) error { return nil }))
	assert.EqualValues(t, 1, first.Load())
	assert.EqualValues(t, 1, second.Load())
}

// Every page of the account root is read without a parent, and every page of
// a mounted root with its ID.
func TestListingRootParameters(t *testing.T) {
	for _, tc := range []struct{ root, parent string }{{"", ""}, {"left", b3Left}} {
		var parents []string
		f, _ := b3StreamFixture(t, tc.root, func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			if query.Has("name") {
				_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{{Id: b3Left, Name: "left", Kind: "folder"}}})
				return
			}
			parents = append(parents, query.Get("parentId"))
			page := api.ReadMetadataResponse{Files: []api.FileInfo{}}
			if query.Get("cursor") == "" {
				page.NextCursor = "page-2"
			}
			_ = json.NewEncoder(w).Encode(page)
		})
		require.NoError(t, f.ListP(t.Context(), "", func(fs.DirEntries) error { return nil }))
		require.NoError(t, f.ListR(t.Context(), "", func(fs.DirEntries) error { return nil }))
		assert.Equal(t, []string{tc.parent, tc.parent, tc.parent, tc.parent}, parents)
	}
}
