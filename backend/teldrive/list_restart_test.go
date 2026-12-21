package teldrive

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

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
	return f, stream, applied, &first, &second
}

func bumpRight(f *Fs) {
	f.dirCache.InvalidateNamespace(func(dircache.NamespaceView) fs.ChangeScope {
		return fs.ChangeScope{Parents: []string{"right"}}
	})
}

// A file event in another directory landing during page 2 restarts the
// listing, which then returns every entry exactly once.
func TestListPRestartsAfterUnrelatedEvent(t *testing.T) {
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
	stream.send(t, b3Data(11, "file.created", "33333333-3333-4333-8333-000000000011", `"kind":"file","after":`+b3Location(b3Right, "new")))
	assert.False(t, b3Receive(t, applied).All)
	close(release)
	require.NoError(t, b3Receive(t, result))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"left/one", "left/two"}, got)
	assert.EqualValues(t, 2, first.Load())
	assert.EqualValues(t, 2, second.Load())
	id, ok := f.dirCache.Get("left/two")
	assert.True(t, ok)
	assert.Equal(t, b3Resource, id)
}

// An event on every attempt exhausts --low-level-retries and returns
// ErrNamespaceChanged without delivering a partial listing.
func TestListPRestartBoundedUnderChurn(t *testing.T) {
	f, _, _, first, second := listRestartFixture(t, func(f *Fs, _ *http.Request, page, _ int32) {
		if page == 2 {
			bumpRight(f)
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
			bumpRight(f)
		case call == 2:
			cancel()
		}
	})
	err := f.ListP(ctx, "left", func(fs.DirEntries) error { return nil })
	require.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 2, first.Load())
}
