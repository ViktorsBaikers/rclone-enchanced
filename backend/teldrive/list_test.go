package teldrive

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestListRPaginates(t *testing.T) {
	pages := map[string]api.ReadMetadataResponse{
		"":   {Files: []api.FileInfo{{Id: "dir-id", Name: "sub", Kind: "folder"}}, NextCursor: "c2"},
		"c2": {Files: []api.FileInfo{{Id: "a-id", ParentId: "dir-id", Name: "a", Kind: "file", Size: 1}}, NextCursor: "c3"},
		"c3": {Files: []api.FileInfo{{Id: "b-id", Name: "b", Kind: "file", Size: 2}}},
	}
	var mu sync.Mutex
	var cursors []string
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, "/api/v1/files", r.URL.Path)
		assert.Equal(t, "recursive", q.Get("scope"))
		assert.Equal(t, "2", q.Get("limit"))
		assert.False(t, q.Has("parentId"))
		mu.Lock()
		cursors = append(cursors, q.Get("cursor"))
		mu.Unlock()
		page, ok := pages[q.Get("cursor")]
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(page)
	})
	f := o.fs
	f.opt.PageSize = 2
	var got []string
	require.NoError(t, f.ListR(context.Background(), "", func(entries fs.DirEntries) error {
		for _, entry := range entries {
			got = append(got, entry.Remote()+":"+strconv.FormatInt(entry.Size(), 10))
		}
		return nil
	}))
	sort.Strings(got)
	assert.Equal(t, []string{"b:2", "sub/a:1", "sub:0"}, got)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"", "c2", "c3"}, cursors)
}

// listings are all the ways to read a listing of the folder dir with the ID dir-id.
var listings = map[string]func(ctx context.Context, f *Fs) error{
	"ListP": func(ctx context.Context, f *Fs) error {
		return f.ListP(ctx, "dir", func(fs.DirEntries) error { return nil })
	},
	"ListR": func(ctx context.Context, f *Fs) error {
		return f.ListR(ctx, "dir", func(fs.DirEntries) error { return nil })
	},
	"findObject": func(ctx context.Context, f *Fs) error {
		_, err := f.findObject(ctx, "dir-id", "missing")
		return err
	},
	"trash": func(ctx context.Context, f *Fs) error {
		_, err := f.listFilesByParent(ctx, "dir-id", "trashed")
		return err
	},
}

// newListingFs answers each listing of dir-id with page, by its cursor. A page
// that is missing gets the 404 of the server. Path lookups find dir and top.
func newListingFs(t *testing.T, page map[string]string) *Fs {
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("name") == "dir" {
			_, _ = w.Write([]byte(`{"items":[{"id":"dir-id","name":"dir","kind":"folder"}]}`))
			return
		}
		answer, ok := page[q.Get("cursor")]
		if !ok {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		_, _ = w.Write([]byte(answer))
	})
	o.fs.listWait = noWait
	return o.fs
}

const firstPage = `{"items":[{"id":"a-id","parentId":"dir-id","name":"a","kind":"file"}],"nextCursor":"c2"}`

// An answer that does not say what is in the folder is an error, not an empty
// page, and so are pages without an end.
func TestListingAnswers(t *testing.T) {
	for name, list := range listings {
		for _, answer := range []string{
			`{}`, `null`, `{"items":null}`, `{"items":{}}`, `{"items":"x"}`, `[]`,
			`{"items":[null]}`, `{"items":[{"id":"b-id","kind":"file"}]}`, `{"items":[{"name":"b","kind":"file"}]}`,
			`{"error":{"code":"internal","message":"x"}}`,
			firstPage,
			`{"items":[],"nextCursor":"c1"}`,
		} {
			t.Run(name+"/"+answer, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				pages := map[string]string{"": firstPage, "c1": firstPage, "c2": answer}
				err := list(ctx, newListingFs(t, pages))
				require.Error(t, err)
				assert.NoError(t, ctx.Err(), "it does not end")
				assert.NotErrorIs(t, err, fs.ErrorDirNotFound)
				assert.NotErrorIs(t, err, fs.ErrorObjectNotFound)
			})
		}
		t.Run(name+"/empty", func(t *testing.T) {
			require.NoError(t, list(t.Context(), newListingFs(t, map[string]string{"": firstPage, "c2": `{"items":[]}`})))
		})
	}
	for _, answer := range []string{`{}`, `null`, `{"items":null}`} {
		assert.ErrorContains(t, newListingFs(t, map[string]string{"": answer}).Rmdir(t.Context(), "dir"), "no items", answer)
	}
}

// A 404 in the middle of a listing, or for a folder that its path still leads
// to, does not say that the folder is missing: a copy would take all its files
// for new ones and replace those that are there.
func TestListing404IsNotMissing(t *testing.T) {
	for name, list := range listings {
		t.Run(name, func(t *testing.T) {
			err := list(t.Context(), newListingFs(t, map[string]string{"": firstPage}))
			require.Error(t, err)
			assert.NotErrorIs(t, err, fs.ErrorDirNotFound)
			assert.NotErrorIs(t, err, fs.ErrorObjectNotFound)
		})
	}
	for _, name := range []string{"ListP", "ListR"} {
		assert.ErrorIs(t, listings[name](t.Context(), newListingFs(t, nil)), dircache.ErrNamespaceChanged, name)
	}
}

// An entry of a kind this version does not know is left out, and counts as an
// error so that a sync does not delete its copy.
func TestListingUnknownKind(t *testing.T) {
	page := map[string]string{"": `{"items":[{"id":"a-id","parentId":"dir-id","name":"a","kind":"file"},` +
		`{"id":"b-id","parentId":"dir-id","name":"b","kind":"link"},{"id":"c-id","parentId":"dir-id","name":"c","kind":"link"}]}`}
	countError := fs.CountError
	fs.CountError = func(ctx context.Context, err error) error { return accounting.Stats(ctx).Error(err) }
	defer func() { fs.CountError = countError }()
	for _, recursive := range []bool{false, true} {
		var logs bytes.Buffer
		previous := slog.Default().Handler()
		fs.SetLogger(slog.NewTextHandler(&logs, nil))
		defer fs.SetLogger(previous)
		ctx := accounting.WithStatsGroup(t.Context(), t.Name()+strconv.FormatBool(recursive))
		f := newListingFs(t, page)
		list := f.ListP
		if recursive {
			list = f.ListR
		}
		var got []string
		require.NoError(t, list(ctx, "dir", collectRemotes(&got)))
		assert.Equal(t, []string{"dir/a"}, got)
		assert.True(t, accounting.Stats(ctx).Errored())
		assert.Equal(t, 1, strings.Count(logs.String(), "2 entries are neither"), logs.String())
	}
	_, err := newListingFs(t, page).NewObject(t.Context(), "dir/b")
	require.Error(t, err)
	assert.NotErrorIs(t, err, fs.ErrorObjectNotFound)
}
