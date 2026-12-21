package teldrive

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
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
