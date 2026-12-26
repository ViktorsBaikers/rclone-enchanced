package teldrive

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	trashActiveDir = "22222222-2222-4222-8222-000000000001"
	trashRootItem  = "22222222-2222-4222-8222-000000000002"
	trashNested    = "22222222-2222-4222-8222-000000000003"
	trashMissing   = "22222222-2222-4222-8222-000000000004"
	trashRemote    = "22222222-2222-4222-8222-000000000005"
)

// trashFixture serves the folder root with one trashed file and one active folder
// that holds one trashed folder. Without a folder the server lists all of the
// trash that is not in a trashed folder. Listing pages split at the cursor; trashMissing
// answers 404 on restore and purge. listing404 makes every listing page 404.
func trashFixture(t *testing.T, root string, listing404 bool) (*Fs, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var calls []string
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		q := r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
			assert.Equal(t, "200", q.Get("limit"))
			calls = append(calls, "list:"+q.Get("parentId")+":"+q.Get("status")+":"+q.Get("cursor"))
			if listing404 {
				apiErrorReply(w, http.StatusNotFound, "not_found")
				return
			}
			page := api.ReadMetadataResponse{Files: []api.FileInfo{}}
			switch strings.TrimPrefix(q.Get("parentId"), trashRemote) + "/" + q.Get("status") + "/" + q.Get("cursor") {
			case "/trashed/":
				page.Files = []api.FileInfo{{Id: trashRootItem, Name: "gone.txt", Kind: "file"}}
				if !q.Has("parentId") {
					page.Files = append(page.Files, api.FileInfo{Id: trashNested, ParentId: trashActiveDir, Name: "old", Kind: "folder"})
				}
			case "/active/":
				page = api.ReadMetadataResponse{Files: []api.FileInfo{{Id: "f", Name: "keep.txt", Kind: "file"}}, NextCursor: "next"}
			case "/active/next":
				page.Files = []api.FileInfo{{Id: trashActiveDir, Name: "dir", Kind: "folder"}}
			case trashActiveDir + "/trashed/":
				page.Files = []api.FileInfo{{Id: trashNested, ParentId: trashActiveDir, Name: "old", Kind: "folder"}}
			case trashActiveDir + "/active/":
			default:
				apiErrorReply(w, http.StatusNotFound, "not_found")
				return
			}
			_ = json.NewEncoder(w).Encode(page)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/files/"+trashRootItem+"/restore":
			assert.NotEmpty(t, r.Header.Get("Idempotency-Key"))
			calls = append(calls, "restore:"+trashRootItem)
			_ = json.NewEncoder(w).Encode(api.FileInfo{Id: trashRootItem, Name: "gone.txt", Kind: "file"})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/files/"+trashRootItem+"/purge",
			r.Method == http.MethodDelete && r.URL.Path == "/api/v1/files/"+trashNested+"/purge":
			calls = append(calls, "purge:"+r.URL.Path[len("/api/v1/files/"):len(r.URL.Path)-len("/purge")])
			w.WriteHeader(http.StatusNoContent)
		default:
			calls = append(calls, r.Method+":"+r.URL.Path)
			apiErrorReply(w, http.StatusNotFound, "not_found")
		}
	})
	o.fs.dirCache = dircache.New("", root, o.fs)
	return o.fs, func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := append([]string(nil), calls...)
		calls = nil
		return out
	}
}

func TestTrashCommands(t *testing.T) {
	ctx := context.Background()
	listing := []string{
		"list:" + trashRemote + ":trashed:", "list:" + trashRemote + ":active:", "list:" + trashRemote + ":active:next",
		"list:" + trashActiveDir + ":trashed:", "list:" + trashActiveDir + ":active:",
	}

	t.Run("trash-list", func(t *testing.T) {
		f, calls := trashFixture(t, trashRemote, false)
		out, err := f.Command(ctx, "trash-list", nil, nil)
		require.NoError(t, err)
		var ids []string
		for _, entry := range out.([]api.FileInfo) {
			ids = append(ids, entry.Id)
		}
		assert.Equal(t, []string{trashRootItem, trashNested}, ids)
		assert.Equal(t, listing, calls())
		_, err = f.Command(ctx, "trash-list", []string{"x"}, nil)
		assert.Error(t, err)
		assert.Empty(t, calls())
	})

	t.Run("CleanUp", func(t *testing.T) {
		f, calls := trashFixture(t, trashRemote, false)
		require.NoError(t, f.CleanUp(ctx))
		assert.Equal(t, append(listing, "purge:"+trashRootItem, "purge:"+trashNested), calls())
	})

	t.Run("account root", func(t *testing.T) {
		f, calls := trashFixture(t, rootID, false)
		out, err := f.Command(ctx, "trash-list", nil, nil)
		require.NoError(t, err)
		assert.Len(t, out, 2)
		require.NoError(t, f.CleanUp(ctx))
		assert.Equal(t, []string{"list::trashed:", "list::trashed:", "purge:" + trashRootItem, "purge:" + trashNested}, calls())
	})

	t.Run("listing 404", func(t *testing.T) {
		f, calls := trashFixture(t, trashRemote, true)
		_, err := f.Command(ctx, "trash-list", nil, nil)
		assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
		assert.Equal(t, []string{"list:" + trashRemote + ":trashed:"}, calls())
		assert.ErrorIs(t, f.CleanUp(ctx), fs.ErrorObjectNotFound)
		assert.Equal(t, []string{"list:" + trashRemote + ":trashed:"}, calls())
	})

	t.Run("restore", func(t *testing.T) {
		f, calls := trashFixture(t, trashRemote, false)
		out, err := f.Command(ctx, "restore", []string{trashRootItem}, nil)
		require.NoError(t, err)
		assert.Equal(t, trashRootItem, out.(*api.FileInfo).Id)
		_, err = f.Command(ctx, "restore", []string{trashMissing}, nil)
		assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
		assert.Equal(t, []string{"restore:" + trashRootItem, "POST:/api/v1/files/" + trashMissing + "/restore"}, calls())
	})

	t.Run("purge", func(t *testing.T) {
		f, calls := trashFixture(t, trashRemote, false)
		_, err := f.Command(ctx, "purge", []string{trashRootItem}, nil)
		require.NoError(t, err)
		_, err = f.Command(ctx, "purge", []string{trashMissing}, nil)
		assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
		assert.Equal(t, []string{"purge:" + trashRootItem, "DELETE:/api/v1/files/" + trashMissing + "/purge"}, calls())
	})

	t.Run("argument validation", func(t *testing.T) {
		f, calls := trashFixture(t, trashRemote, false)
		for _, args := range [][]string{nil, {"a", "b"}, {"../x"}} {
			_, err := f.Command(ctx, "restore", args, nil)
			assert.Error(t, err)
			_, err = f.Command(ctx, "purge", args, nil)
			assert.Error(t, err)
		}
		_, err := f.Command(ctx, "empty-trash", nil, nil)
		assert.ErrorIs(t, err, fs.ErrorCommandNotFound)
		assert.Empty(t, calls())
	})
}
