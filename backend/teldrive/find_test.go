package teldrive

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/lib/encoder"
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
	var requests atomic.Int32
	var gotName, gotParent, rawQuery string
	var f *Fs
	f = newFindTestFs(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		rawQuery = r.URL.RawQuery
		gotName = r.URL.Query().Get("name")
		gotParent = r.URL.Query().Get("parentId")
		_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{{Id: "f1", Name: f.opt.Enc.FromStandardName(leaf), Kind: "file"}}})
	})
	encoded := f.opt.Enc.FromStandardName(leaf)
	require.NotEqual(t, leaf, encoded)
	res, err := f.findObject(t.Context(), findParent, leaf)
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.Equal(t, "f1", res[0].Id)
	assert.Equal(t, int32(1), requests.Load())
	assert.Equal(t, encoded, gotName)
	assert.Equal(t, findParent, gotParent)
	assert.NotContains(t, rawQuery, "#")
	assert.NotContains(t, rawQuery, " ")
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
		{"root without parentId", rootID, "target.mkv", false},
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
				var resp api.ReadMetadataResponse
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
