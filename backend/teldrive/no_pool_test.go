package teldrive

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// no_pool is accepted for compatibility and never adds d=1 to requests.
func TestNoPoolAcceptedAsNoOp(t *testing.T) {
	info, err := fs.Find("teldrive")
	require.NoError(t, err)
	option := info.Options.Get("no_pool")
	require.NotNil(t, option)
	assert.True(t, option.Advanced)
	assert.Equal(t, false, option.Default)

	var mu sync.Mutex
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.RawQuery)
		mu.Unlock()
		switch {
		case r.URL.Path == "/api/v1/me":
			_, _ = io.WriteString(w, `{"userId":1}`)
		case r.URL.Path == "/api/v1/files":
			_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: []api.FileInfo{{Id: b3Child, Name: "file.bin", Kind: "file", Size: 5}}})
		case strings.HasPrefix(r.URL.Path, "/api/v1/files/"+b3Child+"/content"):
			_, _ = io.WriteString(w, "bytes")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	f, err := NewFs(t.Context(), "no-pool", "", configmap.Simple{"api_host": server.URL, "api_key": "fixture-key", "no_pool": "true"})
	require.NoError(t, err)
	o, err := f.NewObject(t.Context(), "file.bin")
	require.NoError(t, err)
	in, err := o.Open(t.Context())
	require.NoError(t, err)
	body, err := io.ReadAll(in)
	require.NoError(t, err)
	require.NoError(t, in.Close())
	assert.Equal(t, "bytes", string(body))

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, queries)
	for _, query := range queries {
		assert.NotContains(t, strings.Split(query, "&"), "d=1")
		assert.False(t, strings.HasPrefix(query, "d=") || strings.Contains(query, "&d="), query)
	}
}
