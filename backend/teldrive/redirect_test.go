package teldrive

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/lib/rest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The API key stays with the host that the user configured, also when its
// answer sends the client to another one.
func TestRedirectKeepsKeyAtHome(t *testing.T) {
	var mu sync.Mutex
	var foreign, keys []string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		foreign = append(foreign, r.URL.Path)
		if key := r.Header.Get(apiKeyHeaderName); key != "" {
			keys = append(keys, r.Method+" "+r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"userId":1}`))
	}))
	defer other.Close()
	home := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "fixture-key", r.Header.Get(apiKeyHeaderName))
		status := http.StatusFound
		if r.Method == http.MethodGet {
			status = http.StatusTemporaryRedirect
		}
		http.Redirect(w, r, other.URL+r.URL.Path, status)
	}))
	defer home.Close()
	ctx := wrapContext(t)
	made, err := NewFs(ctx, "redirect", "", configmap.Simple{"api_key": "fixture-key", "api_host": home.URL, "upload_host": home.URL})
	require.NoError(t, err)
	f := made.(*Fs)
	_, err = (&Object{fs: f}).putUploadPart(ctx, &uploadInfo{uploadID: "upload"}, 1, bytes.NewReader([]byte("data")), 4)
	require.Error(t, err)
	f.readOrderedSSE(ctx, nil, &sseCursor{}, nil)

	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, foreign, "/api/v1/me")
	assert.Contains(t, foreign, "/api/v1/uploads/upload/parts/1")
	assert.NotContains(t, foreign, "/api/v1/events")
	assert.Empty(t, keys, "requests with the key at the other host")
}

// A host that wants the key after a redirect refuses it: the error says which
// address to use.
func TestRedirectRefusedNamesHost(t *testing.T) {
	refuse := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		apiErrorReply(w, http.StatusUnauthorized, "unauthorized")
	})
	other := httptest.NewServer(refuse)
	defer other.Close()
	home := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer home.Close()
	ctx := wrapContext(t)
	for host, redirected := range map[string]bool{home.URL: true, other.URL: false} {
		_, err := NewFs(ctx, "redirect", "", configmap.Simple{"api_key": "fixture-key", "api_host": host})
		var status *apiError
		require.ErrorAs(t, err, &status)
		assert.Equal(t, http.StatusUnauthorized, status.StatusCode)
		assert.Equal(t, redirected, strings.HasPrefix(err.Error(),
			"api_host redirects to "+other.URL+", which does not get the API key; use that address as api_host: "), err)
	}
}

// An answer from https can not move a request to http, not even on one host.
func TestRedirectRefusesDowngrade(t *testing.T) {
	ctx := wrapContext(t)
	to := func(address string) *http.Request {
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		require.NoError(t, err)
		return r
	}
	err := newClient(ctx).CheckRedirect(to("http://home/api"), []*http.Request{to("https://home/api")})
	require.ErrorIs(t, err, rest.ErrHTTPSDowngrade)
	again, _ := shouldRetry(ctx, &http.Response{StatusCode: http.StatusFound}, &url.Error{Op: "Get", URL: "https://home/api", Err: err})
	assert.False(t, again)
}
