package teldrive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// proxyReplies are 404 and 410 answers that lack TelDrive's error.code.
var proxyReplies = map[string]http.HandlerFunc{
	"plain": http.NotFound,
	"empty": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) },
	"foreign JSON": func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"message":"no such upstream"}`)
	},
	"gone": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusGone) },
}

// A 404 that TelDrive did not send is retried, and never means that the file
// or folder is missing.
func TestProxy404IsTemporary(t *testing.T) {
	ops := map[string]func(ctx context.Context, f *Fs, o *Object) error{
		"list": func(ctx context.Context, f *Fs, _ *Object) error {
			return f.ListP(ctx, "dir", collectRemotes(new([]string)))
		},
		"root": func(ctx context.Context, f *Fs, _ *Object) error {
			return f.ListP(ctx, "", collectRemotes(new([]string)))
		},
		"listr": func(ctx context.Context, f *Fs, _ *Object) error {
			return f.ListR(ctx, "dir", collectRemotes(new([]string)))
		},
		"lookup": func(ctx context.Context, f *Fs, _ *Object) error { _, err := f.NewObject(ctx, "dir/file"); return err },
		"open": func(ctx context.Context, _ *Fs, o *Object) error {
			in, err := o.Open(ctx)
			if err == nil {
				err = in.Close()
			}
			return err
		},
		"hash":   func(ctx context.Context, _ *Fs, o *Object) error { _, err := o.Hash(ctx, telDriveHash); return err },
		"remove": func(ctx context.Context, _ *Fs, o *Object) error { return o.Remove(ctx) },
		"rmdir":  func(ctx context.Context, f *Fs, _ *Object) error { return f.Rmdir(ctx, "dir/empty") },
		"purge":  func(ctx context.Context, f *Fs, _ *Object) error { return f.Purge(ctx, "dir") },
		"mkdir":  func(ctx context.Context, f *Fs, _ *Object) error { return f.Mkdir(ctx, "dir/empty") },
		"move": func(ctx context.Context, f *Fs, _ *Object) error {
			return f.moveTo(ctx, "file-id", "file", "file", "dir-id", "other-id")
		},
		"shares": func(ctx context.Context, f *Fs, _ *Object) error {
			_, err := f.getFileShares(ctx, "file-id")
			return err
		},
		"abort": func(ctx context.Context, _ *Fs, o *Object) error {
			return (&objectChunkWriter{o: o, uploadInfo: &uploadInfo{uploadID: "upload"}}).Abort(ctx)
		},
	}
	rows := []api.FileInfo{
		{Id: "dir-id", Name: "dir", Kind: "folder"},
		{Id: "empty-id", ParentId: "dir-id", Name: "empty", Kind: "folder"},
		{Id: "file-id", ParentId: "dir-id", Name: "file", Kind: "file", Size: 5},
	}
	setup := func(t *testing.T, foreign http.HandlerFunc, failures int32) (*Fs, *Object, *atomic.Int32) {
		var requests atomic.Int32
		o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
			if requests.Add(1) <= failures {
				foreign(w, r)
				return
			}
			switch {
			case r.Method == http.MethodDelete || r.Method == http.MethodPatch:
				w.WriteHeader(http.StatusNoContent)
			case r.URL.Path == "/api/v1/files":
				reply := api.ReadMetadataResponse{Files: []api.FileInfo{}}
				q := r.URL.Query()
				for _, row := range rows {
					if row.ParentId == q.Get("parentId") && (q.Get("name") == "" || q.Get("name") == row.Name) {
						reply.Files = append(reply.Files, row)
					}
				}
				_ = json.NewEncoder(w).Encode(reply)
			case strings.HasSuffix(legacyContentPath(r.URL.Path), "/content"):
				_, _ = io.WriteString(w, "bytes")
			case r.URL.Path == "/api/v1/files/file-id":
				_, _ = io.WriteString(w, `{"id":"file-id","hash":{"algorithm":"blake3","value":"x"}}`)
			default:
				_, _ = io.WriteString(w, `{}`)
			}
		})
		o.fs.opt.PageSize = 100
		o.fs.listWait = noWait
		o.id, o.name, o.remote, o.parentId, o.size = "file-id", "file", "dir/file", "dir-id", 5
		return o.fs, o, &requests
	}
	for name, op := range ops {
		for kind, foreign := range proxyReplies {
			t.Run(name+"/"+kind, func(t *testing.T) {
				f, o, _ := setup(t, foreign, 2)
				require.NoError(t, op(t.Context(), f, o), "after two foreign answers")

				f, o, requests := setup(t, foreign, 1<<30)
				err := op(t.Context(), f, o)
				require.Error(t, err)
				assert.NotErrorIs(t, err, fs.ErrorObjectNotFound)
				assert.NotErrorIs(t, err, fs.ErrorDirNotFound)
				assert.ErrorContains(t, err, "a proxy before it")
				apiErr, ok := errors.AsType[*apiError](err)
				require.True(t, ok)
				assert.Equal(t, kind != "gone", apiErr.ServerIsAway(), "a listing waits")
				assert.EqualValues(t, fs.GetConfig(t.Context()).LowLevelRetries, requests.Load())
			})
		}
	}
}

// TelDrive's own 404 stays an immediate "not found".
func TestTelDrive404IsMissing(t *testing.T) {
	var requests atomic.Int32
	o := newUploadTestObject(t, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		apiErrorReply(w, http.StatusNotFound, "not_found")
	})
	o.id = "file-id"
	assert.ErrorIs(t, o.Remove(t.Context()), fs.ErrorObjectNotFound)
	_, err := o.fs.getFileShares(t.Context(), "file-id")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	assert.NoError(t, (&objectChunkWriter{o: o, uploadInfo: &uploadInfo{uploadID: "upload"}}).Abort(t.Context()))
	_, err = o.fs.findObject(t.Context(), "dir-id", "file")
	assert.ErrorIs(t, err, fs.ErrorObjectNotFound)
	apiErr, ok := errors.AsType[*apiError](err)
	require.True(t, ok)
	assert.False(t, apiErr.ServerIsAway())
	assert.NotContains(t, err.Error(), "proxy")
	assert.EqualValues(t, 4, requests.Load())
}

// Without an answer about the folders above it, a path is not known to be a
// folder: commands would report the file there as missing.
func TestNewFsReportsFailedLookup(t *testing.T) {
	for name, reply := range map[string]http.HandlerFunc{
		"proxy":   http.NotFound,
		"away":    func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
		"missing": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"items":[]}`) },
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/me" {
					_, _ = io.WriteString(w, `{"userId":1}`)
					return
				}
				reply(w, r)
			}))
			defer server.Close()
			ctx, ci := fs.AddConfig(t.Context())
			ci.LowLevelRetries = 1
			f, err := NewFs(ctx, "lookup", "a/b/film", configmap.Simple{"api_host": server.URL, "api_key": "test"})
			if name == "missing" {
				require.NoError(t, err)
				require.NotNil(t, f)
				return
			}
			_, ok := errors.AsType[*apiError](err)
			require.True(t, ok, err)
		})
	}
}

// An older server has no guarded upload route and answers a plain 404 or 405.
func TestGuardedDiscoveryDetectsOldServer(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusMethodNotAllowed} {
		var requests atomic.Int32
		o := newUploadTestObject(t, func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(status)
		})
		_, err := o.fs.discoverGuarded(t.Context())
		assert.ErrorIs(t, err, errGuardedUnavailable)
		assert.EqualValues(t, 1, requests.Load(), status)
	}
}
