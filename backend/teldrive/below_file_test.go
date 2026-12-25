package teldrive

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	_ "github.com/rclone/rclone/backend/alias"
	_ "github.com/rclone/rclone/backend/crypt"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/fstest/mockfs"
	"github.com/stretchr/testify/require"
)

// Commands on a path below a file must get a remote whose root is not there.
// fs.ErrorIsFile would promise a remote with that file.
func TestPathBelowFile(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/me":
			_, _ = io.WriteString(w, `{"userId":1}`)
		case r.Method == http.MethodGet && r.URL.Query().Get("name") == "film":
			_, _ = io.WriteString(w, `{"items":[{"id":"f1","name":"film","kind":"file"}]}`)
		case r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `{"items":[]}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	direct := `:teldrive,api_key=x,api_host="` + server.URL + `":`
	for name, remote := range map[string]string{
		"direct": direct,
		"alias":  `:alias,remote=` + "\x27" + direct + "\x27:",
		"crypt":  `:crypt,filename_encryption=off,password=` + obscure.MustObscure("x") + `,remote=` + "\x27" + direct + "\x27:",
	} {
		for _, root := range []string{"film/a", "film/a/b"} {
			t.Run(name+"/"+root, func(t *testing.T) {
				ctx, ci := fs.AddConfig(t.Context())
				ci.LowLevelRetries = 1
				f, err := cache.Get(ctx, remote+root)
				require.NoError(t, err) // deletefile stops here: not a file
				require.NotNil(t, f)
				// lsf
				require.Error(t, operations.ListJSON(ctx, f, "", &operations.ListJSONOpt{}, func(*operations.ListJSONItem) error { return nil }))
				// size
				_, _, _, err = operations.Count(ctx, f)
				require.Error(t, err)
				// copy
				src, err := mockfs.NewFs(ctx, "source", "", nil)
				require.NoError(t, err)
				src.(*mockfs.Fs).AddObject(object.NewMemoryObject("new", hashFixtureTime, []byte("x")))
				require.Error(t, sync.CopyDir(ctx, f, src, false))
			})
		}
	}
}
