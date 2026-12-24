package teldrive

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const hashFixtureBody = "0123456789"

var hashFixtureTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// hashFixture lists files, serves their content and counts requests by kind.
type hashFixture struct {
	f     fs.Fs
	mu    sync.Mutex
	files []api.FileInfo
	seen  map[string]int
}

func newHashFixture(t *testing.T, files ...api.FileInfo) *hashFixture {
	t.Helper()
	x := &hashFixture{files: files, seen: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		x.mu.Lock()
		defer x.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		id, isFile := strings.CutPrefix(r.URL.Path, "/api/v1/files/")
		switch {
		case r.URL.Path == "/api/v1/me":
			_, _ = io.WriteString(w, `{"userId":1}`)
		case r.URL.Path == "/api/v1/files":
			x.seen["list"]++
			_ = json.NewEncoder(w).Encode(api.ReadMetadataResponse{Files: x.files})
		case isFile && strings.Contains(id, "/content"):
			x.seen["content"]++
			for _, file := range x.files {
				if strings.HasPrefix(id, file.Id+"/") && file.Hash != nil {
					w.Header().Set("ETag", `"`+file.Hash.Value+`"`)
				}
			}
			http.ServeContent(w, r, "", time.Time{}, strings.NewReader(hashFixtureBody))
		case isFile && r.Method == http.MethodGet:
			x.seen["metadata"]++
			for _, file := range x.files {
				if file.Id == id {
					_ = json.NewEncoder(w).Encode(file)
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":{"code":"not_found","message":"file not found"}}`)
		default:
			x.seen["other "+r.Method+" "+r.URL.Path]++
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	f, err := NewFs(context.Background(), "hashtest", "", configmap.Simple{"api_host": server.URL, "api_key": "test", "hash_enabled": "true"})
	require.NoError(t, err)
	x.f = f
	return x
}

func hashFixtureFile(id, hashValue string) api.FileInfo {
	info := api.FileInfo{Id: id, Name: id + ".mkv", Kind: "file", Size: int64(len(hashFixtureBody)), ModTime: hashFixtureTime, Status: "active"}
	if hashValue != "" {
		info.Hash = &api.FileHash{Algorithm: "blake3", Value: hashValue}
	}
	return info
}

func (x *hashFixture) requests(kind string) int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.seen[kind]
}

func (x *hashFixture) listed(t *testing.T) *Object {
	t.Helper()
	entries, err := x.f.List(context.Background(), "")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	return entries[0].(*Object)
}

func requireNoHash(t *testing.T, o fs.Object) {
	t.Helper()
	value, err := o.Hash(context.Background(), telDriveHash)
	require.ErrorIs(t, err, hash.ErrUnsupported)
	require.Empty(t, value)
}

func requireHash(t *testing.T, want string, o fs.Object) {
	t.Helper()
	value, err := o.Hash(context.Background(), telDriveHash)
	require.NoError(t, err)
	require.Equal(t, want, value)
}

func TestHashlessListedObjectDoesNotFetch(t *testing.T) {
	x := newHashFixture(t, hashFixtureFile("a", ""))
	ctx := context.Background()
	found, err := x.f.NewObject(ctx, "a.mkv")
	require.NoError(t, err)
	for name, o := range map[string]*Object{"listing": x.listed(t), "lookup": found.(*Object)} {
		t.Run(name, func(t *testing.T) {
			for range 2 {
				requireNoHash(t, o)
				requireOpenRange(t, o)
			}
			// The VFS cache drops cached data when this string changes.
			assert.Equal(t, "10,2026-01-02 03:04:05 +0000 UTC", fs.Fingerprint(ctx, o, false))
			assert.Zero(t, x.requests("metadata"))
		})
	}
}

func TestHashUnknownFetchedOnce(t *testing.T) {
	foreign := hashFixtureFile("foreign", "")
	foreign.Hash = &api.FileHash{Algorithm: "sha256", Value: "s1"}
	x := newHashFixture(t, hashFixtureFile("none", ""), hashFixtureFile("some", "h1"), foreign)
	f := x.f.(*Fs)
	for i, test := range []struct {
		o    *Object
		want string
	}{
		{&Object{fs: f, id: "none"}, ""},
		{&Object{fs: f, id: "some"}, "h1"},
	} {
		for range 2 {
			if test.want == "" {
				requireNoHash(t, test.o)
			} else {
				requireHash(t, test.want, test.o)
			}
		}
		assert.Equal(t, i+1, x.requests("metadata"))
	}
	// A listed hash the client cannot use is unknown, not absent.
	listed, err := f.newObjectWithInfo(context.Background(), "foreign.mkv", &foreign)
	require.NoError(t, err)
	requireHash(t, "s1", listed)
	assert.Equal(t, 3, x.requests("metadata"))
}

func TestHashFetchErrorIsNotRemembered(t *testing.T) {
	x := newHashFixture(t)
	o := &Object{fs: x.f.(*Fs), id: "late"}
	_, err := o.Hash(context.Background(), telDriveHash)
	require.Error(t, err)
	require.NotErrorIs(t, err, hash.ErrUnsupported)
	x.mu.Lock()
	x.files = []api.FileInfo{hashFixtureFile("late", "h1")}
	x.mu.Unlock()
	requireHash(t, "h1", o)
}

func TestReplacedObjectReportsNewHash(t *testing.T) {
	x := newHashFixture(t, hashFixtureFile("a", ""))
	requireNoHash(t, x.listed(t))
	x.mu.Lock()
	x.files = []api.FileInfo{hashFixtureFile("a", "h2")}
	x.mu.Unlock()
	replaced := x.listed(t)
	requireHash(t, "h2", replaced)
	assert.Equal(t, "10,2026-01-02 03:04:05 +0000 UTC,h2", fs.Fingerprint(context.Background(), replaced, false))
	assert.Zero(t, x.requests("metadata"))
}

func TestHashlessSizeMismatchIsNoRetry(t *testing.T) {
	x := newHashFixture(t, hashFixtureFile("a", ""), hashFixtureFile("b", "h1"))
	x.files[0].Size, x.files[1].Size = 12, 12
	for i, wantChanged := range []bool{true, false} {
		for name, options := range map[string][]fs.OpenOption{
			"full":  nil,
			"range": {&fs.RangeOption{Start: 3, End: 6}},
		} {
			t.Run(fmt.Sprintf("%s hashless=%v", name, wantChanged), func(t *testing.T) {
				o, err := x.f.(*Fs).newObjectWithInfo(context.Background(), "f", &x.files[i])
				require.NoError(t, err)
				rc, err := o.Open(context.Background(), options...)
				require.Error(t, err)
				assert.Nil(t, rc)
				assert.Equal(t, wantChanged, fserrors.IsNoRetryError(err))
				if wantChanged {
					assert.ErrorIs(t, err, errContentChanged)
				}
			})
		}
	}
}

func TestHashConcurrentWithOpenAndClone(t *testing.T) {
	x := newHashFixture(t, hashFixtureFile("a", "h1"))
	o := &Object{fs: x.f.(*Fs), remote: "a.mkv", id: "a", name: "a.mkv", size: int64(len(hashFixtureBody))}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			value, err := o.Hash(context.Background(), telDriveHash)
			assert.NoError(t, err)
			assert.Equal(t, "h1", value)
		})
		wg.Go(func() {
			rc, err := openRange(o)
			if assert.NoError(t, err) {
				assert.NoError(t, rc.Close())
			}
		})
		wg.Go(func() { _ = o.clone() })
	}
	wg.Wait()
	requireHash(t, "h1", o)
}

// An answer fetched for the old file must not become the state of the new one.
func TestHashFetchDoesNotOverwriteNewerInfo(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		_ = json.NewEncoder(w).Encode(hashFixtureFile("old", "h1"))
	})
	o.id = "old"
	done := make(chan string, 1)
	go func() {
		value, _ := o.Hash(context.Background(), telDriveHash)
		done <- value
	}()
	<-entered
	replacement := hashFixtureFile("new", "")
	o.applyFileInfo(&replacement) // would deadlock if Hash held the lock
	close(release)
	assert.Equal(t, "h1", <-done)
	requireNoHash(t, o)
}

// clone lists the fields by hand because the struct holds a mutex.
func TestObjectCloneCopiesEveryField(t *testing.T) {
	src := &Object{
		fs: &Fs{}, remote: "r", id: "i", size: 1, parentId: "p", name: "n", modTime: hashFixtureTime,
		mimeType: "m", hash: "h", hashKnown: true, generation: 2, guardedResult: &api.GuardedFileEntry{}, guardedEpoch: 3,
		lost: map[int64]lostBlock{1: {id: "i", err: fs.ErrorContentLost, until: hashFixtureTime}},
	}
	from, to := reflect.ValueOf(src).Elem(), reflect.ValueOf(src.clone()).Elem()
	for i := range from.NumField() {
		field := from.Type().Field(i)
		if field.Name == "mu" {
			continue
		}
		require.False(t, from.Field(i).IsZero(), "set %s in this test", field.Name)
		read := func(v reflect.Value) any {
			return reflect.NewAt(field.Type, unsafe.Pointer(v.Field(i).UnsafeAddr())).Elem().Interface()
		}
		assert.Equal(t, read(from), read(to), field.Name)
	}
}

func TestVFSOpenOfHashlessFilesSendsNoMetadataRequest(t *testing.T) {
	const files = 20
	var infos []api.FileInfo
	for i := range files {
		infos = append(infos, hashFixtureFile(fmt.Sprintf("f%02d", i), ""))
	}
	x := newHashFixture(t, infos...)
	oldCacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { _ = config.SetCacheDir(oldCacheDir) })
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeFull
	opt.PollInterval = 0
	v := vfs.New(context.Background(), x.f, &opt)
	t.Cleanup(v.Shutdown)
	for _, info := range infos {
		fh, err := v.OpenFile(info.Name, os.O_RDONLY, 0)
		require.NoError(t, err)
		body, err := io.ReadAll(fh)
		require.NoError(t, err)
		require.Equal(t, hashFixtureBody, string(body))
		require.NoError(t, fh.Close())
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	t.Logf("requests for %d VFS opens: %v", files, x.seen)
	assert.Zero(t, x.seen["metadata"])
	assert.Equal(t, files, x.seen["content"])
}
