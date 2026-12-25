package teldrive

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// placeServer is a moveServer that also completes uploads and copies files.
// The upload ID says where the file goes.
type placeServer struct {
	*moveServer
	placed  int    // completions and copies that arrived
	between func() // runs after the first change request, before its answer
}

func newPlaceServer(t *testing.T, paths ...string) *placeServer {
	s := &placeServer{moveServer: newMoveServer(t, paths...)}
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

func (s *placeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, action, _ := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/api/v1/uploads/"), "/api/v1/files/"), "/")
	switch action {
	case "complete":
		var manifest api.UploadCompleteRequest
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&manifest))
		parent, name, _ := strings.Cut(id, "_")
		s.put(w, parent, name, true, manifest.Hash)
	case "copy":
		var body api.FileCopy
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		s.put(w, body.ParentId, body.Name, false, nil)
	default:
		s.moveServer.ServeHTTP(w, r)
		if action == "move" || r.Method == http.MethodPatch {
			s.mu.Lock()
			between := s.between
			s.between = nil
			s.mu.Unlock()
			if between != nil {
				between()
			}
		}
	}
}

func (s *placeServer) put(w http.ResponseWriter, parent, name string, replace bool, hash *api.FileHash) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.placed++
	if old := s.child(parent, name); old != nil {
		if !replace {
			apiErrorReply(w, http.StatusConflict, "conflict")
			return
		}
		old.Status = "deletion_pending"
	}
	file := &api.FileInfo{Id: uuid.NewString(), ParentId: parent, Name: name, Kind: "file", Status: "active", Hash: hash}
	s.files[file.Id] = file
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"id": file.Id, "parentId": parent, "name": name, "kind": "file", "status": "active", "size": 0, "hash": hash})
}

// upload completes an upload of an empty file.
func (s *placeServer) upload(ctx context.Context, f *Fs, directoryID, leaf string) error {
	_, err := (&Object{fs: f}).completeUpload(ctx, &uploadInfo{
		uploadID: directoryID + "_" + leaf, dir: directoryID, fileName: leaf, chunkSize: 16 << 20,
		source: object.NewStaticObjectInfo(leaf, time.Now(), 0, true, nil, nil),
	})
	return err
}

// placers are the requests that can put an entry in dir with the name leaf.
var placers = map[string]func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error{
	"upload": func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error {
		return s.upload(ctx, f, s.folder(dir), leaf)
	},
	"copy": func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error {
		src, err := f.NewObject(ctx, "other/one")
		if err == nil {
			_, err = f.Copy(ctx, src, dir+"/"+leaf)
		}
		return err
	},
	"move": func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error {
		src, err := f.NewObject(ctx, "other/one")
		if err == nil {
			_, err = f.Move(ctx, src, dir+"/"+leaf)
		}
		return err
	},
	"mkdir": func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error {
		_, err := f.CreateDir(ctx, s.folder(dir), leaf)
		return err
	},
}

// Between the two requests of a move from src/a to dst/b the file is dst/a, or
// src/b if dst/a exists. What arrives there now comes after the move, even
// from another remote.
func TestPlaceOfEntryOnItsWay(t *testing.T) {
	for name, put := range placers {
		for _, taken := range []bool{false, true} {
			t.Run(fmt.Sprint(name, " taken ", taken), func(t *testing.T) {
				ctx := moveContext(t)
				s := newPlaceServer(t, "src/a", "dst/", "other/one")
				dir, leaf := "dst", "a"
				if taken {
					s.add("dst/a")
					dir, leaf = "src", "b"
				}
				f, other := s.remote(ctx, ""), s.remote(ctx, "")
				src, err := f.NewObject(ctx, "src/a")
				require.NoError(t, err)
				done := make(chan error, 1)
				s.between = func() {
					go func() { done <- put(ctx, s, other, dir, leaf) }()
					select {
					case err := <-done:
						done <- err
					case <-time.After(300 * time.Millisecond):
					}
				}
				_, err = f.Move(ctx, src, "dst/b")
				assert.NoError(t, err)
				assert.NoError(t, <-done)
				s.mu.Lock()
				defer s.mu.Unlock()
				moved := s.files[src.(*Object).id]
				assert.Equal(t, "active b", moved.Status+" "+moved.Name)
				assert.NotNil(t, s.child(s.add(dir+"/"), leaf))
			})
		}
	}
}

// Who looks for an entry while another one passes that name does not get that one.
func TestPlaceLookupOfEntryOnItsWay(t *testing.T) {
	for _, taken := range []bool{false, true} {
		t.Run(fmt.Sprint("taken ", taken), func(t *testing.T) {
			ctx := moveContext(t)
			s := newPlaceServer(t, "src/a/one", "src/f", "dst/")
			folder, file := "dst/a", "dst/f"
			if taken {
				s.add("dst/a/")
				s.add("dst/f")
				folder, file = "src/b", "src/g"
			}
			f := s.remote(ctx, "")
			moved := s.folder("src/a")
			var g errgroup.Group
			look := func(call func() error) func() {
				return func() {
					done := make(chan struct{})
					g.Go(func() error { defer close(done); return call() })
					select {
					case <-done:
					case <-time.After(300 * time.Millisecond):
					}
				}
			}
			s.between = look(func() error { return f.Mkdir(ctx, folder) })
			require.NoError(t, f.DirMove(ctx, f, "src/a", "dst/b"))
			require.NoError(t, g.Wait())
			id, err := f.dirCache.FindDir(ctx, folder, false)
			require.NoError(t, err)
			assert.NotEqual(t, moved, id)

			one, err := f.NewObject(ctx, "src/f")
			require.NoError(t, err)
			s.between = look(func() error {
				if _, err := f.NewObject(ctx, file); err != fs.ErrorObjectNotFound {
					return fmt.Errorf("found the file on its way: %w", err)
				}
				return nil
			})
			_, err = f.Move(ctx, one, "dst/g")
			require.NoError(t, err)
			require.NoError(t, g.Wait())
		})
	}
}

// A listing between the two requests does not make the folder known by that name.
func TestPlaceListingOfFolderOnItsWay(t *testing.T) {
	ctx := moveContext(t)
	s := newPlaceServer(t, "src/a/one", "dst/")
	f := s.remote(ctx, "")
	s.between = func() {
		_, err := f.List(ctx, "dst")
		assert.NoError(t, err)
	}
	require.NoError(t, f.DirMove(ctx, f, "src/a", "dst/b"))
	_, err := f.dirCache.FindDir(ctx, "dst/a", false)
	assert.ErrorIs(t, err, fs.ErrorDirNotFound)
}

func TestPlaceWaitIsCancelled(t *testing.T) {
	placers := map[string]func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error{
		"guarded upload": func(ctx context.Context, s *placeServer, f *Fs, dir, leaf string) error {
			_, err := (&Object{fs: f}).completeUpload(ctx, &uploadInfo{
				uploadID: "id", dir: s.folder(dir), fileName: leaf, chunkSize: 16 << 20, guarded: &guardedIntent{},
				source: object.NewStaticObjectInfo(leaf, time.Now(), 0, true, nil, nil),
			})
			return err
		},
		"upload": placers["upload"], "copy": placers["copy"], "move": placers["move"], "mkdir": placers["mkdir"],
	}
	for name, put := range placers {
		t.Run(name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newPlaceServer(t, "dst/", "other/one")
			f := s.remote(ctx, "")
			unlock, err := places.lock(ctx, f.place(s.folder("dst"), "a"))
			require.NoError(t, err)
			waiting, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, put(waiting, s, f, "dst", "a"), context.DeadlineExceeded)
			assert.Zero(t, s.placed+s.changes)
			s.requireFiles("other/one")
			unlock()
			if name != "guarded upload" {
				require.NoError(t, put(ctx, s, f, "dst", "a"))
			}
		})
	}
}

// Each move goes to the place that another one passes, and uploads complete at
// the other places that they pass.
func TestPlaceCrossingMoves(t *testing.T) {
	const pairs = 100
	ctx, cancel := context.WithTimeout(moveContext(t), 2*time.Minute)
	defer cancel()
	s := newPlaceServer(t)
	for i := range pairs {
		s.add(fmt.Sprintf("a/x%d", i))
		s.add(fmt.Sprintf("c/y%d", i))
	}
	s.add("b/")
	f := s.remote(ctx, "")
	ids := map[string]string{}
	var mu sync.Mutex
	var g errgroup.Group
	g.SetLimit(16)
	move := func(from, to string) error {
		src, err := f.NewObject(ctx, from)
		if err != nil {
			return err
		}
		mu.Lock()
		ids[to] = src.(*Object).id
		mu.Unlock()
		_, err = f.Move(ctx, src, to)
		return err
	}
	for i := range pairs {
		x, y := fmt.Sprintf("x%d", i), fmt.Sprintf("y%d", i)
		g.Go(func() error { return move("a/"+x, "b/"+y) })
		g.Go(func() error { return move("c/"+y, "b/"+x) })
		g.Go(func() error { return s.upload(ctx, f, s.folder("a"), y) })
		g.Go(func() error { return s.upload(ctx, f, s.folder("c"), x) })
	}
	require.NoError(t, g.Wait())
	var want []string
	for i := range pairs {
		want = append(want, fmt.Sprintf("b/x%d", i), fmt.Sprintf("b/y%d", i), fmt.Sprintf("a/y%d", i), fmt.Sprintf("c/x%d", i))
	}
	s.requireFiles(want...)
	for to, id := range ids {
		assert.Equal(t, "active "+to[2:], s.files[id].Status+" "+s.files[id].Name)
	}
	assert.Empty(t, places.held)
}

func (s *placeServer) folder(name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.add(name + "/")
}
