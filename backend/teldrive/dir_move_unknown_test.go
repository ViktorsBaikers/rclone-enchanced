package teldrive

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/chunker"
	"github.com/rclone/rclone/backend/crypt"
	"github.com/rclone/rclone/backend/hasher"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/operations"
	fssync "github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// moveOutcome says what the server does with one move or rename request.
type moveOutcome int

const (
	moveWorks  moveOutcome = iota
	moveLost               // applied, but the client gets a 503
	moveFailed             // not applied, the client gets a 503
)

// moveServer is a stateful catalog with the move, rename and trash rules of
// the real server. It ignores the Idempotency-Key of a move, as the server does.
type moveServer struct {
	t       *testing.T
	url     string
	mu      sync.Mutex
	files   map[string]*api.FileInfo
	deletes int
	changes int
	outcome func(change int) moveOutcome // by 1-based move or rename request
	twins   map[string]string            // other names that a lookup accepts for an entry
}

func newMoveServer(t *testing.T, paths ...string) *moveServer {
	s := &moveServer{t: t, files: map[string]*api.FileInfo{}}
	for _, p := range paths {
		s.add(p)
	}
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

// add creates p and its parents; a trailing slash makes a folder.
func (s *moveServer) add(p string) string {
	parent := ""
	parts := strings.Split(strings.TrimSuffix(p, "/"), "/")
	for i, name := range parts {
		if file := s.child(parent, name); file != nil {
			parent = file.Id
			continue
		}
		file := &api.FileInfo{Id: uuid.NewString(), ParentId: parent, Name: name, Kind: "folder", Status: "active", ModTime: time.Unix(1, 0)}
		if i == len(parts)-1 && !strings.HasSuffix(p, "/") {
			file.Kind, file.Size = "file", int64(len(name))
		}
		s.files[file.Id] = file
		parent = file.Id
	}
	return parent
}

func (s *moveServer) child(parent, name string) *api.FileInfo {
	for _, file := range s.files {
		if file.Status == "active" && file.ParentId == parent && file.Name == name {
			return file
		}
	}
	return nil
}

// relocate is a move or rename made by another client.
func (s *moveServer) relocate(id, parent, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.files[id].ParentId, s.files[id].Name = parent, name
}

func (s *moveServer) setOutcome(outcome func(int) moveOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changes, s.outcome = 0, outcome
}

// requireFiles checks that the active files are exactly want, once each.
func (s *moveServer) requireFiles(want ...string) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var got []string
	for _, file := range s.files {
		if file.Kind != "file" || file.Status != "active" {
			continue
		}
		p := file.Name
		for parent := file.ParentId; parent != ""; parent = s.files[parent].ParentId {
			p = path.Join(s.files[parent].Name, p)
		}
		got = append(got, p)
	}
	require.ElementsMatch(s.t, want, got)
	require.Zero(s.t, s.deletes, "delete requests")
}

func (s *moveServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/api/v1/me" {
		_, _ = io.WriteString(w, `{"userId":1}`)
		return
	}
	query := r.URL.Query()
	if r.URL.Path == "/api/v1/files" {
		parent := query.Get("parentId")
		if dir := s.files[parent]; parent != "" && (dir == nil || dir.Status != "active") {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		page := api.ReadMetadataResponse{Files: []api.FileInfo{}}
		for _, file := range s.files {
			if file.Status == "active" && file.ParentId == parent && (!query.Has("name") || file.Name == query.Get("name")) {
				page.Files = append(page.Files, *file)
			}
		}
		if twin := s.child(parent, s.twins[query.Get("name")]); twin != nil {
			file := *twin
			file.Name = query.Get("name")
			page.Files = append(page.Files, file)
		}
		_ = json.NewEncoder(w).Encode(page)
		return
	}
	if r.URL.Path == "/api/v1/folders" {
		var body api.FolderCreateRequest
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		if s.child(body.ParentId, body.Name) != nil {
			apiErrorReply(w, http.StatusConflict, "conflict")
			return
		}
		file := &api.FileInfo{Id: uuid.NewString(), ParentId: body.ParentId, Name: body.Name, Kind: "folder", Status: "active"}
		s.files[file.Id] = file
		_ = json.NewEncoder(w).Encode(file)
		return
	}
	id, action, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/api/v1/files/"), "/")
	file := s.files[id]
	if file == nil || file.Status != "active" && r.Method != http.MethodGet {
		apiErrorReply(w, http.StatusNotFound, "not_found")
		return
	}
	parent, name := file.ParentId, file.Name
	switch {
	case r.Method == http.MethodGet && action == "":
		_ = json.NewEncoder(w).Encode(file)
		return
	case r.Method == http.MethodDelete && action == "":
		s.deletes++
		s.trash(id)
		w.WriteHeader(http.StatusNoContent)
		return
	case r.Method == http.MethodPost && action == "copy":
		apiErrorReply(w, http.StatusConflict, "conflict")
		return
	case r.Method == http.MethodPost && action == "move":
		var body api.MoveFileRequest
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		parent = body.ParentId
	case r.Method == http.MethodPatch && action == "":
		var body api.UpdateFileInformation
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		if body.ModTime != nil {
			file.ModTime = *body.ModTime
		}
		name = cmp.Or(body.Name, name)
	default:
		s.t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.changes++
	outcome := moveWorks
	if s.outcome != nil {
		outcome = s.outcome(s.changes)
	}
	if outcome != moveFailed {
		if other := s.child(parent, name); other != nil && other.Id != id {
			apiErrorReply(w, http.StatusConflict, "conflict")
			return
		}
		for ancestor := parent; ancestor != ""; ancestor = s.files[ancestor].ParentId {
			if ancestor == id {
				apiErrorReply(w, http.StatusConflict, "conflict")
				return
			}
		}
		file.ParentId, file.Name = parent, name
		file.Generation++
	}
	if outcome != moveWorks {
		apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
		return
	}
	_ = json.NewEncoder(w).Encode(file)
}

func (s *moveServer) trash(id string) {
	s.files[id].Status = "trashed"
	for _, file := range s.files {
		if file.ParentId == id && file.Status == "active" {
			s.trash(file.Id)
		}
	}
}

// moveContext allows two low-level attempts, so one unknown step takes two
// lost answers.
func moveContext(t *testing.T) context.Context {
	ctx, ci := fs.AddConfig(accounting.WithStatsGroup(t.Context(), t.Name()))
	ci.LowLevelRetries = 2
	return ctx
}

func (s *moveServer) remote(ctx context.Context, root string) *Fs {
	s.t.Helper()
	f, err := NewFs(ctx, "move-loopback", root, configmap.Simple{"api_host": s.url, "api_key": "fixture-key"})
	require.NoError(s.t, err)
	return f.(*Fs)
}

// loseChanges loses the answers to the changes from first to last.
func loseChanges(first, last int) func(int) moveOutcome {
	return func(change int) moveOutcome {
		if change >= first && change <= last {
			return moveLost
		}
		return moveWorks
	}
}

// Retrying "rclone move" on the same remotes, as the command loop does, after
// the server applied a folder move but every answer was lost.
func TestMoveDirRetryAfterUnknownMove(t *testing.T) {
	for _, tc := range []struct {
		name, src, dst string
		first, last    int
	}{
		{"rename", "dirA", "dirB", 1, 2},
		{"rename subfolder", "top/dirA", "top/dirB", 1, 2},
		{"move", "dirA", "other/dirA", 1, 2},
		{"move then rename, move lost", "dirA", "other/dirB", 1, 2},
		{"move then rename, rename lost and rolled back", "dirA", "other/dirB", 2, 3},
		{"move then rename, rename and rollback lost", "dirA", "other/dirB", 2, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, tc.src+"/one", tc.src+"/sub/two", "other/")
			src, dst := s.remote(ctx, tc.src), s.remote(ctx, tc.dst)
			s.setOutcome(loseChanges(tc.first, tc.last))
			require.Error(t, fssync.MoveDir(ctx, dst, src, false, false))
			err := fssync.MoveDir(ctx, dst, src, false, false)
			s.requireFiles(tc.dst+"/one", tc.dst+"/sub/two")
			require.NoError(t, err)
		})
	}
}

// The same through one remote that holds both folders, as a mount renames.
func TestDirMoveRetryAfterUnknownMove(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "dirA/one", "dirA/sub/two")
	f := s.remote(ctx, "")
	_, err := f.List(ctx, "dirA")
	require.NoError(t, err)
	s.setOutcome(loseChanges(1, 2))
	require.Error(t, operations.DirMove(ctx, f, "dirA", "dirB"))
	_, cached := f.dirCache.Get("dirA")
	assert.False(t, cached, "source alias survives an unknown move")
	_, err = f.List(ctx, "dirA")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	err = operations.DirMove(ctx, f, "dirA", "dirB")
	s.requireFiles("dirB/one", "dirB/sub/two")
	require.NoError(t, err)
}

// Whatever the outcome, both remotes resolve both paths again.
func TestDirMoveForgetsPathsOnBothRemotes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome moveOutcome
	}{{"works", moveWorks}, {"lost", moveLost}, {"failed", moveFailed}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, "dirA/sub/one", "other/")
			src, dst := s.remote(ctx, "dirA"), s.remote(ctx, "")
			for _, dir := range []string{"dirA/sub", "other"} {
				_, err := dst.dirCache.FindDir(ctx, dir, false)
				require.NoError(t, err)
			}
			s.setOutcome(func(int) moveOutcome { return tc.outcome })
			err := dst.DirMove(ctx, src, "", "dirB")
			require.Equal(t, tc.outcome == moveWorks, err == nil)
			for _, dir := range []string{"dirA", "dirA/sub", "dirB"} {
				_, cached := dst.dirCache.Get(dir)
				assert.False(t, cached, dir)
			}
			_, cached := dst.dirCache.Get("other")
			assert.True(t, cached, "unrelated alias")
			_, err = src.List(ctx, "")
			if tc.outcome == moveFailed {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, fs.ErrorDirNotFound)
			}
		})
	}
}

func TestMoveDirRetryAfterFailedMove(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "dirA/one", "dirA/sub/two")
	src, dst := s.remote(ctx, "dirA"), s.remote(ctx, "dirB")
	s.setOutcome(func(change int) moveOutcome {
		if change <= 2 {
			return moveFailed
		}
		return moveWorks
	})
	require.Error(t, fssync.MoveDir(ctx, dst, src, false, false))
	s.requireFiles("dirA/one", "dirA/sub/two")
	require.NoError(t, fssync.MoveDir(ctx, dst, src, false, false))
	s.requireFiles("dirB/one", "dirB/sub/two")
}

func TestDirMoveOntoOtherFolder(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "dirA/one", "dirB/two")
	src, dst := s.remote(ctx, "dirA"), s.remote(ctx, "dirB")
	require.Equal(t, fs.ErrorDirExists, dst.DirMove(ctx, src, "", ""))
	s.requireFiles("dirA/one", "dirB/two")

	// A source created again after a lost answer is a different folder.
	s = newMoveServer(t, "dirA/one")
	src, dst = s.remote(ctx, "dirA"), s.remote(ctx, "dirB")
	s.setOutcome(loseChanges(1, 2))
	require.Error(t, dst.DirMove(ctx, src, "", ""))
	s.mu.Lock()
	s.add("dirA/new")
	s.mu.Unlock()
	require.Equal(t, fs.ErrorDirExists, dst.DirMove(ctx, src, "", ""))
	require.NoError(t, fssync.MoveDir(ctx, dst, src, false, false))
	s.requireFiles("dirB/one", "dirB/new")
}

// Another client renamed the folder, so one of the two remotes is stale and
// both paths lead to one folder.
func TestMoveDirWithStaleRemote(t *testing.T) {
	t.Run("source", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "dirA/one")
		src := s.remote(ctx, "dirA")
		s.relocate(s.child("", "dirA").Id, "", "dirB")
		dst := s.remote(ctx, "dirB")
		err := fssync.MoveDir(ctx, dst, src, false, false)
		s.requireFiles("dirB/one")
		require.NoError(t, err)
	})
	t.Run("destination", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "dirB/one")
		dst := s.remote(ctx, "dirB")
		s.relocate(s.child("", "dirB").Id, "", "dirA")
		src := s.remote(ctx, "dirA")
		err := fssync.MoveDir(ctx, dst, src, false, false)
		s.requireFiles("dirB/one")
		require.NoError(t, err)
	})
	t.Run("filtered, so file by file", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "dirA/one")
		src := s.remote(ctx, "dirA")
		s.relocate(s.child("", "dirA").Id, "", "dirB")
		dst := s.remote(ctx, "dirB")
		dst.features.DirMove = nil
		err := fssync.MoveDir(ctx, dst, src, false, false)
		s.requireFiles("dirB/one")
		require.NoError(t, err)
	})
}

// A file move whose answer was lost, retried with the source object the caller
// still holds: the destination is that same file and must not be replaced.
func TestFileMoveRetryAfterUnknownMove(t *testing.T) {
	for _, tc := range []struct {
		name, dst   string
		first, last int
	}{
		{"rename", "left/b", 1, 2},
		{"move", "right/a", 1, 2},
		{"move then rename, move lost", "right/b", 1, 2},
		{"move then rename, all lost", "right/b", 2, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, "left/a", "right/")
			f := s.remote(ctx, "")
			src, err := f.NewObject(ctx, "left/a")
			require.NoError(t, err)
			s.setOutcome(loseChanges(tc.first, tc.last))
			_, err = operations.Move(ctx, f, nil, tc.dst, src)
			require.Error(t, err)
			dst, _ := f.NewObject(ctx, tc.dst)
			_, err = operations.Move(ctx, f, dst, tc.dst, src)
			s.requireFiles(tc.dst)
			require.NoError(t, err)
		})
	}
	t.Run("copy and delete", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "left/a", "right/")
		f := s.remote(ctx, "")
		src, err := f.NewObject(ctx, "left/a")
		require.NoError(t, err)
		s.setOutcome(loseChanges(1, 2))
		_, err = operations.Move(ctx, f, nil, "right/a", src)
		require.Error(t, err)
		dst, err := f.NewObject(ctx, "right/a")
		require.NoError(t, err)
		f.features.Move = nil
		_, err = operations.Move(ctx, f, dst, "right/a", src)
		s.requireFiles("right/a")
		require.NoError(t, err)
	})
	t.Run("copy and delete with a name transform", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "left/a", "right/")
		f := s.remote(ctx, "")
		src, err := f.NewObject(ctx, "left/a")
		require.NoError(t, err)
		s.relocate(src.(*Object).id, s.child("", "right").Id, "b")
		dst, err := f.NewObject(ctx, "right/b")
		require.NoError(t, err)
		f.features.Move = nil
		fs.GetConfig(ctx).NameTransform = []string{"file,regex=a/b"}
		sink := &b4LogCapture{}
		previous := slog.Default().Handler()
		fs.SetLogger(sink)
		defer fs.SetLogger(previous)
		_, err = operations.Move(ctx, f, dst, "right/a", src)
		s.requireFiles("right/b")
		require.NoError(t, err)
		assert.Contains(t, strings.Join(sink.messages(), "\n"), "same file")
	})
	t.Run("whole command", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "left/a", "right/b")
		src, dst := s.remote(ctx, "left"), s.remote(ctx, "right")
		s.setOutcome(loseChanges(1, 2))
		require.Error(t, fssync.MoveDir(ctx, dst, src, false, false))
		require.NoError(t, fssync.MoveDir(ctx, dst, src, false, false))
		s.requireFiles("right/a", "right/b")
	})
}

func TestVFSRenameRetryAfterUnknownMove(t *testing.T) {
	for _, tc := range []struct{ name, src, dst, file string }{
		{"file", "left/a", "right/a", "right/a"},
		{"folder", "left", "right/left", "right/left/a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, "left/a", "right/")
			f := s.remote(ctx, "")
			opt := vfscommon.Opt
			opt.PollInterval = 0
			v := vfs.New(ctx, f, &opt)
			t.Cleanup(v.Shutdown)
			_, err := v.Stat("left/a")
			require.NoError(t, err)
			s.setOutcome(loseChanges(1, 2))
			require.Error(t, v.Rename(tc.src, tc.dst))
			err = v.Rename(tc.src, tc.dst)
			s.requireFiles(tc.file)
			require.NoError(t, err)
		})
	}
}

// A failed move is forgotten once the folder was moved another way.
func TestDirMoveForgetsFailureAfterOtherMove(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "top/x/one", "other/")
	f := s.remote(ctx, "")
	s.setOutcome(func(int) moveOutcome { return moveFailed })
	require.Error(t, f.DirMove(ctx, f, "top/x", "other/y"))
	s.setOutcome(nil)
	require.NoError(t, f.DirMove(ctx, f, "top/x", "other/x"))
	require.ErrorIs(t, f.DirMove(ctx, f, "top/x", "other/y"), fs.ErrorDirNotFound)
	s.requireFiles("other/x/one")
}

// The parent of the destination was renamed by another client, so its old
// path leads to the source folder until the remote resolves it again.
func TestDirMoveWithStaleParent(t *testing.T) {
	for _, tc := range []struct{ name, srcRoot, src, dstRoot, dst string }{
		{"one remote", "", "top2/dirA", "", "top/dirA"},
		{"two remotes", "top2", "dirA", "", "top/dirA"},
		{"two roots", "top2/dirA", "", "top/dirA", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, "top/dirA/one")
			dst := s.remote(ctx, tc.dstRoot)
			_, err := dst.List(ctx, tc.dst)
			require.NoError(t, err)
			s.relocate(s.child("", "top").Id, "", "top2")
			src := dst
			if tc.srcRoot != tc.dstRoot {
				src = s.remote(ctx, tc.srcRoot)
			}
			require.NoError(t, dst.DirMove(ctx, src, tc.src, tc.dst))
			s.requireFiles("top/dirA/one")
		})
	}
}

// One folder under two paths, even on a fresh lookup, is neither a success nor
// a reason to move file by file.
func TestDirMoveOntoItself(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "dirA/one")
	s.twins = map[string]string{"dirB": "dirA"}
	f := s.remote(ctx, "")
	err := f.DirMove(ctx, f, "dirA", "dirB")
	require.Error(t, err)
	assert.NotErrorIs(t, err, fs.ErrorDirExists)
	assert.NotErrorIs(t, err, fs.ErrorCantDirMove)
	s.requireFiles("dirA/one")

	for stale, names := range map[string][2]string{"source": {"dirA", "dirB"}, "destination": {"dirB", "dirA"}} {
		t.Run("stale "+stale+" root", func(t *testing.T) {
			ctx := moveContext(t)
			before, now := names[0], names[1]
			s := newMoveServer(t, before+"/one")
			old := s.remote(ctx, before)
			s.relocate(s.child("", before).Id, "", now)
			s.twins = map[string]string{before: now}
			current := s.remote(ctx, now)
			src, dst := old, current
			if stale == "destination" {
				src, dst = current, old
			}
			require.ErrorIs(t, dst.DirMove(ctx, src, "", ""), errSameDirectory)
			s.requireFiles(now + "/one")
			require.Zero(t, s.changes)
		})
	}
}

// The backup step renames the only copy, so the move that follows must not
// take the stale source path for the current one.
func TestFileMoveChecksLocationBeforeNoOp(t *testing.T) {
	t.Run("suffix", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "dirA/one")
		src := s.remote(ctx, "dirA")
		s.relocate(s.child("", "dirA").Id, "", "dirB")
		dst := s.remote(ctx, "dirB")
		dst.features.DirMove = nil
		ci := fs.GetConfig(ctx)
		ci.IgnoreTimes, ci.Suffix = true, ".bak"
		err := fssync.MoveDir(ctx, dst, src, false, false)
		s.requireFiles("dirB/one")
		require.NoError(t, err)
	})
	t.Run("trashed", func(t *testing.T) {
		ctx := moveContext(t)
		s := newMoveServer(t, "dirA/one")
		f := s.remote(ctx, "")
		src, err := f.NewObject(ctx, "dirA/one")
		require.NoError(t, err)
		s.mu.Lock()
		s.trash(src.(*Object).id)
		s.mu.Unlock()
		_, err = f.Move(ctx, src, "dirA/one")
		require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	})
}

func TestPurgeResolvesStalePath(t *testing.T) {
	for _, tc := range []struct{ name, root, dir, renamed string }{
		{"folder", "", "dirA", "dirA"},
		{"below a renamed parent", "", "top/dirA", "top"},
		{"root", "dirA", "", "dirA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			full := path.Join(tc.root, tc.dir)
			s := newMoveServer(t, full+"/one")
			f := s.remote(ctx, tc.root)
			_, err := f.List(ctx, tc.dir)
			require.NoError(t, err)
			s.relocate(s.child("", tc.renamed).Id, "", "moved")
			moved := "moved" + strings.TrimPrefix(full, tc.renamed)
			require.ErrorIs(t, f.Purge(ctx, tc.dir), fs.ErrorDirNotFound)
			s.requireFiles(moved + "/one")
			_, err = f.List(ctx, tc.dir)
			require.ErrorIs(t, err, fs.ErrorDirNotFound)

			_, err = f.dirCache.FindDir(ctx, tc.dir, true)
			require.NoError(t, err)
			s.relocate(s.child("", tc.renamed).Id, "", "empty")
			s.mu.Lock()
			s.add(full + "/two")
			s.mu.Unlock()
			require.ErrorIs(t, f.Rmdir(ctx, tc.dir), fs.ErrorDirectoryNotEmpty)
			require.NoError(t, f.Purge(ctx, tc.dir))
			require.Equal(t, 1, s.deletes)
			s.deletes = 0
			s.requireFiles(moved + "/one")
			require.NotNil(t, s.child("", "empty"))
		})
	}
}

// The files of a stale source, moved one by one through a wrapping remote.
func TestMoveDirWithStaleRemoteThroughWrapper(t *testing.T) {
	for _, wrapper := range []struct {
		name string
		new  func(context.Context, string, string, configmap.Mapper) (fs.Fs, error)
		opt  configmap.Simple
	}{
		{"crypt", crypt.NewFs, configmap.Simple{"filename_encryption": "off", "filename_encoding": "base32", "suffix": "none", "directory_name_encryption": "false", "password": obscure.MustObscure("fixture")}},
		{"chunker", chunker.NewFs, configmap.Simple{"transactions": "rename", "meta_format": "simplejson", "hash_type": "none", "chunk_size": "1G", "name_format": "*.rclone_chunk.###", "start_from": "1"}},
		{"hasher", hasher.NewFs, configmap.Simple{"hashes": "md5", "max_age": "0"}},
	} {
		t.Run(wrapper.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, "dirA/one")
			s.files[s.add("dirA/one")].Size = 5000
			wrapper.opt["remote"] = ":teldrive,api_key=fixture-key,api_host='" + s.url + "':"
			src, err := wrapper.new(ctx, "wrapped", "dirA", wrapper.opt)
			require.NoError(t, err)
			s.relocate(s.child("", "dirA").Id, "", "dirB")
			dst, err := wrapper.new(ctx, "wrapped", "dirB", wrapper.opt)
			require.NoError(t, err)
			dst.Features().DirMove = nil
			err = fssync.MoveDir(ctx, dst, src, false, false)
			s.requireFiles("dirB/one")
			require.NoError(t, err)
			srcObj, err := src.NewObject(ctx, "one")
			require.NoError(t, err)
			dstObj, err := dst.NewObject(ctx, "one")
			require.NoError(t, err)
			require.True(t, operations.SameObject(srcObj, dstObj))
		})
	}
}

// A lost answer does not count as this move for longer than its own retries.
func TestDirMoveFailureExpires(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "top/x/one", "other/")
	f := s.remote(ctx, "")
	s.setOutcome(loseChanges(1, 2))
	require.Error(t, f.DirMove(ctx, f, "top/x", "other/y"))
	last := *f.dirMove.Load()
	last.failedAt = last.failedAt.Add(-unknownDirMoveMaxAge - time.Second)
	f.dirMove.Store(&last)
	require.ErrorIs(t, f.DirMove(ctx, f, "top/x", "other/y"), fs.ErrorDirNotFound)
	s.requireFiles("other/x/one")
	fs.GetConfig(ctx).RetriesInterval = fs.Duration(time.Hour)
	require.NoError(t, f.DirMove(ctx, f, "top/x", "other/y"))
	s.requireFiles("other/y/one")
}

// A mount stays on its root folder, which another client renamed, when a
// folder rename in it is retried after a lost answer.
func TestMountKeepsRootAfterUnknownMove(t *testing.T) {
	ctx := moveContext(t)
	s := newMoveServer(t, "mnt/old/one", "mnt/keep/two")
	f := s.remote(ctx, "mnt")
	opt := vfscommon.Opt
	opt.PollInterval = 0
	v := vfs.New(ctx, f, &opt)
	t.Cleanup(v.Shutdown)
	_, err := v.Stat("old/one")
	require.NoError(t, err)
	s.relocate(s.child("", "mnt").Id, "", "mnt2")
	s.setOutcome(loseChanges(1, 2))
	require.Error(t, v.Rename("old", "new"))
	require.NoError(t, v.Rename("old", "new"))
	s.requireFiles("mnt2/new/one", "mnt2/keep/two")
	require.Nil(t, s.child("", "mnt"))
	_, err = f.NewObject(ctx, "keep/two")
	require.NoError(t, err)
}

// The same when the folder comes from a remote with another root.
func TestRemoteKeepsRootAfterUnknownMoveFromOtherRemote(t *testing.T) {
	for _, tc := range []struct{ name, root, src, file string }{
		{"outside the root", "", "in/x", "in/x/one"},
		{"inside the root", "", "mnt2/x", "mnt/x/one"},
		{"beside the root", "in", "x", "in/x/one"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := moveContext(t)
			s := newMoveServer(t, tc.file, "mnt/keep/two")
			dst := s.remote(ctx, "mnt")
			s.relocate(s.child("", "mnt").Id, "", "mnt2")
			src := s.remote(ctx, tc.root)
			s.setOutcome(loseChanges(1, 2))
			require.Error(t, dst.DirMove(ctx, src, tc.src, "new/x"))
			err := dst.DirMove(ctx, src, tc.src, "new/x")
			s.requireFiles("mnt2/new/x/one", "mnt2/keep/two")
			require.NoError(t, err)
			require.Nil(t, s.child("", "mnt"))
			_, err = dst.NewObject(ctx, "keep/two")
			require.NoError(t, err)
		})
	}
}

func TestPurgeInMountWithRenamedRoot(t *testing.T) {
	newMount := func(t *testing.T) (context.Context, *moveServer, *Fs) {
		ctx := moveContext(t)
		s := newMoveServer(t, "mnt/dir/one", "mnt/keep/two")
		f := s.remote(ctx, "mnt")
		_, err := f.List(ctx, "dir")
		require.NoError(t, err)
		s.relocate(s.child("", "mnt").Id, "", "mnt2")
		return ctx, s, f
	}
	t.Run("new subfolder", func(t *testing.T) {
		ctx, s, f := newMount(t)
		for _, remove := range []func(context.Context, string) error{f.Rmdir, f.Purge} {
			require.NoError(t, f.Mkdir(ctx, "new/sub"))
			require.NoError(t, remove(ctx, "new/sub"))
			require.NoError(t, remove(ctx, "new"))
		}
		require.Equal(t, 4, s.deletes)
		s.deletes = 0
		s.requireFiles("mnt2/dir/one", "mnt2/keep/two")
		require.Nil(t, s.child(s.child("", "mnt2").Id, "new"))
	})
	t.Run("rename file by file", func(t *testing.T) {
		ctx, s, f := newMount(t)
		f.features.DirMove = nil
		require.NoError(t, operations.DirMove(ctx, f, "dir", "renamed"))
		require.Equal(t, 1, s.deletes)
		s.deletes = 0
		s.requireFiles("mnt2/renamed/one", "mnt2/keep/two")
	})
	t.Run("stale subfolder", func(t *testing.T) {
		ctx, s, f := newMount(t)
		root := s.child("", "mnt2").Id
		s.relocate(s.child(root, "dir").Id, root, "moved")
		require.ErrorIs(t, f.Purge(ctx, "dir"), fs.ErrorDirNotFound)
		s.requireFiles("mnt2/moved/one", "mnt2/keep/two")
	})
}
