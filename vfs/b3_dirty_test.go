package vfs

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/vfs/vfscache"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/require"
)

const b3DirtyRecovery = "11111111-1111-4111-8111-111111111111"

type b3DirtyFixture struct {
	mu        sync.Mutex
	creates   int
	parts     int
	completes int
	legacy    int
	mkdirs    int
	folders   map[string]string // folder id -> display name
}

func (f *b3DirtyFixture) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Path == "/api/v1/me":
		_, _ = io.WriteString(w, `{"userId":1}`)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
		_, _ = io.WriteString(w, `{"items":[]}`)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/folders":
		var req api.FolderCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.mkdirs++
		if f.folders == nil {
			f.folders = map[string]string{}
		}
		f.folders["folder-"+req.Name] = req.Name
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(api.FileInfo{
			Id: "folder-" + req.Name, ParentId: req.ParentId, Name: req.Name, Kind: "folder", Status: "active", Generation: 1,
		})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/files/"):
		id := strings.TrimPrefix(r.URL.Path, "/api/v1/files/")
		f.mu.Lock()
		name, ok := f.folders[id]
		f.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(api.FileInfo{
			Id: id, Name: name, Kind: "folder", Status: "active", Generation: 1,
		})
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
		w.Header().Set("X-TelDrive-Recovery-Incarnation", b3DirtyRecovery)
		_, _ = io.WriteString(w, `{}`)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
		f.mu.Lock()
		f.creates++
		f.mu.Unlock()
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `{"error":{"code":"upload_recovery_changed","message":"fixture refused"}}`)
	case strings.HasPrefix(r.URL.Path, "/api/v1/uploads/guarded"):
		w.Header().Set("X-TelDrive-Upload-Guard", "1")
		f.mu.Lock()
		if strings.Contains(r.URL.Path, "/parts/") {
			f.parts++
		} else if strings.HasSuffix(r.URL.Path, "/complete") {
			f.completes++
		}
		f.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
	case strings.HasPrefix(r.URL.Path, "/api/v1/uploads"):
		f.mu.Lock()
		f.legacy++
		f.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

// b3GuardedBackend is not needed: the fixture server has no ordered stream.
func TestB3DirtyHoldTracer(t *testing.T) {
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })

	fixture := new(b3DirtyFixture)
	server := httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(server.Close)

	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries, ci.BufferSize = 2, 0
	remote, err := teldrive.NewFs(ctx, "b3-dirty", "", configmap.Simple{
		"api_host": server.URL, "api_key": "fixture-key", "guarded_upload": "true",
		"encoding": "Slash,BackSlash,LeftSpace,RightSpace,InvalidUtf8",
	})
	require.NoError(t, err)
	remote.Features().ScopedChangeNotify = nil

	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(24 * time.Hour)
	opt.HandleCaching = 0
	v := New(ctx, remote, &opt)
	t.Cleanup(v.Shutdown)

	const name = "pending.txt"
	const payload = "independent pending cache bytes"
	h, err := v.Create(name)
	require.NoError(t, err)
	_, err = h.WriteString(payload)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	require.NotNil(t, v.cache.DirtyItem(name))

	forceWriteback(t, v, name)
	item := v.cache.DirtyItem(name)
	require.NotNil(t, item)
	require.Eventually(t, func() bool { return item.HeldReason() != "" }, 5*time.Second, time.Millisecond)

	fixture.mu.Lock()
	require.Equal(t, 1, fixture.creates)
	require.Zero(t, fixture.parts)
	require.Zero(t, fixture.completes)
	require.Zero(t, fixture.legacy)
	fixture.mu.Unlock()

	// The held generation stays locally readable.
	read, err := v.Open(name)
	require.NoError(t, err)
	got, err := io.ReadAll(read)
	require.NoError(t, err)
	require.NoError(t, read.Close())
	require.Equal(t, payload, string(got))

	// Mounted unlink and rename may not remove or rehome held data.
	require.ErrorIs(t, v.Remove(name), EPERM)
	require.ErrorIs(t, v.Rename(name, "moved.txt"), EPERM)

	// A second queue attempt still sends nothing.
	forceWriteback(t, v, name)
	time.Sleep(50 * time.Millisecond)
	fixture.mu.Lock()
	require.Equal(t, 1, fixture.creates)
	fixture.mu.Unlock()
	require.Equal(t, fs.Duration(24*time.Hour), v.Opt.WriteBack)
}

func forceWriteback(t *testing.T, v *VFS, name string) {
	t.Helper()
	for _, info := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
		if info.Name == name {
			require.NoError(t, v.cache.QueueSetExpiry(info.ID, time.Now(), 0))
			return
		}
	}
	t.Fatalf("no queued writeback for %q", name)
}

// TestB3HeldDirectoryRefusal proves a directory holding a held generation
// cannot be removed or rehomed, while the held bytes stay readable.
func TestB3HeldDirectoryRefusal(t *testing.T) {
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })

	fixture := new(b3DirtyFixture)
	server := httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(server.Close)

	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries, ci.BufferSize = 2, 0
	remote, err := teldrive.NewFs(ctx, "b3-dir", "", configmap.Simple{
		"api_host": server.URL, "api_key": "fixture-key", "guarded_upload": "true",
		"encoding": "Slash,BackSlash,LeftSpace,RightSpace,InvalidUtf8",
	})
	require.NoError(t, err)
	remote.Features().ScopedChangeNotify = nil

	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(24 * time.Hour)
	opt.HandleCaching = 0
	v := New(ctx, remote, &opt)
	t.Cleanup(v.Shutdown)

	root, err := v.Root()
	require.NoError(t, err)
	held, err := root.Mkdir("hold")
	require.NoError(t, err)

	const name = "hold/pending.txt"
	const payload = "held bytes inside a protected directory"
	h, err := v.Create(name)
	require.NoError(t, err)
	_, err = h.WriteString(payload)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	require.NotNil(t, v.cache.DirtyItem(name))
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool { return v.cache.HeldItem(name) != "" }, 5*time.Second, time.Millisecond)
	require.True(t, v.cache.HeldInTree("hold"))
	require.Equal(t, payload, string(b3OpenBytes(t, v, name)))

	heldNode, err := root.Stat("hold")
	require.NoError(t, err)
	held, ok := heldNode.(*Dir)
	require.True(t, ok, "hold must resolve to a directory")

	require.ErrorIs(t, held.Remove(), EPERM)
	require.ErrorIs(t, v.Rename("hold", "moved"), EPERM)
	require.ErrorIs(t, v.Remove(name), EPERM)

	// Nothing sent, nothing recreated.
	fixture.mu.Lock()
	require.Equal(t, 1, fixture.creates)
	require.Zero(t, fixture.parts)
	require.Zero(t, fixture.completes)
	fixture.mu.Unlock()
}

// TestB3QuarantineRefusesRunningClient proves a live client holds the shared
// root lock, so offline quarantine refuses instead of separating bytes out
// from under a running mount.
func TestB3QuarantineRefusesRunningClient(t *testing.T) {
	cacheBase := t.TempDir()
	require.NoError(t, os.Chmod(cacheBase, 0o700))
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(cacheBase))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })

	fixture := new(b3DirtyFixture)
	server := httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(server.Close)

	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries, ci.BufferSize = 2, 0
	remote, err := teldrive.NewFs(ctx, "b3-lock", "", configmap.Simple{
		"api_host": server.URL, "api_key": "fixture-key", "guarded_upload": "true",
	})
	require.NoError(t, err)
	remote.Features().ScopedChangeNotify = nil

	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.HandleCaching = 0
	v := New(ctx, remote, &opt)
	t.Cleanup(v.Shutdown)
	require.NotNil(t, v.cache)

	target := filepath.Join(t.TempDir(), "quarantine")
	_, err = vfscache.QuarantineHeldCache(vfscache.QuarantineRequest{
		CacheRoot: v.cache.DedicatedRootOSPath(), Target: target, Publication: fs.GuardedPublicationAbsent,
	})
	require.ErrorIs(t, err, vfscache.ErrQuarantineNotQuiesced)
	_, statErr := os.Stat(target)
	require.True(t, os.IsNotExist(statErr), "quarantine must not create its target while a client runs")
}

// b3Upload models one guarded session the fixture serves. A completed session
// carries the exact receipt the server would publish.
type b3Upload struct {
	id        string
	admission string
	parentID  string
	name      string
	mimeType  string
	size      int64
	modTime   time.Time
	content   []byte
	completed bool
	revealed  bool
	segments  []string
	wrongHash bool
	missing   bool
	expected  string // file id a version-baseline create replaces
	gen       int64  // result generation; 1 when zero
}

// b3ReconcileFixture is a synthetic server for restart reconciliation. It
// records every mutating call so a restarted mount can be proven send-free.
type b3ReconcileFixture struct {
	mu           sync.Mutex
	entries      map[string]*api.FileInfo
	uploads      map[string]*b3Upload
	uploadOrder  []string
	order        []string
	nextUpload   int
	failComplete bool
	failLists    bool
	statusHook   func()
	completeHook func(*b3Upload)
	failGets     int // answer this many by-id metadata reads with failCode
	failCode     int // status for failGets; 503 when zero
	listHook     func(parent string)
	creates      int
	parts        int
	completes    int
	status       int
	legacy       int
	mkdirs       int
	recovery     string   // discovered incarnation; b3DirtyRecovery when empty
	incarnations []string // incarnation header of every create
	refusals     []string // error code of every refused create
}

func newB3ReconcileFixture() *b3ReconcileFixture {
	return &b3ReconcileFixture{entries: map[string]*api.FileInfo{}, uploads: map[string]*b3Upload{}}
}

func (f *b3ReconcileFixture) addFolder(id, name, parent string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[id] = &api.FileInfo{
		Id: id, ParentId: parent, Name: name, Kind: "folder", Status: "active",
		ModTime: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	f.order = append(f.order, id)
}

func (f *b3ReconcileFixture) setEntry(id, name, kind, parent string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, ok := f.entries[id]
	if !ok {
		entry = &api.FileInfo{Id: id, ModTime: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
		f.entries[id] = entry
		f.order = append(f.order, id)
	}
	entry.Name, entry.Kind, entry.Status, entry.ParentId = name, kind, "active", parent
}

func (f *b3ReconcileFixture) counts() (creates, parts, completes, legacy, mkdirs int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.creates, f.parts, f.completes, f.legacy, f.mkdirs
}

func (f *b3ReconcileFixture) uploadContent(id string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.uploads[id].content...)
}

func (f *b3ReconcileFixture) uploadID(t *testing.T) string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.uploads)
	for id, upload := range f.uploads {
		if len(upload.content) > 0 {
			return id
		}
	}
	for id := range f.uploads {
		return id
	}
	return ""
}

// reveal publishes every completed session, as the server would after the
// completing request was committed and its response lost.
func (f *b3ReconcileFixture) reveal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, uploadID := range f.uploadOrder {
		upload := f.uploads[uploadID]
		upload.revealed = true
		id := f.resultIDLocked(upload)
		if entry := f.entries[id]; entry != nil {
			// A committed b3EditedBytes keeps the file id and bumps its generation.
			if upload.expected != "" && upload.completed {
				entry.Size, entry.Generation, entry.ModTime = upload.size, cmp.Or(upload.gen, 1), upload.modTime
				entry.Hash = &api.FileHash{Algorithm: "blake3", Value: f.resultHashLocked(upload)}
			}
			continue
		}
		f.entries[id] = &api.FileInfo{
			Id: id, ParentId: upload.parentID, Name: upload.name, Kind: "file", Status: "active",
			Size: upload.size, Generation: cmp.Or(upload.gen, 1), ModTime: upload.modTime,
			Hash: &api.FileHash{Algorithm: "blake3", Value: f.resultHashLocked(upload)},
		}
		f.order = append(f.order, id)
	}
}

func (f *b3ReconcileFixture) resultIDLocked(upload *b3Upload) string {
	if upload.expected != "" {
		return upload.expected
	}
	return "file-" + upload.id
}

// seedFile publishes an existing file version with content.
func (f *b3ReconcileFixture) seedFile(parent, name, content string) string {
	f.mu.Lock()
	upload := &b3Upload{
		id: uuid.NewString(), parentID: parent, name: name, size: int64(len(content)),
		content: []byte(content), completed: true, modTime: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	f.uploads[upload.id] = upload
	f.uploadOrder = append(f.uploadOrder, upload.id)
	f.mu.Unlock()
	f.reveal()
	return "file-" + upload.id
}

// slotConflictLocked models the server's live destination slot check.
func (f *b3ReconcileFixture) slotConflictLocked(parent, name string, expected api.GuardedSlotExpectation) bool {
	var occupant *api.FileInfo
	for _, entry := range f.entries {
		if entry.ParentId == parent && entry.Name == name && entry.Status == "active" {
			occupant = entry
		}
	}
	if expected.Kind != "version" {
		return occupant != nil
	}
	return occupant == nil || occupant.Id != expected.FileID || strconv.FormatInt(occupant.Generation, 10) != expected.Generation
}

func (f *b3ReconcileFixture) uploadIDForParent(t *testing.T, parent string) string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.uploadOrder) - 1; i >= 0; i-- {
		upload := f.uploads[f.uploadOrder[i]]
		if upload != nil && upload.parentID == parent && len(upload.content) > 0 {
			return upload.id
		}
	}
	for i := len(f.uploadOrder) - 1; i >= 0; i-- {
		upload := f.uploads[f.uploadOrder[i]]
		if upload != nil && upload.parentID == parent {
			return upload.id
		}
	}
	t.Fatalf("no upload for parent %q", parent)
	return ""
}

func (f *b3ReconcileFixture) serve(w http.ResponseWriter, r *http.Request) {
	r.URL.Path = legacyContentPath(r.URL.Path)
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.URL.Path == "/api/v1/me":
		_, _ = io.WriteString(w, `{"userId":1}`)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
		f.serveList(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/files":
		f.mu.Lock()
		f.mkdirs++
		f.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
	case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/files/"):
		// A rename bumps the generation, as the server does.
		var update api.UpdateFileInformation
		_ = json.NewDecoder(r.Body).Decode(&update)
		f.mu.Lock()
		entry := f.entries[strings.TrimPrefix(r.URL.Path, "/api/v1/files/")]
		if entry == nil || update.Name == "" {
			f.mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		entry.Name = update.Name
		entry.Generation++
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/files/") && strings.HasSuffix(r.URL.Path, "/content"):
		f.serveContent(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/files/"):
		f.mu.Lock()
		entry, ok := f.entries[strings.TrimPrefix(r.URL.Path, "/api/v1/files/")]
		fail, code := f.failGets > 0, cmp.Or(f.failCode, http.StatusServiceUnavailable)
		if fail {
			f.failGets--
		}
		f.mu.Unlock()
		if fail {
			w.WriteHeader(code)
			_, _ = io.WriteString(w, `{"error":{"code":"fixture_unavailable","message":"metadata unavailable"}}`)
			return
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(entry)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
		f.mu.Lock()
		recovery := cmp.Or(f.recovery, b3DirtyRecovery)
		f.mu.Unlock()
		w.Header().Set("X-TelDrive-Recovery-Incarnation", recovery)
		_, _ = io.WriteString(w, `{}`)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
		f.serveCreate(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/uploads/guarded/"):
		f.serveStatus(w, r)
	case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/parts/"):
		f.servePart(w, r)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/complete"):
		f.serveComplete(w, r)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/parts"):
		f.serveLegacyParts(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/uploads/"):
		f.serveLegacyStatus(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/uploads"):
		f.mu.Lock()
		f.legacy++
		f.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

// serveContent returns the exact bytes a completed session published.
func (f *b3ReconcileFixture) serveContent(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/files/"), "/content")
	f.mu.Lock()
	var content []byte
	var etag string
	for _, uploadID := range f.uploadOrder {
		upload := f.uploads[uploadID]
		if f.resultIDLocked(upload) == id && (upload.expected == "" || upload.revealed) {
			content, etag = append([]byte(nil), upload.content...), `"`+f.resultHashLocked(upload)+`"`
		}
	}
	f.mu.Unlock()
	if content == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	// The content ETag is the quoted content hash, as the server sends it.
	w.Header().Set("ETag", etag)
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(content))
}

func (f *b3ReconcileFixture) serveList(w http.ResponseWriter, r *http.Request) {
	parent := r.URL.Query().Get("parentId")
	if parent == "root" {
		parent = ""
	}
	f.mu.Lock()
	fail, hook := f.failLists, f.listHook
	f.mu.Unlock()
	if hook != nil {
		hook(parent)
	}
	if fail {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"code":"fixture_list","message":"list failed"}}`)
		return
	}
	f.mu.Lock()
	response := api.ReadMetadataResponse{}
	for _, id := range f.order {
		entry := f.entries[id]
		if entry.ParentId == parent {
			response.Files = append(response.Files, *entry)
		}
	}
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(response)
}

func (f *b3ReconcileFixture) serveCreate(w http.ResponseWriter, r *http.Request) {
	var request api.GuardedUploadCreateRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	parent := ""
	if request.Destination.ParentID != nil {
		parent = *request.Destination.ParentID
	}
	f.mu.Lock()
	code := ""
	switch {
	case r.Header.Get("X-TelDrive-Recovery-Incarnation") != cmp.Or(f.recovery, b3DirtyRecovery):
		code = "upload_recovery_changed"
	case f.slotConflictLocked(parent, request.Name, request.Destination.Expected):
		code = "upload_destination_changed"
	}
	if code != "" {
		f.refusals = append(f.refusals, code)
		f.mu.Unlock()
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `{"error":{"code":"`+code+`","message":"guarded create refused"}}`)
		return
	}
	f.creates++
	f.nextUpload++
	f.incarnations = append(f.incarnations, r.Header.Get("X-TelDrive-Recovery-Incarnation"))
	upload := &b3Upload{
		id: uuid.NewString(), admission: r.Header.Get("Idempotency-Key"),
		parentID: parent, name: request.Name, mimeType: request.MimeType,
		size: request.Size, modTime: request.ModTime,
	}
	if expected := request.Destination.Expected; expected.Kind == "version" {
		upload.expected = expected.FileID
		upload.gen = f.entries[expected.FileID].Generation + 1
	}
	f.uploads[upload.id] = upload
	f.uploadOrder = append(f.uploadOrder, upload.id)
	body := f.sessionBodyLocked(upload)
	f.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(body)
}

func (f *b3ReconcileFixture) sessionBodyLocked(upload *b3Upload) map[string]any {
	body := map[string]any{
		"id": upload.id, "name": upload.name, "parentId": upload.parentID,
		"expectedSize": upload.size, "mimeType": upload.mimeType,
		"modTime": upload.modTime.UTC().Format(time.RFC3339Nano), "encryption": false,
		"conflictPolicy": "replace", "partSize": tdhash.BlockSize,
		"requiresCompletionManifest": true, "state": "open",
		"expiresAt": "2036-01-01T00:00:00Z", "createdAt": "2026-01-01T00:00:00Z",
	}
	if !upload.completed || !upload.revealed {
		return body
	}
	body["state"] = "completed"
	body["fileId"] = f.resultIDLocked(upload)
	body["completedReceipt"] = map[string]any{
		"admissionKey": upload.admission, "uploadId": upload.id, "size": upload.size,
		"hash":   map[string]any{"algorithm": "blake3", "value": f.resultHashLocked(upload)},
		"result": f.resultEntryLocked(upload),
	}
	return body
}

func (f *b3ReconcileFixture) resultHashLocked(upload *b3Upload) string {
	if upload.wrongHash {
		return tdhash.SumString([]byte("independent external bytes"))
	}
	return tdhash.SumString(upload.content)
}

func (f *b3ReconcileFixture) resultEntryLocked(upload *b3Upload) map[string]any {
	return map[string]any{
		"id": f.resultIDLocked(upload), "name": upload.name, "kind": "file", "status": "active",
		"parentId": upload.parentID, "size": upload.size, "generation": cmp.Or(upload.gen, 1),
		"hash":           map[string]any{"algorithm": "blake3", "value": f.resultHashLocked(upload)},
		"modTime":        upload.modTime.UTC().Format(time.RFC3339Nano),
		"parentSegments": upload.segments,
	}
}

// serveLegacyStatus answers the ordinary retained-attempt status probe. It
// never reveals a completion before the restart reconciliation can.
func (f *b3ReconcileFixture) serveLegacyStatus(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/v1/uploads/")
	f.mu.Lock()
	upload, ok := f.uploads[id]
	var body map[string]any
	if ok {
		body = f.sessionBodyLocked(upload)
	}
	f.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(body)
}

func (f *b3ReconcileFixture) serveLegacyParts(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(strings.TrimSuffix(r.URL.Path, "/parts"), "/api/v1/uploads/")
	f.mu.Lock()
	upload, ok := f.uploads[id]
	items := []any{}
	if ok && len(upload.content) > 0 {
		items = append(items, map[string]any{
			"uploadId": id, "partNo": 1, "state": "stored", "plainSize": len(upload.content),
			"checksum": tdhash.SumString(upload.content),
		})
	}
	f.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"items": items, "nextCursor": ""})
}

func (f *b3ReconcileFixture) serveStatus(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/v1/uploads/guarded/")
	f.mu.Lock()
	f.status++
	hook := f.statusHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	upload, ok := f.uploads[id]
	var body map[string]any
	if ok {
		body = f.sessionBodyLocked(upload)
	}
	f.mu.Unlock()
	w.Header().Set("X-TelDrive-Upload-Guard", "1")
	w.Header().Set("X-TelDrive-Recovery-Incarnation", b3DirtyRecovery)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(body)
}

func (f *b3ReconcileFixture) servePart(w http.ResponseWriter, r *http.Request) {
	content, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	path := strings.TrimSuffix(r.URL.Path, "/")
	id := strings.SplitN(strings.TrimPrefix(path, "/api/v1/uploads/guarded/"), "/", 2)[0]
	partNo, _ := strconv.Atoi(path[strings.LastIndex(path, "/")+1:])
	f.mu.Lock()
	f.parts++
	upload := f.uploads[id]
	if upload != nil {
		// These fixtures upload a single part; a replay replaces it instead of
		// duplicating the bytes.
		upload.content = append(upload.content[:0], content...)
	}
	f.mu.Unlock()
	if upload == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(api.UploadPart{
		UploadId: id, PartNo: partNo, State: "stored",
		PlainSize: int64(len(content)), Checksum: tdhash.SumString(content),
	})
}

func (f *b3ReconcileFixture) serveComplete(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(strings.TrimSuffix(r.URL.Path, "/complete"), "/api/v1/uploads/guarded/")
	var request api.UploadCompleteRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.completes++
	upload := f.uploads[id]
	if upload != nil {
		upload.completed = true
	}
	fail, hook := f.failComplete, f.completeHook
	var body map[string]any
	if upload != nil {
		body = f.resultEntryLocked(upload)
	}
	f.mu.Unlock()
	if upload == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if fail {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"code":"fixture_unavailable","message":"response lost"}}`)
		return
	}
	if hook != nil {
		hook(upload)
		f.mu.Lock()
		body = f.resultEntryLocked(upload)
		f.mu.Unlock()
	}
	w.Header().Set("Etag", `"1"`)
	w.Header().Set("Location", "/files/"+body["id"].(string))
	_ = json.NewEncoder(w).Encode(body)
}

// b3RestartMount is a mount session whose cache and VFS are recreated from
// disk by restart. The backend client is shared so the namespace fence stays
// observable.
type b3RestartMount struct {
	ctx      context.Context
	remote   fs.Fs
	endpoint string
	root     string
	events   bool // keep ordered events, so namespace fences move
}

func b3NewRestartMount(t *testing.T) *b3RestartMount {
	t.Helper()
	previous := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { require.NoError(t, config.SetCacheDir(previous)) })
	ctx, ci := fs.AddConfig(t.Context())
	ci.LowLevelRetries, ci.BufferSize, ci.Transfers = 2, 0, 1
	return &b3RestartMount{ctx: ctx, root: config.GetCacheDir()}
}

func (m *b3RestartMount) client(t *testing.T) fs.Fs {
	t.Helper()
	remote, err := teldrive.NewFs(m.ctx, "b3-dirty", "", configmap.Simple{
		"api_host": m.endpoint, "api_key": "fixture-key", "guarded_upload": "true",
		"encoding": "Slash,BackSlash,LeftSpace,RightSpace,InvalidUtf8",
	})
	require.NoError(t, err)
	if !m.events {
		remote.Features().ScopedChangeNotify = nil
	}
	return remote
}

// startEvents starts the mount with ordered events on; streams yields every
// event stream the client opens.
func (m *b3RestartMount) startEvents(t *testing.T, fixture *b3ReconcileFixture) (*VFS, <-chan b3VFSStream) {
	t.Helper()
	streams := make(chan b3VFSStream, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/events" {
			b3VFSServeEvents(w, r, streams)
			return
		}
		fixture.serve(w, r)
	}))
	t.Cleanup(server.Close)
	m.endpoint, m.events = server.URL, true
	m.remote = m.client(t)
	return m.restartClient(t), streams
}

func (m *b3RestartMount) start(t *testing.T, fixture *b3ReconcileFixture) *VFS {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(server.Close)
	m.endpoint = server.URL
	m.remote = m.client(t)
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(24 * time.Hour)
	opt.HandleCaching = 0
	return New(m.ctx, m.remote, &opt)
}

func (m *b3RestartMount) restart(t *testing.T) *VFS {
	t.Helper()
	// A restart reuses the cache and metadata on disk but not the client.
	m.remote = m.client(t)
	return m.restartClient(t)
}

func (m *b3RestartMount) restartClient(t *testing.T) *VFS {
	t.Helper()
	opt := vfscommon.Opt
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(24 * time.Hour)
	opt.HandleCaching = 0
	v := New(m.ctx, m.remote, &opt)
	require.Equal(t, fs.Duration(24*time.Hour), v.Opt.WriteBack)
	return v
}

// writePending stores payload at name through the mount and waits for the
// guarded attempt to reach the fixture.
func b3WritePending(t *testing.T, v *VFS, name, payload string) {
	t.Helper()
	h, err := v.Create(name)
	require.NoError(t, err)
	_, err = h.WriteString(payload)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	require.NotNil(t, v.cache.DirtyItem(name))
}

func b3WaitAttempt(t *testing.T, m *b3RestartMount, sessionID string) {
	t.Helper()
	// The persisted JSON is indented, so a field separator may carry spaces.
	needle := regexp.MustCompile(`"sessionId"\s*:\s*"` + regexp.QuoteMeta(sessionID) + `"`)
	require.Eventually(t, func() bool {
		found := false
		_ = filepath.WalkDir(m.root, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			data, readErr := os.ReadFile(path)
			if readErr == nil && needle.Match(data) {
				found = true
				return filepath.SkipAll
			}
			return nil
		})
		return found
	}, 15*time.Second, 5*time.Millisecond)
}

func b3OpenBytes(t *testing.T, v *VFS, name string) []byte {
	t.Helper()
	read, err := v.Open(name)
	require.NoError(t, err)
	got, err := io.ReadAll(read)
	require.NoError(t, err)
	require.NoError(t, read.Close())
	return got
}

func b3Digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// TestB3DirtyOverlay proves a held generation stays readable through a
// restarted mount when its ancestor vanished and is now a file. The overlay is
// local only: no remote create is attempted and directory reads keep failing.
func TestB3DirtyOverlay(t *testing.T) {
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	fixture.failComplete = true
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)

	const name = "folder/pending.txt"
	const payload = "held bytes behind a vanished ancestor"
	b3WritePending(t, v, name, payload)
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool {
		creates, _, completes, _, _ := fixture.counts()
		return creates == 1 && completes > 0
	}, 5*time.Second, time.Millisecond)
	b3WaitAttempt(t, m, fixture.uploadID(t))
	v.Shutdown()

	// The ancestor is gone, a file now occupies its name, and every origin
	// listing fails from here on.
	fixture.mu.Lock()
	delete(fixture.entries, "folder-1")
	fixture.failLists = true
	fixture.mu.Unlock()
	fixture.setEntry("folder-1", "folder", "file", "")

	v = m.restart(t)
	t.Cleanup(v.Shutdown)

	require.NotEmpty(t, v.cache.HeldItem(name))
	require.NotNil(t, v.cache.DirtyItem(name))
	got := b3OpenBytes(t, v, name)
	require.Equal(t, payload, string(got))
	require.Equal(t, b3Digest([]byte(payload)), b3Digest(got))

	// An ordinary directory read still returns the backend error and the
	// listing never becomes a successful complete one.
	beforeCreates, beforeParts, beforeCompletes, beforeLegacy, _ := fixture.counts()
	_, readDirErr := v.ReadDir("folder")
	require.Error(t, readDirErr)
	require.True(t, v.root.cachedDir("folder").read.IsZero())

	creates, parts, completes, legacy, mkdirs := fixture.counts()
	require.Equal(t, beforeCreates, creates, "restart must not create another session")
	require.Equal(t, beforeParts, parts)
	require.Equal(t, beforeCompletes, completes)
	require.Equal(t, beforeLegacy, legacy)
	require.Zero(t, mkdirs, "no remote directory may be created")
	require.Equal(t, fs.Duration(24*time.Hour), v.Opt.WriteBack)
}

// TestB3DirtyRestartReconcile proves restart adoption is read-only and exact.
func TestB3DirtyRestartReconcile(t *testing.T) {
	const payload = "reconciled pending bytes"

	t.Run("adopts exact completed result", func(t *testing.T) {
		m := b3NewRestartMount(t)
		fixture := newB3ReconcileFixture()
		fixture.addFolder("folder-1", "folder", "")
		fixture.failComplete = true
		v := m.start(t, fixture)
		t.Cleanup(v.Shutdown)

		const name = "folder/pending.txt"
		b3WritePending(t, v, name, payload)
		forceWriteback(t, v, name)
		require.Eventually(t, func() bool {
			_, _, completes, _, _ := fixture.counts()
			return completes > 0
		}, 5*time.Second, time.Millisecond)
		session := fixture.uploadID(t)
		b3WaitAttempt(t, m, session)

		creates, parts, completes, legacy, _ := fixture.counts()
		require.NotZero(t, creates)
		require.NotZero(t, parts)
		require.NotNil(t, v.cache.DirtyItem(name))
		require.Equal(t, payload, string(fixture.uploadContent(session)))
		v.Shutdown()
		// The server committed the result; only its response was lost.
		fixture.reveal()
		creates, parts, completes, legacy, _ = fixture.counts()

		v = m.restart(t)
		t.Cleanup(v.Shutdown)

		created, sentParts, sentCompletes, sentLegacy, mkdirs := fixture.counts()
		require.Equal(t, creates, created)
		require.Equal(t, parts, sentParts)
		require.Equal(t, completes, sentCompletes)
		require.Equal(t, legacy, sentLegacy)
		require.Zero(t, mkdirs)
		require.Zero(t, v.cache.HeldItem(name), "an exact result installs a clean alias")
		require.Nil(t, v.cache.DirtyItem(name))
		got := b3OpenBytes(t, v, name)
		require.Equal(t, payload, string(got))
		require.Equal(t, b3Digest([]byte(payload)), b3Digest(got))
	})

	t.Run("refuses a result that is not the local proof", func(t *testing.T) {
		m := b3NewRestartMount(t)
		fixture := newB3ReconcileFixture()
		fixture.addFolder("folder-1", "folder", "")
		fixture.failComplete = true
		v := m.start(t, fixture)
		t.Cleanup(v.Shutdown)

		const name = "folder/pending.txt"
		b3WritePending(t, v, name, payload)
		forceWriteback(t, v, name)
		require.Eventually(t, func() bool {
			_, _, completes, _, _ := fixture.counts()
			return completes > 0
		}, 5*time.Second, time.Millisecond)
		session := fixture.uploadID(t)
		b3WaitAttempt(t, m, session)
		v.Shutdown()

		fixture.mu.Lock()
		fixture.uploads[session].wrongHash = true
		fixture.uploads[session].revealed = true
		fixture.mu.Unlock()

		v = m.restart(t)
		t.Cleanup(v.Shutdown)

		require.NotEmpty(t, v.cache.HeldItem(name))
		require.NotNil(t, v.cache.DirtyItem(name))
		got := b3OpenBytes(t, v, name)
		require.Equal(t, payload, string(got))
		require.Equal(t, b3Digest([]byte(payload)), b3Digest(got))
		require.Equal(t, b3Digest([]byte(payload)), b3Digest(fixture.uploadContent(session)))
	})
}

// TestB3DirtyFolderFollow proves same-UUID follow, refusal and collision rules
// for an authoritative folder move across restart.
func TestB3DirtyFolderFollow(t *testing.T) {
	const payload = "pending bytes that follow a folder"

	t.Run("follows the same UUID", func(t *testing.T) {
		m := b3NewRestartMount(t)
		fixture := newB3ReconcileFixture()
		fixture.addFolder("folder-1", "left", "")
		fixture.failComplete = true
		v := m.start(t, fixture)
		t.Cleanup(v.Shutdown)

		b3WritePending(t, v, "left/pending.txt", payload)
		forceWriteback(t, v, "left/pending.txt")
		require.Eventually(t, func() bool {
			_, _, completes, _, _ := fixture.counts()
			return completes > 0
		}, 5*time.Second, time.Millisecond)
		session := fixture.uploadID(t)
		b3WaitAttempt(t, m, session)
		v.Shutdown()

		// The folder keeps its UUID but moves to a new name.
		fixture.setEntry("folder-1", "renamed", "folder", "")
		fixture.mu.Lock()
		fixture.uploads[session].segments = []string{"renamed"}
		fixture.uploads[session].revealed = true
		fixture.mu.Unlock()

		v = m.restart(t)
		t.Cleanup(v.Shutdown)

		require.Zero(t, v.cache.HeldItem("renamed/pending.txt"))
		require.Nil(t, v.cache.DirtyItem("renamed/pending.txt"))
		require.Nil(t, v.cache.DirtyItem("left/pending.txt"), "the old alias must not survive the move")
		item := v.cache.Item("renamed/pending.txt")
		require.NotNil(t, item)
		require.NoError(t, item.Open(nil))
		got := make([]byte, len(payload))
		_, err := item.ReadAt(got, 0)
		require.NoError(t, err)
		require.NoError(t, item.Close(nil))
		require.Equal(t, payload, string(got))
		require.Equal(t, b3Digest([]byte(payload)), b3Digest(got))
	})

	t.Run("refuses a different folder identity", func(t *testing.T) {
		m := b3NewRestartMount(t)
		fixture := newB3ReconcileFixture()
		fixture.addFolder("folder-1", "old", "")
		fixture.failComplete = true
		v := m.start(t, fixture)
		t.Cleanup(v.Shutdown)

		b3WritePending(t, v, "old/pending.txt", payload)
		forceWriteback(t, v, "old/pending.txt")
		require.Eventually(t, func() bool {
			_, _, completes, _, _ := fixture.counts()
			return completes > 0
		}, 5*time.Second, time.Millisecond)
		session := fixture.uploadID(t)
		b3WaitAttempt(t, m, session)
		v.Shutdown()

		// The destination is now an inactive file, not the captured folder.
		fixture.setEntry("folder-1", "old", "file", "")
		fixture.mu.Lock()
		fixture.uploads[session].segments = []string{"old"}
		fixture.mu.Unlock()

		v = m.restart(t)
		t.Cleanup(v.Shutdown)

		require.NotEmpty(t, v.cache.HeldItem("old/pending.txt"))
		require.Equal(t, payload, string(b3OpenBytes(t, v, "old/pending.txt")))
		_, _, _, _, mkdirs := fixture.counts()
		require.Zero(t, mkdirs, "the old directory is never recreated")
	})

	t.Run("refuses an occupied alias", func(t *testing.T) {
		m := b3NewRestartMount(t)
		fixture := newB3ReconcileFixture()
		fixture.addFolder("left-1", "left", "")
		fixture.addFolder("right-1", "right", "")
		fixture.failComplete = true
		v := m.start(t, fixture)
		t.Cleanup(v.Shutdown)

		const payloadLeft = "left pending bytes"
		b3WritePending(t, v, "left/f.txt", payloadLeft)
		forceWriteback(t, v, "left/f.txt")
		require.Eventually(t, func() bool {
			_, _, completes, _, _ := fixture.counts()
			return completes > 0
		}, 5*time.Second, time.Millisecond)
		leftSession := fixture.uploadIDForParent(t, "left-1")
		b3WaitAttempt(t, m, leftSession)
		v.Shutdown()

		v = m.restart(t)
		t.Cleanup(v.Shutdown)
		const payloadRight = "right pending bytes"
		b3WritePending(t, v, "right/f.txt", payloadRight)
		forceWriteback(t, v, "right/f.txt")
		require.Eventually(t, func() bool {
			fixture.mu.Lock()
			defer fixture.mu.Unlock()
			for _, upload := range fixture.uploads {
				if upload.parentID == "right-1" {
					return true
				}
			}
			return false
		}, 10*time.Second, time.Millisecond)
		rightSession := fixture.uploadIDForParent(t, "right-1")
		b3WaitAttempt(t, m, rightSession)
		v.Shutdown()

		// Left moves onto the path right still owns; right's parent becomes a
		// file so right cannot follow.
		fixture.setEntry("left-1", "right", "folder", "")
		fixture.setEntry("right-1", "right", "file", "")
		fixture.mu.Lock()
		fixture.uploads[leftSession].segments = []string{"right"}
		fixture.uploads[leftSession].revealed = true
		fixture.mu.Unlock()

		v = m.restart(t)
		t.Cleanup(v.Shutdown)

		require.NotEmpty(t, v.cache.HeldItem("left/f.txt"),
			"an occupied alias keeps the evicted generation held")
		require.Equal(t, payloadLeft, string(b3OpenBytes(t, v, "left/f.txt")))
	})

	// A namespace that moves on every reconciling status request is no
	// conflict by itself: the receipt re-proves its identity at the frozen
	// destination. Another file at the name is the real change and holds.
	for _, tc := range []struct {
		name     string
		replaced bool
	}{
		{"adopts across a moved namespace epoch", false},
		{"refuses another file at the name after the epoch moved", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := b3NewRestartMount(t)
			fixture := newB3ReconcileFixture()
			fixture.addFolder("folder-1", "folder", "")
			fixture.failComplete = true
			v := m.start(t, fixture)
			t.Cleanup(v.Shutdown)

			const name = "folder/pending.txt"
			b3WritePending(t, v, name, payload)
			forceWriteback(t, v, name)
			require.Eventually(t, func() bool {
				_, _, completes, _, _ := fixture.counts()
				return completes > 0
			}, 5*time.Second, time.Millisecond)
			session := fixture.uploadID(t)
			b3WaitAttempt(t, m, session)
			v.Shutdown()

			// Advance the epoch once so the fence is published, reveal the exact
			// result, then invalidate the namespace while the reconciling status
			// request is in flight.
			m.remote.(fs.DirCacheFlusher).DirCacheFlush()
			fixture.mu.Lock()
			fixture.uploads[session].segments = []string{"folder"}
			fixture.mu.Unlock()
			fixture.reveal()
			fixture.statusHook = func() {
				if tc.replaced {
					fixture.setEntry("file-"+session, "pending.txt", "file", "elsewhere-1")
					fixture.setEntry("intruder", "pending.txt", "file", "folder-1")
				}
				m.remote.(fs.DirCacheFlusher).DirCacheFlush()
			}

			v = m.restartClient(t)
			t.Cleanup(v.Shutdown)

			if !tc.replaced {
				require.Zero(t, v.cache.HeldItem(name))
				require.Nil(t, v.cache.DirtyItem(name))
				return
			}
			require.Contains(t, v.cache.HeldItem(name), "name no longer holds the result")
			require.True(t, b3Persisted(t, m, "name no longer holds the result"), "a definitive mismatch is durable")
			require.NotNil(t, v.cache.DirtyItem(name))
			require.Equal(t, payload, string(b3OpenBytes(t, v, name)))
		})
	}
}

// legacyContentPath maps the named content route onto the legacy one the
// fixtures route on; the server serves both.
func legacyContentPath(p string) string {
	if before, _, ok := strings.Cut(p, "/content/"); ok {
		return before + "/content"
	}
	return p
}

// b3PendingRestart leaves one guarded attempt whose completion response was
// lost, reveals its committed result and returns the stopped mount.
func b3PendingRestart(t *testing.T, payload string) (*b3RestartMount, *b3ReconcileFixture, string) {
	t.Helper()
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	fixture.failComplete = true
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)
	const name = "folder/pending.txt"
	b3WritePending(t, v, name, payload)
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes > 0
	}, 5*time.Second, time.Millisecond)
	session := fixture.uploadID(t)
	b3WaitAttempt(t, m, session)
	v.Shutdown()
	m.remote.(fs.DirCacheFlusher).DirCacheFlush()
	fixture.mu.Lock()
	fixture.uploads[session].segments = []string{"folder"}
	fixture.mu.Unlock()
	fixture.reveal()
	return m, fixture, session
}

// b3Persisted reports whether any cache file on disk contains text.
func b3Persisted(t *testing.T, m *b3RestartMount, text string) bool {
	t.Helper()
	found := false
	_ = filepath.WalkDir(m.root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if data, readErr := os.ReadFile(path); readErr == nil && strings.Contains(string(data), text) {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return found
}

// b3CacheFiles snapshots every cache file on disk.
func b3CacheFiles(t *testing.T, m *b3RestartMount) map[string]string {
	t.Helper()
	files := map[string]string{}
	require.NoError(t, filepath.WalkDir(m.root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		files[path] = string(data)
		return err
	}))
	return files
}

// b3InjectReconcileSleep replaces the background backoff: each wait is
// reported on the returned channel and lasts until wake is closed.
func b3InjectReconcileSleep(t *testing.T) (slept <-chan time.Duration, wake chan struct{}) {
	t.Helper()
	waits, wake := make(chan time.Duration, 64), make(chan struct{})
	restore := vfscache.SetGuardReconcileSleepForTest(func(ctx context.Context, d time.Duration) bool {
		select {
		case waits <- d:
		default:
		}
		select {
		case <-wake:
			return true
		case <-ctx.Done():
			return false
		}
	})
	t.Cleanup(restore)
	return waits, wake
}

// A server that fails every fence read at mount start leaves the generation
// held in memory only, listed and readable; once the server answers, the
// background reconciliation adopts it clean without any durable hold.
func TestB3GuardedRestartRetriesWhileServerUnavailable(t *testing.T) {
	const name, payload = "folder/pending.txt", "pending bytes behind an unavailable server"
	m, fixture, _ := b3PendingRestart(t, payload)
	recovered := false
	fixture.statusHook = func() {
		m.remote.(fs.DirCacheFlusher).DirCacheFlush()
		fixture.mu.Lock()
		if !recovered {
			fixture.failGets = 1 << 20
		}
		fixture.mu.Unlock()
	}
	slept, wake := b3InjectReconcileSleep(t)

	v := m.restartClient(t)
	t.Cleanup(v.Shutdown)

	require.Equal(t, time.Second, b3VFSReceive(t, slept))
	require.Contains(t, v.cache.HeldItem(name), "reconcile did not settle")
	require.False(t, b3Persisted(t, m, "did not settle"), "a transient outcome is never durable")
	require.NotNil(t, v.cache.DirtyItem(name))
	require.Equal(t, payload, string(b3OpenBytes(t, v, name)))
	// A memory-only hold refuses delete and rename like a durable one.
	require.ErrorIs(t, v.Remove(name), EPERM)
	require.ErrorIs(t, v.Rename(name, "folder/renamed.txt"), EPERM)
	require.Equal(t, payload, string(b3OpenBytes(t, v, name)))

	fixture.mu.Lock()
	recovered, fixture.failGets = true, 0
	fixture.mu.Unlock()
	close(wake)
	require.Eventually(t, func() bool {
		return v.cache.DirtyItem(name) == nil && v.cache.HeldItem(name) == ""
	}, 10*time.Second, time.Millisecond)
	v.cache.WaitGuardedReconcile()
	require.False(t, b3Persisted(t, m, "did not settle"))
	require.Equal(t, payload, string(b3OpenBytes(t, v, name)))
}

// A mount cancelled while a background reconciliation is in flight writes
// nothing, even though the server would now prove the result: no hold, no
// journal change and no clean transition reach the disk.
func TestB3GuardedRestartCancelledWritesNothing(t *testing.T) {
	const name, payload = "folder/pending.txt", "pending bytes of a cancelled mount"
	m, fixture, _ := b3PendingRestart(t, payload)
	var v *VFS
	armed, cancelled := false, false
	fixture.statusHook = func() {
		m.remote.(fs.DirCacheFlusher).DirCacheFlush()
		fixture.mu.Lock()
		fixture.failGets = 1 << 20
		fixture.mu.Unlock()
	}
	// The retry adopts the durable receipt by listing its parent; the mount
	// is cancelled during that read.
	fixture.listHook = func(parent string) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		if armed && parent == "folder-1" && !cancelled {
			cancelled = true
			v.cancel()
		}
	}
	slept, wake := b3InjectReconcileSleep(t)

	v = m.restartClient(t)
	t.Cleanup(v.Shutdown)
	b3VFSReceive(t, slept)
	require.Contains(t, v.cache.HeldItem(name), "reconcile did not settle")
	before := b3CacheFiles(t, m)
	fixture.mu.Lock()
	armed, fixture.failGets = true, 0
	fixture.mu.Unlock()
	close(wake)

	require.Eventually(t, func() bool {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		return cancelled
	}, 5*time.Second, time.Millisecond)
	// Not with require.Never: its last check can outlive the test.
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		require.Equal(t, before, b3CacheFiles(t, m))
	}
}

// The VFS fence itself finds another file id at the name: the backend proof
// read the result, then an intruder took the name before installation.
func TestB3GuardedRestartFenceDetectsIntruder(t *testing.T) {
	const name, payload = "folder/pending.txt", "pending bytes whose name is taken late"
	m, fixture, session := b3PendingRestart(t, payload)
	moved, lists := false, 0
	fixture.statusHook = func() {
		m.remote.(fs.DirCacheFlusher).DirCacheFlush()
		fixture.mu.Lock()
		moved = true
		fixture.mu.Unlock()
	}
	// The backend re-proof lists the parent first; the VFS fence lists it next.
	fixture.listHook = func(parent string) {
		fixture.mu.Lock()
		swap := false
		if moved && parent == "folder-1" {
			lists++
			swap = lists == 2
		}
		fixture.mu.Unlock()
		if swap {
			fixture.setEntry("file-"+session, "pending.txt", "file", "elsewhere-1")
			fixture.setEntry("intruder", "pending.txt", "file", "folder-1")
		}
	}

	v := m.restartClient(t)
	t.Cleanup(v.Shutdown)

	require.Equal(t, "vfs cache: guarded name does not hold the result", v.cache.HeldItem(name))
	require.True(t, b3Persisted(t, m, "guarded name does not hold the result"))
	require.Equal(t, payload, string(b3OpenBytes(t, v, name)))
}

// Adoption after an outage may re-home the item: the parent was renamed on the
// server meanwhile. The overlay published at the held path goes, and the new
// path binds the real object.
func TestB3GuardedRestartAdoptsUnderRenamedParent(t *testing.T) {
	const payload = "pending bytes whose parent was renamed during an outage"
	m, fixture, session := b3PendingRestart(t, payload)
	fixture.setEntry("folder-1", "renamed", "folder", "")
	fixture.mu.Lock()
	fixture.uploads[session].segments = []string{"renamed"}
	fixture.failGets = 1 << 20
	fixture.mu.Unlock()
	slept, wake := b3InjectReconcileSleep(t)

	v := m.restartClient(t)
	t.Cleanup(v.Shutdown)
	b3VFSReceive(t, slept)
	require.Contains(t, v.cache.HeldItem("folder/pending.txt"), "reconcile did not settle")
	require.Equal(t, payload, string(b3OpenBytes(t, v, "folder/pending.txt")))

	fixture.mu.Lock()
	fixture.failGets = 0
	fixture.mu.Unlock()
	close(wake)
	require.Eventually(t, func() bool {
		return v.cache.DirtyItem("folder/pending.txt") == nil && v.cache.DirtyItem("renamed/pending.txt") == nil
	}, 10*time.Second, time.Millisecond)
	v.cache.WaitGuardedReconcile()

	// Drop the client's stale alias for the old parent name; only the local
	// overlay could still answer at the held path.
	m.remote.(fs.DirCacheFlusher).DirCacheFlush()
	_, err := v.Stat("folder/pending.txt")
	require.Error(t, err, "no entry may remain at the held path")
	b3VFSID(t, v, "renamed/pending.txt", "file-"+session)
	require.Equal(t, payload, string(b3OpenBytes(t, v, "renamed/pending.txt")))
}

func (f *b3ReconcileFixture) statusCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status
}

// b3WritebackUntilClean runs every further write-back pass of name at once
// until the item is clean.
func b3WritebackUntilClean(t *testing.T, v *VFS, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		if v.cache.DirtyItem(name) == nil {
			return true
		}
		for _, info := range v.cache.Queue()["queue"].([]writeback.QueueInfo) {
			if info.Name == name && !info.Uploading && info.Tries > 0 {
				_ = v.cache.QueueSetExpiry(info.ID, time.Now(), 0)
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond)
}

// b3RewriteDuringAttempt cancels a new file's attempt at its completion by a
// single in-place rewrite, stops the mount and lets the old completion run.
// commit decides whether that completion is published.
func b3RewriteDuringAttempt(t *testing.T, name, first, second string, commit bool) (*b3RestartMount, *b3ReconcileFixture) {
	t.Helper()
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	release := make(chan struct{})
	var released sync.Once
	fixture.completeHook = func(*b3Upload) { <-release }
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)
	t.Cleanup(func() { released.Do(func() { close(release) }) })

	b3WritePending(t, v, name, first)
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes == 1
	}, 5*time.Second, time.Millisecond)
	stale := fixture.uploadID(t)
	// One in-place write: a single mutation starts the new generation.
	h, err := v.OpenFile(name, os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = h.WriteAt([]byte(second[:5]), 0)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	v.Shutdown()
	released.Do(func() { close(release) })
	require.False(t, b3Persisted(t, m, stale), "the stale session must not survive into the new generation")
	fixture.mu.Lock()
	fixture.completeHook = nil
	fixture.mu.Unlock()
	if commit {
		fixture.reveal()
	}
	return m, fixture
}

// A rewrite which cancels an attempt before its session reaches the journal
// starts a generation that has sent nothing. A restart must queue it without
// asking the server about the stale session, and write-back must complete it.
func TestGuardJournalDropsAttemptIdentityOnNewGeneration(t *testing.T) {
	const name, first, second = "folder/rewritten.txt", "first generation bytes", "FIRST generation bytes"
	m, fixture := b3RewriteDuringAttempt(t, name, first, second, false)

	statuses := fixture.statusCount()
	v := m.restart(t)
	t.Cleanup(v.Shutdown)
	require.Equal(t, statuses, fixture.statusCount(), "restart must not ask about the stale session")
	require.NotNil(t, v.cache.DirtyItem(name))
	require.Empty(t, v.cache.HeldItem(name))
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool {
		_, _, completes, _, _ := fixture.counts()
		return completes == 2
	}, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, second, string(fixture.uploadContent(fixture.uploadIDForParent(t, "folder-1"))))
}

// When the cancelled attempt's completion commits after the new generation
// dropped its identity, the new generation's create meets an occupied slot
// and holds; it never publishes a duplicate.
func TestGuardOldAttemptCommitAfterRewriteHolds(t *testing.T) {
	const name, first, second = "folder/rewritten.txt", "first generation bytes", "FIRST generation bytes"
	m, fixture := b3RewriteDuringAttempt(t, name, first, second, true)

	v := m.restart(t)
	t.Cleanup(v.Shutdown)
	forceWriteback(t, v, name)
	require.Eventually(t, func() bool { return v.cache.HeldItem(name) != "" }, 10*time.Second, 5*time.Millisecond)
	creates, _, completes, _, _ := fixture.counts()
	require.Equal(t, 1, creates, "no second session may be created")
	require.Equal(t, 1, completes)
	require.Equal(t, 1, b3EntriesNamed(fixture, "rewritten.txt"))
	fixture.mu.Lock()
	require.Equal(t, []string{"upload_destination_changed"}, fixture.refusals)
	fixture.mu.Unlock()
	require.NotNil(t, v.cache.DirtyItem(name))
	require.Equal(t, second, string(b3OpenBytes(t, v, name)))
}

func b3EntriesNamed(f *b3ReconcileFixture, name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, entry := range f.entries {
		if entry.Name == name && entry.Status == "active" {
			n++
		}
	}
	return n
}

// b3EditedBytes replaces "original version bytes" with different content and
// a different size.
const b3EditedBytes = "EDITED version bytes, now longer"

// b3EditInPlace overwrites name from offset 0 without truncation, so the
// original is verified before the first byte changes.
func b3EditInPlace(t *testing.T, v *VFS, name, content string) {
	t.Helper()
	h, err := v.OpenFile(name, os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = h.WriteAt([]byte(content), 0)
	require.NoError(t, err)
	require.NoError(t, h.Close())
	require.NotNil(t, v.cache.DirtyItem(name))
}

// b3ReplacedVersion asserts the server replaced seed in place with content.
func b3ReplacedVersion(t *testing.T, v *VFS, fixture *b3ReconcileFixture, name, seed, content string) {
	t.Helper()
	require.Eventually(t, func() bool { return v.cache.DirtyItem(name) == nil }, 10*time.Second, 5*time.Millisecond)
	require.Empty(t, v.cache.HeldItem(name))
	creates, _, _, _, _ := fixture.counts()
	require.Equal(t, 1, creates)
	require.Equal(t, 1, b3EntriesNamed(fixture, path.Base(name)))
	fixture.mu.Lock()
	upload := fixture.uploads[fixture.uploadOrder[len(fixture.uploadOrder)-1]]
	require.Equal(t, seed, upload.expected)
	require.Equal(t, content, string(upload.content))
	require.EqualValues(t, 2, fixture.entries[seed].Generation)
	require.EqualValues(t, len(content), fixture.entries[seed].Size)
	fixture.mu.Unlock()
	require.Equal(t, content, string(b3OpenBytes(t, v, name)))
}

// A live guarded edit which changes an existing file's bytes and size is
// uploaded over the same file id and ends clean.
func TestGuardEditOfExistingFileUploads(t *testing.T) {
	const name = "folder/edited.txt"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	seed := fixture.seedFile("folder-1", "edited.txt", "original version bytes")
	fixture.completeHook = func(*b3Upload) { fixture.reveal() }
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)
	b3EditInPlace(t, v, name, b3EditedBytes)
	forceWriteback(t, v, name)
	b3ReplacedVersion(t, v, fixture, name, seed, b3EditedBytes)
}

// A remote version written by someone else after the local cache was filled
// still refuses the first local mutation: the original is verified there.
func TestGuardEditRefusesForeignRemoteChange(t *testing.T) {
	const name, original = "folder/edited.txt", "original version bytes"
	m := b3NewRestartMount(t)
	fixture := newB3ReconcileFixture()
	fixture.addFolder("folder-1", "folder", "")
	seed := fixture.seedFile("folder-1", "edited.txt", original)
	v := m.start(t, fixture)
	t.Cleanup(v.Shutdown)
	require.Equal(t, original, string(b3OpenBytes(t, v, name)))

	foreign := "FOREIGN version bytes!"
	require.Len(t, foreign, len(original))
	fixture.mu.Lock()
	fixture.uploads[strings.TrimPrefix(seed, "file-")].content = []byte(foreign)
	entry := fixture.entries[seed]
	entry.Generation = 2
	entry.Hash = &api.FileHash{Algorithm: "blake3", Value: tdhash.SumString([]byte(foreign))}
	fixture.mu.Unlock()

	h, err := v.OpenFile(name, os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, writeErr := h.WriteAt([]byte(b3EditedBytes), 0)
	closeErr := h.Close()
	require.Error(t, errors.Join(writeErr, closeErr), "a stale local original must not be edited")
	creates, _, _, _, _ := fixture.counts()
	require.Zero(t, creates)
	fixture.mu.Lock()
	require.EqualValues(t, 2, fixture.entries[seed].Generation)
	fixture.mu.Unlock()
}

// An edit of an existing version keeps its frozen incarnation across a
// restart: a restore can repeat the version's generation, so only the
// server's incarnation check may admit or refuse it.
func TestGuardRestartKeepsIncarnationForExistingVersion(t *testing.T) {
	const name, original = "folder/edited.txt", "original version bytes"
	edit := func(t *testing.T, rotate bool) (*VFS, *b3ReconcileFixture, string) {
		m := b3NewRestartMount(t)
		fixture := newB3ReconcileFixture()
		fixture.addFolder("folder-1", "folder", "")
		seed := fixture.seedFile("folder-1", "edited.txt", original)
		fixture.completeHook = func(*b3Upload) { fixture.reveal() }
		v := m.start(t, fixture)
		t.Cleanup(v.Shutdown)
		b3EditInPlace(t, v, name, b3EditedBytes)
		v.Shutdown()
		if rotate {
			fixture.mu.Lock()
			fixture.recovery = uuid.NewString()
			fixture.mu.Unlock()
		}
		v = m.restart(t)
		t.Cleanup(v.Shutdown)
		require.Empty(t, v.cache.HeldItem(name))
		forceWriteback(t, v, name)
		return v, fixture, seed
	}

	t.Run("same incarnation replaces the same file", func(t *testing.T) {
		v, fixture, seed := edit(t, false)
		b3ReplacedVersion(t, v, fixture, name, seed, b3EditedBytes)
	})

	t.Run("rotated incarnation holds without a create", func(t *testing.T) {
		v, fixture, seed := edit(t, true)
		require.Eventually(t, func() bool { return v.cache.HeldItem(name) != "" }, 10*time.Second, 5*time.Millisecond)
		creates, _, _, _, _ := fixture.counts()
		require.Zero(t, creates)
		fixture.mu.Lock()
		require.Equal(t, []string{"upload_recovery_changed"}, fixture.refusals)
		require.EqualValues(t, 1, fixture.entries[seed].Generation)
		fixture.mu.Unlock()
		require.Equal(t, b3EditedBytes, string(b3OpenBytes(t, v, name)))
	})
}

// A journal which recorded an attempt is still reconciled read-only against
// the server, not queued as never attempted.
func TestGuardRestartWithAttemptStillReconciles(t *testing.T) {
	const name, payload = "folder/pending.txt", "attempted bytes reconcile as before"
	m, fixture, _ := b3PendingRestart(t, payload)
	creates, _, _, _, _ := fixture.counts()
	statuses := fixture.statusCount()

	v := m.restartClient(t)
	t.Cleanup(v.Shutdown)

	require.Greater(t, fixture.statusCount(), statuses, "the recorded session is reconciled at the server")
	created, _, _, _, _ := fixture.counts()
	require.Equal(t, creates, created)
	require.Nil(t, v.cache.DirtyItem(name))
	require.Empty(t, v.cache.HeldItem(name))
	require.Equal(t, payload, string(b3OpenBytes(t, v, name)))
}
