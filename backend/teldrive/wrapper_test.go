package teldrive

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/rclone/rclone/backend/combine"
	_ "github.com/rclone/rclone/backend/compress"
	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	_ "github.com/rclone/rclone/backend/union"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type wrapSession struct {
	api.UploadSession
	parts map[int][]byte
	sizes map[int]int64               // if not nil, parts has only the hashes of the blocks, see preferred
	guard *api.GuardedSlotExpectation // nil for an ordinary upload
	key   string
	lost  bool         // its folder was deleted before it stored a file: over for good, also if the folder comes back
	bare  map[int]bool // parts stored without a checksum
}

// sum returns the tree hash of parts that follow each other.
func (s *wrapSession) sum(kept []byte) string {
	if s.sizes == nil {
		return tdhash.SumString(kept)
	}
	return hex.EncodeToString(tdhash.SumBlockHashes(kept))
}

// stored describes a part to the client.
func (s *wrapSession) stored(part int) api.UploadPart {
	kept := s.parts[part]
	size := int64(len(kept))
	if s.sizes != nil {
		size = s.sizes[part]
	}
	stored := api.UploadPart{UploadId: s.ID, PartNo: part, State: "stored", PlainSize: size}
	if !s.bare[part] {
		stored.Checksum = s.sum(kept)
	}
	return stored
}

// refuse answers a request that needs a session which has not ended.
func (s *wrapSession) refuse(w http.ResponseWriter) bool {
	switch s.State {
	case "overdue":
		apiErrorReply(w, http.StatusGone, "upload_expired")
	case "aborted", "expired":
		apiErrorReply(w, http.StatusConflict, "upload_invalid_state")
	default:
		return false
	}
	return true
}

// folderGone answers a request for a session whose folder is deleted.
func (s *wrapServer) folderGone(w http.ResponseWriter, session *wrapSession) bool {
	if session.State != "completed" && s.dead(session.ParentId) {
		session.State, session.lost = "aborted", true
	}
	if session.lost {
		apiErrorReply(w, http.StatusConflict, "upload_parent_unavailable")
	}
	return session.lost
}

func (s *wrapServer) dead(folder string) bool {
	return folder != "" && (s.files[folder] == nil || s.files[folder].Status != "active")
}

// wrapServer adds uploads, server-side copies and file contents to moveServer.
// A completion that does not match the stored parts is refused, as on the server.
type wrapServer struct {
	*moveServer
	key          string // differs per server: rclone keeps opened remotes, and a port can be used again
	content      map[string][]byte
	sessions     map[string]*wrapSession
	order        []string
	guarded      int                          // guarded sessions
	resumed      int                          // part listings, which only a resumed upload needs
	failPart     func(session, part int) bool // by 1-based session and part
	loseDone     func(session int) bool       // completed, but the client gets only 503
	copies       map[string]string            // result of each copy by Idempotency-Key, "" for a refusal
	copyPost     func(post int) int           // status sent instead of the answer to this copy request, 0 for none; 4xx: not applied
	posts        int                          // copy requests
	failCopy     func(n int) string           // fails the n-th copy that runs: "failed", "running", "running, first answer lost", or "" for none
	copyRuns     int                          // copies that ran
	conflictCode string                       // of a refused copy, "conflict" if empty
	lost         func(block int64) bool       // the content in this block of each file is gone
	refuseLookup func() bool                  // lookups of one name get 403
	server       copyServer                   // how it repeats a stored failure
	refuse       func(name string) int        // status that refuses a new upload, 0 for none
	loseNew      func(name string) bool       // session created, but the client gets only 503
	dropDone     func(session int) bool       // completion not applied, and the client gets only 504
	dones        int                          // completions
	beforeDone   func(session int)            // runs before a completion is looked at, without the lock
	onDone       func()                       // runs before the answer to a completion
	stored       []string                     // ids of all files, the oldest first
	onGet        func(session int)            // runs before a session is read, without the lock
	onPart       func(session, part int)      // runs after a part was received, without the lock
	onDelete     func(session int) int        // runs before a session ends; status sent instead, 0 for none
	afterDelete  func()                       // runs before the answer to a session that ended, without the lock
	onMissing    func(http.ResponseWriter)    // answers a read of a session without a file instead of 404 not_found
	failGet      string                       // 503 for a read of "session" or its "parts", 404 for "parts missing"
	preferred    bool                         // sessions get the part size that the client asks for, and as such parts are large, only their hashes are kept
	requests     []string                     // method and path of each request
	encrypts     bool                         // every upload is encrypted, also if the client did not ask for it
	unhashed     bool                         // ordinary uploads are stored without checksums, unless the client sends them
	deafSums     bool                         // ignores checksums from the client
	sums         int                          // parts that came with a checksum
}

// copyServer is the behaviour of a version of the server when the
// Idempotency-Key of a failed copy comes again.
type copyServer int

const (
	copyFailedServer  copyServer = iota // 503 copy_failed, 409 copy_conflict
	copyStoredServer                    // the first error again
	copyKeylessServer                   // 2.0.19: runs again
)

// failedCopy returns the answer to a copy that fails or has failed under key.
func (s *wrapServer) failedCopy(key string) (status int, code string) {
	result, replay := s.copies[key]
	if s.server == copyKeylessServer {
		delete(s.copies, key)
		replay = false
	}
	if !replay {
		s.copyRuns++
		if s.failCopy == nil {
			return 0, ""
		}
		if result = s.failCopy(s.copyRuns); result == "" {
			return 0, ""
		}
		s.copies[key] = result
	}
	switch {
	case result == "running, first answer lost" && !replay:
		return http.StatusServiceUnavailable, "unavailable"
	case strings.HasPrefix(result, "running"):
		return http.StatusConflict, "conflict"
	case result == "failed" && replay && s.server == copyFailedServer:
		return http.StatusServiceUnavailable, "copy_failed"
	case result == "failed":
		return http.StatusInternalServerError, "internal_error"
	}
	return 0, ""
}

func newWrapServer(t *testing.T) *wrapServer {
	s := &wrapServer{
		moveServer: &moveServer{t: t, files: map[string]*api.FileInfo{}},
		key:        uuid.NewString(),
		content:    map[string][]byte{}, sessions: map[string]*wrapSession{},
		copies: map[string]string{},
	}
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	s.url = server.URL
	return s
}

func (s *wrapServer) store(parent, name string, modTime time.Time, data []byte) *api.FileInfo {
	if old := s.child(parent, name); old != nil {
		s.trash(old.Id)
	}
	file := &api.FileInfo{
		Id: uuid.NewString(), ParentId: parent, Name: name, Kind: "file", Status: "active", ModTime: modTime,
		Size: int64(len(data)), Hash: &api.FileHash{Algorithm: "blake3", Value: tdhash.SumString(data)}, Generation: 1,
	}
	s.files[file.Id], s.content[file.Id] = file, data
	s.stored = append(s.stored, file.Id)
	return file
}

// acceptParts ends failPart. Requests of the attempt before can still run.
func (s *wrapServer) acceptParts() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failPart = nil
}

func (s *wrapServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := legacyContentPath(r.URL.Path)
	id, isContent := strings.CutSuffix(strings.TrimPrefix(p, "/api/v1/files/"), "/content")
	source, isCopy := strings.CutSuffix(strings.TrimPrefix(p, "/api/v1/files/"), "/copy")
	if r.Method == http.MethodPut {
		// A copy within the remote reads the body from this server.
		var body []byte
		var err error
		if s.preferred {
			hasher := tdhash.New()
			r.ContentLength, err = io.Copy(hasher, r.Body)
			body = hasher.(interface{ BlockHashes() []byte }).BlockHashes()
		} else {
			body, err = io.ReadAll(r.Body)
		}
		if err != nil {
			return // the client cancelled the part, so nothing is stored
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	s.mu.Lock()
	s.requests = append(s.requests, r.Method+" "+p)
	switch {
	case strings.HasPrefix(p, "/api/v1/uploads"):
		defer s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		s.serveUpload(w, r, strings.Split(strings.TrimPrefix(strings.TrimPrefix(p, "/api/v1/uploads"), "/"), "/"))
	case p == "/api/v1/files" && r.URL.Query().Get("scope") == "recursive":
		defer s.mu.Unlock()
		page := api.ReadMetadataResponse{Files: []api.FileInfo{}}
		for _, file := range s.files {
			if file.Status == "active" {
				page.Files = append(page.Files, *file)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	case p == "/api/v1/files" && r.URL.Query().Has("name") && s.refuseLookup != nil && s.refuseLookup():
		defer s.mu.Unlock()
		apiErrorReply(w, http.StatusForbidden, "forbidden")
	case isContent:
		file, data := s.files[id], s.content[id]
		s.mu.Unlock()
		if file == nil {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		var start int64
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &start)
		if s.lost != nil && s.lost(start/tdhash.BlockSize) {
			apiErrorReply(w, http.StatusGone, "content_unavailable")
			return
		}
		w.Header().Set("Etag", `"`+file.Hash.Value+`"`)
		http.ServeContent(w, r, "", file.ModTime, bytes.NewReader(data))
	case isCopy:
		defer s.mu.Unlock()
		var body api.FileCopy
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		s.posts++
		status := 0
		if s.copyPost != nil {
			status = s.copyPost(s.posts)
		}
		if status/100 == 4 {
			apiErrorReply(w, status, "refused")
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if failed, code := s.failedCopy(key); failed != 0 {
			if status != 0 {
				failed, code = status, "unavailable"
			}
			apiErrorReply(w, failed, code)
			return
		}
		result, replay := s.copies[key]
		if !replay {
			if s.child(body.ParentId, body.Name) == nil {
				result = s.store(body.ParentId, body.Name, s.files[source].ModTime, s.content[source]).Id
			}
			s.copies[key] = result
		}
		if status != 0 {
			apiErrorReply(w, status, "unavailable")
			return
		}
		if result == "" {
			apiErrorReply(w, http.StatusConflict, cmp.Or(s.conflictCode, "conflict"))
			return
		}
		if s.files[result].Status != "active" {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.files[result])
	default:
		s.mu.Unlock()
		s.moveServer.ServeHTTP(w, r)
	}
}

func (s *wrapServer) serveUpload(w http.ResponseWriter, r *http.Request, segments []string) {
	guarded := segments[0] == "guarded"
	if guarded {
		w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
		w.Header().Set(uploadGuardHeader, "1")
		segments = append(segments[1:], "")
		if segments[0] == "" && r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "{}")
			return
		}
		assert.Equal(s.t, guardedIncarnationFixture, r.Header.Get(recoveryIncarnationHeader))
	}
	if segments[0] == "" && r.Method == http.MethodGet {
		page := api.UploadSessionPage{Items: []api.UploadSession{}}
		for _, id := range s.order {
			if session := s.sessions[id]; session.State == "open" {
				page.Items = append(page.Items, session.UploadSession)
			}
		}
		_ = json.NewEncoder(w).Encode(page)
		return
	}
	if segments[0] == "" {
		var body api.UploadCreateRequest
		var guard *api.GuardedSlotExpectation
		if guarded {
			var request api.GuardedUploadCreateRequest
			assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&request))
			body = api.UploadCreateRequest{Name: request.Name, Size: request.Size, MimeType: request.MimeType, ModTime: request.ModTime, ConflictPolicy: "fail", PreferredPartSize: request.PreferredPartSize}
			if request.Destination.ParentID != nil {
				body.ParentId = *request.Destination.ParentID
			}
			guard = &request.Destination.Expected
			s.guarded++
		} else {
			assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		}
		if s.refuse != nil {
			if status := s.refuse(body.Name); status != 0 {
				apiErrorReply(w, status, "refused")
				return
			}
		}
		for _, id := range s.order {
			if session := s.sessions[id]; session.key == r.Header.Get("Idempotency-Key") {
				if s.folderGone(w, session) || session.refuse(w) {
					return
				}
				if s.loseNew != nil && s.loseNew(body.Name) {
					apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
					return
				}
				_ = json.NewEncoder(w).Encode(session.UploadSession)
				return
			}
		}
		if s.dead(body.ParentId) {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		session := &wrapSession{guard: guard, key: r.Header.Get("Idempotency-Key"), parts: map[int][]byte{}, bare: map[int]bool{}, UploadSession: api.UploadSession{
			ID: uuid.NewString(), ParentId: body.ParentId, Name: body.Name, ExpectedSize: body.Size, MimeType: body.MimeType,
			ModTime: body.ModTime, Encryption: body.Encryption || s.encrypts, ConflictPolicy: body.ConflictPolicy, State: "open",
			PartSize: tdhash.BlockSize, RequiresCompletionManifest: true, ExpiresAt: time.Now().Add(time.Hour),
		}}
		if s.preferred {
			session.PartSize, session.sizes = body.PreferredPartSize, map[int]int64{}
		}
		s.sessions[session.ID] = session
		s.order = append(s.order, session.ID)
		if s.loseNew != nil && s.loseNew(body.Name) {
			apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		_ = json.NewEncoder(w).Encode(session.UploadSession)
		return
	}
	session := s.sessions[segments[0]]
	if session == nil || r.Method != http.MethodGet && guarded != (session.guard != nil) {
		s.t.Errorf("unexpected upload request: %s %s", r.Method, r.URL.Path)
		apiErrorReply(w, http.StatusNotFound, "not_found")
		return
	}
	number := slices.Index(s.order, session.ID) + 1
	if r.Method != http.MethodDelete && s.folderGone(w, session) {
		return
	}
	switch {
	case r.Method == http.MethodGet && (len(segments) == 1 || segments[1] == ""):
		if s.onGet != nil {
			s.mu.Unlock()
			s.onGet(number)
			s.mu.Lock()
		}
		if guarded && session.State == "completed" && s.loseDone != nil && s.loseDone(number) {
			apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		if s.failGet == "session" {
			apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		if session.State == "overdue" {
			apiErrorReply(w, http.StatusGone, "upload_expired")
			return
		}
		if session.State == "changed" {
			apiErrorReply(w, http.StatusConflict, "upload_destination_changed")
			return
		}
		if file := s.files[session.FileId]; session.State == "missing" || session.State == "completed" && (file == nil || file.Status != "active") {
			if s.onMissing != nil {
				s.onMissing(w)
				return
			}
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		_ = json.NewEncoder(w).Encode(session.UploadSession)
	case r.Method == http.MethodGet:
		if s.failGet == "parts" {
			apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		if s.failGet == "parts missing" {
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		}
		s.resumed++
		page := api.UploadPartPage{Items: []api.UploadPart{}}
		for part := range session.parts {
			page.Items = append(page.Items, session.stored(part))
		}
		_ = json.NewEncoder(w).Encode(page)
	case r.Method == http.MethodPut:
		part, err := strconv.Atoi(segments[2])
		assert.NoError(s.t, err)
		data, err := io.ReadAll(r.Body)
		assert.NoError(s.t, err)
		sum := r.Header.Get(partChecksumHeader)
		if sum != "" && !s.deafSums && sum != session.sum(data) {
			apiErrorReply(w, http.StatusConflict, "hash_mismatch")
			return
		}
		if s.onPart != nil {
			s.mu.Unlock()
			s.onPart(number, part)
			s.mu.Lock()
		}
		if s.failPart != nil && s.failPart(number, part) {
			apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		if stored, ok := session.parts[part]; ok && !bytes.Equal(stored, data) {
			apiErrorReply(w, http.StatusConflict, "upload_part_conflict")
			return
		}
		if session.State != "open" && session.State != "completed" {
			apiErrorReply(w, http.StatusConflict, "upload_invalid_state")
			return
		}
		if _, ok := session.parts[part]; !ok {
			session.bare[part] = s.unhashed && session.guard == nil && (sum == "" || s.deafSums)
			if sum != "" {
				s.sums++
			}
		}
		session.parts[part] = data
		if session.sizes != nil {
			session.sizes[part] = r.ContentLength
		}
		_ = json.NewEncoder(w).Encode(session.stored(part))
	case r.Method == http.MethodPost:
		var body api.UploadCompleteRequest
		assert.NoError(s.t, json.NewDecoder(r.Body).Decode(&body))
		s.dones++
		if s.dropDone != nil && s.dropDone(number) {
			apiErrorReply(w, http.StatusGatewayTimeout, "timeout")
			return
		}
		if s.beforeDone != nil {
			s.mu.Unlock()
			s.beforeDone(number)
			s.mu.Lock()
		}
		if session.refuse(w) {
			return
		}
		var data []byte
		size := int64(0)
		for part := 1; part <= len(session.parts); part++ {
			data = append(data, session.parts[part]...)
			size += session.stored(part).PlainSize
		}
		if body.Hash == nil || body.Size != size || body.Hash.Value != session.sum(data) {
			apiErrorReply(w, http.StatusConflict, "hash_mismatch")
			return
		}
		if session.State != "completed" {
			if session.guard != nil {
				current := api.GuardedSlotExpectation{Kind: "absent"}
				if file := s.child(session.ParentId, session.Name); file != nil {
					current = api.GuardedSlotExpectation{Kind: "version", FileID: file.Id, Generation: strconv.FormatInt(file.Generation, 10)}
				}
				if current != *session.guard {
					apiErrorReply(w, http.StatusConflict, "upload_destination_changed")
					return
				}
			}
			session.State, session.FileId = "completed", s.store(session.ParentId, session.Name, session.ModTime, data).Id
			s.files[session.FileId].Size, s.files[session.FileId].Hash.Value = size, body.Hash.Value
			if session.guard != nil {
				session.CompletedReceipt = &api.GuardedCompletedReceipt{
					AdmissionKey: session.key, UploadId: session.ID, Size: body.Size, Hash: *body.Hash,
					Result: api.GuardedFileEntry{FileInfo: *s.files[session.FileId]},
				}
			}
		}
		if s.onDone != nil {
			s.onDone()
		}
		if s.loseDone != nil && s.loseDone(number) {
			apiErrorReply(w, http.StatusServiceUnavailable, "unavailable")
			return
		}
		w.Header().Set("Etag", `"1"`)
		w.Header().Set("Location", "/files/"+session.FileId)
		_ = json.NewEncoder(w).Encode(s.files[session.FileId])
	case r.Method == http.MethodDelete:
		if s.onDelete != nil {
			if status := s.onDelete(number); status != 0 {
				apiErrorReply(w, status, "unavailable")
				return
			}
		}
		switch session.State {
		case "completed":
			apiErrorReply(w, http.StatusConflict, "upload_invalid_state")
			return
		case "overdue":
			apiErrorReply(w, http.StatusGone, "upload_expired")
			return
		case "missing":
			apiErrorReply(w, http.StatusNotFound, "not_found")
			return
		case "open":
			session.State = "aborted"
		}
		if s.afterDelete != nil {
			s.mu.Unlock()
			s.afterDelete()
			s.mu.Lock()
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

type wrapCase struct {
	name, backend, dir string
	opt                configmap.Simple
	upstream           string // option that names the TelDrive remote, "remote" if empty
}

func wrapCases() []wrapCase {
	return []wrapCase{
		{name: "crypt", backend: "crypt", opt: configmap.Simple{"password": obscure.MustObscure("fixture")}},
		{name: "chunker", backend: "chunker", opt: configmap.Simple{"chunk_size": "1G"}},
		{name: "chunker small chunks", backend: "chunker", opt: configmap.Simple{"chunk_size": "500B"}},
		{name: "hasher", backend: "hasher", opt: configmap.Simple{"hashes": "md5", "max_age": "0"}},
		{name: "compress", backend: "compress"},
		{name: "combine", backend: "combine", dir: "up/", upstream: "upstreams"},
		{name: "union", backend: "union", upstream: "upstreams"},
	}
}

// streamCases is wrapCases and plain TelDrive, without the case that cuts a
// large stream into more than 1000 uploads.
func streamCases() []wrapCase {
	cases := append(wrapCases(), wrapCase{name: "plain", backend: "teldrive"})
	return slices.DeleteFunc(cases, func(tc wrapCase) bool { return tc.name == "chunker small chunks" })
}

// wrap returns a new instance of the wrapping remote, with nothing cached.
func (s *wrapServer) wrap(ctx context.Context, tc wrapCase, guarded bool) fs.Fs {
	s.t.Helper()
	remote := ":teldrive,api_key=" + s.key + ",guarded_upload=" + strconv.FormatBool(guarded) + ",api_host='" + s.url + "':"
	info, err := fs.Find(tc.backend)
	require.NoError(s.t, err)
	set := configmap.Simple{"remote": remote}
	if tc.backend == "teldrive" {
		set = configmap.Simple{"api_key": s.key, "api_host": s.url, "guarded_upload": strconv.FormatBool(guarded)}
	}
	if tc.upstream != "" {
		set = configmap.Simple{tc.upstream: strings.Repeat(`"`+s.t.TempDir()+`:ro" `, 1-len(tc.dir)/3) + `"` + strings.TrimSuffix(tc.dir, "/") + strings.Repeat("=", len(tc.dir)/3) + remote + `"`}
	}
	for key, value := range tc.opt {
		set[key] = value
	}
	m := fs.ConfigMap(info.Prefix, info.Options, "wrapped", nil)
	m.AddGetter(set, configmap.PriorityNormal)
	f, err := info.NewFs(ctx, "wrapped", "", m)
	require.NoError(s.t, err)
	return f
}

func wrapContext(t *testing.T) context.Context {
	ctx := moveContext(t)
	fs.GetConfig(ctx).CommandRunID = fs.NewCommandRunID()
	return ctx
}

func wrapSource(ctx context.Context, t *testing.T, data []byte) fs.Object {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "source"), data, 0o600))
	require.NoError(t, os.Chtimes(filepath.Join(dir, "source"), time.Unix(1000, 0), time.Unix(1000, 0)))
	f, err := fs.NewFs(ctx, dir)
	require.NoError(t, err)
	o, err := f.NewObject(ctx, "source")
	require.NoError(t, err)
	return o
}

func requireWrapped(ctx context.Context, t *testing.T, f fs.Fs, want map[string][]byte) {
	t.Helper()
	got := map[string]int64{}
	require.NoError(t, operations.ListFn(ctx, f, func(o fs.Object) { got[o.Remote()] = o.Size() }))
	require.Len(t, got, len(want), "%v", got)
	for remote, data := range want {
		o, err := f.NewObject(ctx, remote)
		require.NoError(t, err, remote)
		in, err := o.Open(ctx)
		require.NoError(t, err, remote)
		content, err := io.ReadAll(in)
		require.NoError(t, err, remote)
		require.NoError(t, in.Close())
		require.True(t, bytes.Equal(data, content), "%s: wrong contents, %d bytes", remote, len(content))
	}
}

func eachCase(t *testing.T, cases []wrapCase, run func(t *testing.T, tc wrapCase, guarded bool)) {
	for _, tc := range cases {
		for _, guarded := range []bool{false, true} {
			name := tc.name
			if guarded {
				name += " guarded"
			}
			t.Run(name, func(t *testing.T) { run(t, tc, guarded) })
		}
	}
}

func TestWrapperCopyAndMove(t *testing.T) {
	eachCase(t, wrapCases(), func(t *testing.T, tc wrapCase, guarded bool) {
		ctx := wrapContext(t)
		s := newWrapServer(t)
		first, second := bytes.Repeat([]byte("first "), 200), bytes.Repeat([]byte("second"), 300)
		a, b, c, d := tc.dir+"d/a", tc.dir+"d/b", tc.dir+"d/c", tc.dir+"e/d"
		object := func(f fs.Fs, remote string) fs.Object {
			t.Helper()
			o, err := f.NewObject(ctx, remote)
			require.NoError(t, err)
			return o
		}
		f := s.wrap(ctx, tc, guarded)

		_, err := operations.Copy(ctx, f, nil, a, wrapSource(ctx, t, first))
		require.NoError(t, err, "copy new")
		_, err = operations.Copy(ctx, f, nil, b, wrapSource(ctx, t, first))
		require.NoError(t, err, "copy second")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{a: first, b: first})

		_, err = operations.Copy(ctx, f, object(f, b), b, wrapSource(ctx, t, second))
		require.NoError(t, err, "copy over existing")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{a: first, b: second})

		_, err = operations.Move(ctx, f, nil, c, object(f, a))
		require.NoError(t, err, "move to a new name")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{c: first, b: second})

		_, err = operations.Move(ctx, f, object(f, b), b, object(f, c))
		require.NoError(t, err, "move onto an existing file")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: first})

		_, err = operations.Copy(ctx, f, nil, d, object(f, b))
		require.NoError(t, err, "copy within the remote")
		_, err = operations.Copy(ctx, f, object(f, b), b, wrapSource(ctx, t, second))
		require.NoError(t, err)
		_, err = operations.Copy(ctx, f, object(f, d), d, object(f, b))
		require.NoError(t, err, "copy within the remote over existing")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: second, d: second})

		require.Zero(t, s.guarded, "guarded uploads")
		_, err = operations.Rcat(ctx, f, c, io.NopCloser(bytes.NewReader(first)), time.Unix(2000, 0), nil)
		require.NoError(t, err, "rcat")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: second, c: first, d: second})
		// Without an intent only the source info of crypt and chunker shows the
		// wrapper; the other streams are guarded like those of plain TelDrive.
		streamGuarded := guarded && tc.backend != "crypt" && tc.backend != "chunker"
		require.Equal(t, streamGuarded, s.guarded != 0)

		// As a program saves a file in a mount without a cache.
		_, err = operations.Rcat(ctx, f, b, io.NopCloser(bytes.NewReader(second)), time.Unix(2000, 0), nil)
		require.NoError(t, err)
		_, err = operations.Move(ctx, f, object(f, b), b, object(f, c))
		require.NoError(t, err, "move a stream onto a stream")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: first, d: second})
	})
}

// A stream that was sent and verified does not block its name for the rest of
// the command. Compress first sends a stream under a temporary name.
func TestStreamOntoStreamedName(t *testing.T) {
	first := bytes.Repeat([]byte("compressible first\n"), 20000)
	second := bytes.Repeat([]byte("compressible second\n"), 30000)
	small := []byte("small")
	eachCase(t, streamCases(), func(t *testing.T, tc wrapCase, guarded bool) {
		ctx := wrapContext(t)
		s := newWrapServer(t)
		f := s.wrap(ctx, tc, guarded)
		name := tc.dir + "file"
		for i, data := range [][]byte{first, second, small, small, first} {
			_, err := operations.RcatSize(ctx, f, name, io.NopCloser(bytes.NewReader(data)), -1, time.Unix(int64(2000+i), 0), nil)
			assert.NoError(t, err, "stream %d", i)
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{name: data})
		}
		_, err := operations.RcatSize(ctx, f, name, io.NopCloser(bytes.NewReader(second)), int64(len(second)), time.Unix(3000, 0), nil)
		require.NoError(t, err, "stream of known size")
		requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{name: second})
	})
}

// The entry of a stream whose completion answer was lost stays, so the next
// write to that name is refused.
func TestLostStreamKeepsEntry(t *testing.T) {
	data := func(text string) []byte { return bytes.Repeat([]byte(text+"\n"), 60000) }
	eachCase(t, streamCases()[2:], func(t *testing.T, tc wrapCase, guarded bool) {
		ctx := wrapContext(t)
		s := newWrapServer(t)
		s.loseDone = func(session int) bool { return session == 1 }
		f := s.wrap(ctx, tc, guarded)
		stream := func(text string, modTime int64) error {
			_, err := operations.Rcat(ctx, f, tc.dir+"b", io.NopCloser(bytes.NewReader(data(text))), time.Unix(modTime, 0), nil)
			return err
		}
		require.Error(t, stream("b", 2000))
		require.ErrorIs(t, stream("c", 2001), errAdmissionConflict)
		require.Len(t, s.order, 1)
		if tc.backend != "compress" { // it has not renamed the stream or written its metadata
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{tc.dir + "b": data("b")})
		}
	})
}

// Plain TelDrive refuses a move onto a name whose last upload has an unknown
// outcome, but not after it trashed the destination.
func TestRefusedMoveKeepsDestination(t *testing.T) {
	eachCase(t, []wrapCase{{name: "plain", backend: "teldrive"}}, func(t *testing.T, tc wrapCase, guarded bool) {
		ctx := wrapContext(t)
		s := newWrapServer(t)
		s.loseDone = func(session int) bool { return session == 2 }
		f := s.wrap(ctx, tc, guarded)
		for _, name := range []string{"a", "b"} {
			_, err := operations.Rcat(ctx, f, name, io.NopCloser(strings.NewReader(name)), time.Unix(2000, 0), nil)
			require.Equal(t, name == "b", err != nil, "%v", err)
		}
		src, err := f.NewObject(ctx, "a")
		require.NoError(t, err)
		dst, err := f.NewObject(ctx, "b")
		require.NoError(t, err)
		_, err = operations.Move(ctx, f, dst, "b", src)
		require.ErrorIs(t, err, errAdmissionUnresolved)
		requireWrapped(ctx, t, f, map[string][]byte{"a": []byte("a"), "b": []byte("b")})
	})
}

// eachMount runs a VFS test without a command ID, as in a real mount, and with one.
func eachMount(t *testing.T, run func(t *testing.T, mountContext func(*testing.T) context.Context)) {
	t.Run("mount", func(t *testing.T) {
		run(t, func(t *testing.T) context.Context {
			ctx := wrapContext(t)
			fs.GetConfig(ctx).CommandRunID = 0
			return ctx
		})
	})
	t.Run("command", func(t *testing.T) { run(t, wrapContext) })
}

// A mount without a cache sends streams.
func TestWrapperVFSWithoutCache(t *testing.T) {
	first, second := bytes.Repeat([]byte("first "), 200), bytes.Repeat([]byte("second"), 30000)
	eachMount(t, func(t *testing.T, mountContext func(*testing.T) context.Context) {
		eachCase(t, streamCases(), func(t *testing.T, tc wrapCase, guarded bool) {
			ctx := mountContext(t)
			s := newWrapServer(t)
			opt := vfscommon.Opt
			opt.PollInterval = 0
			v := vfs.New(ctx, s.wrap(ctx, tc, guarded), &opt)
			defer v.Shutdown()
			d, e := tc.dir+"d", tc.dir+"e"
			require.NoError(t, v.Mkdir(d, 0o700))
			require.NoError(t, v.WriteFile(d+"/a", first, 0o600))
			require.NoError(t, v.WriteFile(d+"/a", second, 0o600))
			require.NoError(t, v.WriteFile(d+"/b", first, 0o600))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{d + "/a": second, d + "/b": first})
			require.NoError(t, v.Rename(d+"/a", d+"/b"))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{d + "/b": second})
			require.NoError(t, v.Rename(d, e))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{e + "/b": second})
			require.NoError(t, v.WriteFile(e+"/b", first, 0o600))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{e + "/b": first})
			require.NoError(t, v.Remove(e+"/b"))
			require.NoError(t, v.Remove(e))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), nil)
		})
	})
}

func wrapVFS(ctx context.Context, f fs.Fs, writeBack time.Duration) *vfs.VFS {
	opt := vfscommon.Opt
	opt.PollInterval = 0
	opt.CacheMode = vfscommon.CacheModeWrites
	opt.WriteBack = fs.Duration(writeBack)
	return vfs.New(ctx, f, &opt)
}

func TestWrapperVFSWriteAndRename(t *testing.T) {
	eachMount(t, func(t *testing.T, mountContext func(*testing.T) context.Context) {
		eachCase(t, wrapCases(), func(t *testing.T, tc wrapCase, guarded bool) {
			oldCacheDir := config.GetCacheDir()
			require.NoError(t, config.SetCacheDir(t.TempDir()))
			t.Cleanup(func() { _ = config.SetCacheDir(oldCacheDir) })
			ctx := mountContext(t)
			s := newWrapServer(t)
			first, second := bytes.Repeat([]byte("first "), 200), bytes.Repeat([]byte("second"), 300)
			a, b, c := tc.dir+"a", tc.dir+"b", tc.dir+"c"

			v := wrapVFS(ctx, s.wrap(ctx, tc, guarded), 10*time.Millisecond)
			require.NoError(t, v.WriteFile(a, first, 0o600))
			require.NoError(t, v.WriteFile(b, second, 0o600))
			v.WaitForWriters(10 * time.Second)
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{a: first, b: second})
			require.NoError(t, v.Rename(a, c))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{c: first, b: second})
			require.NoError(t, v.Rename(c, b))
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: first})
			v.Shutdown()

			// A dirty file left by a stopped mount is sent by the next one.
			v = wrapVFS(ctx, s.wrap(ctx, tc, guarded), time.Hour)
			require.NoError(t, v.WriteFile(b, second, 0o600))
			v.Shutdown()
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: first})
			v = wrapVFS(ctx, s.wrap(ctx, tc, guarded), 10*time.Millisecond)
			defer v.Shutdown()
			require.Eventually(t, func() bool {
				o, err := s.wrap(ctx, tc, guarded).NewObject(ctx, b)
				if err != nil || o.Size() != int64(len(second)) {
					return false
				}
				in, err := o.Open(ctx) // chunker moves the new chunks into place before it writes their metadata
				return err == nil && assert.NoError(t, in.Close())
			}, 20*time.Second, 20*time.Millisecond)
			requireWrapped(ctx, t, s.wrap(ctx, tc, guarded), map[string][]byte{b: second})
		})
	})
}

// crypt sends other bytes on every attempt, so a new attempt must neither
// continue the partial upload of an earlier one nor fail because of it.
func TestWrapperRetryStartsNewUpload(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), tdhash.BlockSize/16+1000)
	for _, tc := range []struct {
		name string
		fail int // sessions whose second part fails
		runs int
		send func(ctx context.Context, f fs.Fs, src fs.Object) error
	}{
		{"low-level retry", 1, 1, nil},
		{"next run", 2, 2, nil},
		{"rcat", 1, 1, func(ctx context.Context, f fs.Fs, src fs.Object) error {
			fs.GetConfig(ctx).StreamingUploadCutoff = 64 << 20
			_, err := operations.Rcat(ctx, f, "file", io.NopCloser(bytes.NewReader(data)), time.Unix(1000, 0), nil)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newWrapServer(t)
			s.failPart = func(session, part int) bool { return session <= tc.fail && part == 2 }
			var f fs.Fs
			for run := 1; run <= tc.runs; run++ {
				ctx := wrapContext(t)
				f = s.wrap(ctx, wrapCases()[0], false)
				src := wrapSource(ctx, t, data)
				var err error
				if tc.send != nil {
					err = tc.send(ctx, f, src)
				} else {
					_, err = operations.Copy(ctx, f, nil, "file", src)
				}
				require.Equal(t, run == tc.runs, err == nil, "run %d: %v", run, err)
			}
			require.Len(t, s.order, tc.fail+1)
			require.Zero(t, s.resumed)
			last := s.sessions[s.order[tc.fail]]
			require.Equal(t, "completed", last.State)
			for _, id := range s.order[:tc.fail] {
				require.Equal(t, "open", s.sessions[id].State)
				require.Len(t, s.sessions[id].parts, 1)
				require.False(t, bytes.Equal(s.sessions[id].parts[1], last.parts[1]), "both attempts sent the same bytes")
			}
			requireWrapped(wrapContext(t), t, f, map[string][]byte{"file": data})
		})
	}
}

// The result of an upload whose completion answer was lost is replaced by the
// next attempt, not taken for it.
func TestWrapperRetryAfterLostCompletion(t *testing.T) {
	s := newWrapServer(t)
	s.loseDone = func(session int) bool { return session == 1 }
	data := []byte("contents")
	ctx := wrapContext(t)
	f := s.wrap(ctx, wrapCases()[0], false)
	_, err := operations.Copy(ctx, f, nil, "file", wrapSource(ctx, t, data))
	if len(s.order) == 1 {
		require.Error(t, err)
		_, err = operations.Copy(ctx, f, nil, "file", wrapSource(ctx, t, data))
	}
	require.NoError(t, err)
	require.Len(t, s.order, 2)
	require.Equal(t, "trashed", s.files[s.sessions[s.order[0]].FileId].Status)
	require.Equal(t, "active", s.files[s.sessions[s.order[1]].FileId].Status)
	requireWrapped(ctx, t, f, map[string][]byte{"file": data})
}

func TestWrapperGuardNotice(t *testing.T) {
	const notice = "guarded upload does not apply"
	for _, tc := range []struct {
		name    string
		guarded bool
		want    int
	}{{"off", false, 0}, {"on", true, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			logs := b3CaptureLogs(t)
			ctx := wrapContext(t)
			s := newWrapServer(t)
			for _, name := range []string{"a", "b"} {
				_, err := operations.Copy(ctx, s.wrap(ctx, wrapCases()[0], tc.guarded), nil, name, wrapSource(ctx, t, []byte(name)))
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, strings.Count(logs.String(), notice))
		})
	}
}
