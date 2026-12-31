package teldrive

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/rc"
	fssync "github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/rest"
	"github.com/rclone/rclone/lib/transform"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const guardedIncarnationFixture = "11111111-1111-4111-8111-111111111111"

var guardedModTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newGuardedTestObject(t *testing.T, handler http.HandlerFunc) *Object {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	ctx := context.Background()
	f := &Fs{
		partSlots: new(partSlots),
		partSums:  new(atomic.Int32),
		outage:    new(outage),
		opt:       Options{HashEnabled: true, ChunkSize: defaultChunkSize, GuardedUpload: true},
		pacer:     fs.NewPacer(ctx, pacer.NewDefault(pacer.MinSleep(time.Millisecond), pacer.MaxSleep(time.Millisecond))),
		openPacer: fs.NewPacer(ctx, pacer.NewDefault(pacer.MinSleep(time.Millisecond), pacer.MaxSleep(time.Millisecond))),
		partPacer: fs.NewPacer(ctx, pacer.NewDefault(pacer.MinSleep(time.Millisecond), pacer.MaxSleep(time.Millisecond))),
	}
	f.srv = rest.NewClient(server.Client()).SetRoot(server.URL).SetErrorHandler(errorHandler)
	f.dirCache = dircache.New("", rootID, f)
	return &Object{fs: f, remote: "file.txt"}
}

func guardedStaticSource(size int64) fs.ObjectInfo {
	return object.NewStaticObjectInfo("file.txt", guardedModTime, size, true, nil, nil)
}

func writeGuardedJSON(t *testing.T, w http.ResponseWriter, status int, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	require.NoError(t, json.NewEncoder(w).Encode(value))
}

func guardedSessionBody(id, name, parentID string, size int64, mimeType, state string) map[string]any {
	return map[string]any{
		"id": id, "name": name, "parentId": parentID, "expectedSize": size, "mimeType": mimeType,
		"modTime": guardedModTime.Format(time.RFC3339Nano), "encryption": false,
		"conflictPolicy": "fail", "partSize": tdhash.BlockSize,
		"requiresCompletionManifest": true, "state": state,
		"expiresAt": "2036-01-01T00:00:00Z", "createdAt": "2026-01-01T00:00:00Z",
	}
}

func guardedEntryBody(id, name string, size int64, hash string) map[string]any {
	return map[string]any{
		"id": id, "name": name, "kind": "file", "mimeType": "", "size": size,
		"hash":       map[string]any{"algorithm": "blake3", "value": hash},
		"encryption": false, "status": "active", "modTime": guardedModTime.Format(time.RFC3339Nano),
		"generation": 1, "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
		"parentSegments": []string{},
	}
}

func guardedErrorBody(code string) map[string]any {
	return map[string]any{"error": map[string]any{"code": code, "message": code}}
}

func TestB3GuardedClientTracer(t *testing.T) {
	const data = "guarded payload"
	var mu sync.Mutex
	var discoveryCalls, createCalls, statusCalls, partCalls, completeCalls int
	var createKey, completeKey, createIncarnation, partIncarnation, completeIncarnation string
	var createBody api.GuardedUploadCreateRequest
	var completeBody api.UploadCompleteRequest

	o := newGuardedTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
			discoveryCalls++
			w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
			createCalls++
			createKey = r.Header.Get("Idempotency-Key")
			createIncarnation = r.Header.Get(recoveryIncarnationHeader)
			require.NoError(t, json.NewDecoder(r.Body).Decode(&createBody))
			writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", createBody.Name, "", createBody.Size, createBody.MimeType, "open"))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
			statusCalls++
			w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
			w.Header().Set(uploadGuardHeader, "1")
			writeGuardedJSON(t, w, http.StatusOK, guardedSessionBody("upload", "file.txt", "", int64(len(data)), "text/plain; charset=utf-8", "open"))
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/uploads/guarded/upload/parts/1":
			partCalls++
			partIncarnation = r.Header.Get(recoveryIncarnationHeader)
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			assert.Equal(t, data, string(body))
			assert.Equal(t, int64(len(data)), r.ContentLength)
			writeGuardedJSON(t, w, http.StatusCreated, map[string]any{
				"uploadId": "upload", "partNo": 1, "state": "stored",
				"plainSize": len(data), "checksum": tdhash.SumString([]byte(data)),
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded/upload/complete":
			completeCalls++
			completeKey = r.Header.Get("Idempotency-Key")
			completeIncarnation = r.Header.Get(recoveryIncarnationHeader)
			require.NoError(t, json.NewDecoder(r.Body).Decode(&completeBody))
			w.Header().Set("Etag", `"1"`)
			w.Header().Set("Location", "/files/file-1")
			writeGuardedJSON(t, w, http.StatusOK, guardedEntryBody("file-1", "file.txt", int64(len(data)), tdhash.SumString([]byte(data))))
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})

	src := guardedStaticSource(int64(len(data)))
	info, err := o.uploadMultipart(context.Background(), o.remote, strings.NewReader(data), src)
	require.NoError(t, err)
	file, err := o.completeUpload(context.Background(), info)
	require.NoError(t, err)
	assert.Equal(t, "file-1", file.Id)
	assert.Equal(t, "file-1", o.id)

	assert.Equal(t, 1, discoveryCalls)
	assert.Equal(t, 1, createCalls)
	assert.Equal(t, 1, statusCalls)
	assert.Equal(t, 1, partCalls)
	assert.Equal(t, 1, completeCalls)
	assert.Equal(t, guardedIncarnationFixture, createIncarnation)
	assert.Equal(t, guardedIncarnationFixture, partIncarnation)
	assert.Equal(t, guardedIncarnationFixture, completeIncarnation)
	assert.NotEmpty(t, createKey)
	assert.NotEmpty(t, completeKey)
	assert.NotEqual(t, createKey, completeKey)
	_, err = uuid.Parse(createKey)
	require.NoError(t, err)
	assert.Nil(t, createBody.Destination.MountRoot)
	assert.Nil(t, createBody.Destination.ParentID)
	assert.Equal(t, api.GuardedSlotExpectation{Kind: "absent"}, createBody.Destination.Expected)
	assert.Equal(t, "file.txt", createBody.Name)
	assert.Equal(t, int64(len(data)), createBody.Size)
	require.NotNil(t, completeBody.Hash)
	assert.Equal(t, int64(len(data)), completeBody.Size)
	assert.Equal(t, tdhash.SumString([]byte(data)), completeBody.Hash.Value)
}

func TestB3GuardedClientSkew(t *testing.T) {
	t.Run("retry reuses frozen create", func(t *testing.T) {
		const data = "retry payload"
		var mu sync.Mutex
		var keys []string
		var bodies []string
		o := newGuardedTestObject(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
				w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				keys = append(keys, r.Header.Get("Idempotency-Key"))
				bodies = append(bodies, string(body))
				if len(keys) == 1 {
					writeGuardedJSON(t, w, http.StatusInternalServerError, guardedErrorBody("internal"))
					return
				}
				writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", "file.txt", "", int64(len(data)), "text/plain; charset=utf-8", "open"))
			default:
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
			}
		})
		admission := &uploadAdmission{kind: "upload", key: uuid.NewString()}
		src := guardedStaticSource(int64(len(data)))
		info, err := o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
		require.NoError(t, err)
		assert.Equal(t, "upload", info.uploadID)
		require.Len(t, keys, 2)
		assert.Equal(t, keys[0], keys[1])
		assert.Equal(t, bodies[0], bodies[1])
	})

	t.Run("recovery mismatch stops the attempt", func(t *testing.T) {
		const data = "stale payload"
		var mu sync.Mutex
		var creates, parts, completes, mkdirs int
		o := newGuardedTestObject(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
				w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
				creates++
				writeGuardedJSON(t, w, http.StatusPreconditionFailed, guardedErrorBody("upload_recovery_changed"))
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/folders":
				mkdirs++
				w.WriteHeader(http.StatusBadRequest)
			case strings.HasPrefix(r.URL.Path, "/api/v1/uploads/"):
				if r.Method == http.MethodPut {
					parts++
				} else {
					completes++
				}
				w.WriteHeader(http.StatusBadRequest)
			default:
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
			}
		})
		src := guardedStaticSource(int64(len(data)))
		_, err := o.uploadMultipart(context.Background(), o.remote, strings.NewReader(data), src)
		require.Error(t, err)
		assert.ErrorIs(t, err, errUploadRecoveryChanged)
		assert.Equal(t, 1, creates)
		assert.Zero(t, parts)
		assert.Zero(t, completes)
		assert.Zero(t, mkdirs)
		state := o.fs.guardedState()
		state.mu.Lock()
		cached := state.value
		state.mu.Unlock()
		assert.Empty(t, cached)
	})

	t.Run("part guard mismatch consumes no body", func(t *testing.T) {
		const data = "part payload"
		var mu sync.Mutex
		var creates, parts int
		o := newGuardedTestObject(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
				w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
				creates++
				var body api.GuardedUploadCreateRequest
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", body.Name, "", body.Size, body.MimeType, "open"))
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
				writeGuardedJSON(t, w, http.StatusPreconditionFailed, guardedErrorBody("upload_recovery_changed"))
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/uploads/guarded/upload/parts/1":
				parts++
				w.WriteHeader(http.StatusCreated)
			default:
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
			}
		})
		reader := &countingReader{Reader: strings.NewReader(data)}
		src := guardedStaticSource(int64(len(data)))
		_, err := o.uploadMultipart(context.Background(), o.remote, reader, src)
		require.ErrorIs(t, err, errUploadRecoveryChanged)
		assert.Equal(t, 1, creates)
		assert.Zero(t, parts)
		assert.Zero(t, reader.n)
	})
}

type countingReader struct {
	io.Reader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.n += int64(n)
	return n, err
}

func TestB3GuardedClientReplay(t *testing.T) {
	const data = "replayed payload"
	var mu sync.Mutex
	var createKey string
	var creates, statusCalls, completes int
	var completed bool

	o := newGuardedTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
			w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
			creates++
			createKey = r.Header.Get("Idempotency-Key")
			writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", "file.txt", "", int64(len(data)), "text/plain; charset=utf-8", "open"))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
			statusCalls++
			w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
			w.Header().Set(uploadGuardHeader, "1")
			session := guardedSessionBody("upload", "file.txt", "", int64(len(data)), "text/plain; charset=utf-8", "open")
			if completed {
				session["state"] = "completed"
				session["fileId"] = "file-1"
				session["completedReceipt"] = map[string]any{
					"admissionKey": createKey, "uploadId": "upload", "size": len(data),
					"hash":   map[string]any{"algorithm": "blake3", "value": tdhash.SumString([]byte(data))},
					"result": guardedEntryBody("file-1", "file.txt", int64(len(data)), tdhash.SumString([]byte(data))),
				}
			}
			writeGuardedJSON(t, w, http.StatusOK, session)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded/upload/complete":
			completes++
			w.Header().Set("Etag", `"1"`)
			w.Header().Set("Location", "/files/file-1")
			writeGuardedJSON(t, w, http.StatusOK, guardedEntryBody("file-1", "file.txt", int64(len(data)), tdhash.SumString([]byte(data))))
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})

	admission := &uploadAdmission{kind: "upload", key: uuid.NewString()}
	src := guardedStaticSource(int64(len(data)))
	first, err := o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
	require.NoError(t, err)
	require.Empty(t, first.guardedReceipt)

	mu.Lock()
	completed = true
	mu.Unlock()

	second, err := o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
	require.NoError(t, err)
	require.NotNil(t, second.guardedReceipt)
	require.NoError(t, verifyGuardedReceiptSource(context.Background(), strings.NewReader(data), second))
	second.receiptVerified = true
	file, err := o.completeUpload(context.Background(), second)
	require.NoError(t, err)
	assert.Equal(t, "file-1", file.Id)

	assert.Equal(t, 1, creates)
	assert.Equal(t, 1, statusCalls)
	assert.Zero(t, completes)

	wrong, err := o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
	require.NoError(t, err)
	assert.ErrorIs(t, verifyGuardedReceiptSource(context.Background(), strings.NewReader("wrong payload"), wrong), errAdmissionConflict)
}

func newGuardedFolderObject(t *testing.T, handler http.HandlerFunc) *Object {
	t.Helper()
	o := newGuardedTestObject(t, handler)
	o.remote = "dir/file.txt"
	require.NoError(t, o.fs.dirCache.FindRoot(context.Background(), false))
	o.fs.dirCache.Put("dir", "parent-1")
	return o
}

func TestB3GuardedDestinationIdentity(t *testing.T) {
	t.Run("same UUID moved inside mount is followed by UUID", func(t *testing.T) {
		var mu sync.Mutex
		var nameListings, parentFetches, creates, statusCalls int
		var createBody api.GuardedUploadCreateRequest
		o := newGuardedFolderObject(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
				w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files/parent-1":
				parentFetches++
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{
					"id": "parent-1", "parentId": "moved-1", "name": "renamed-dir", "kind": "folder",
					"encryption": false, "status": "active", "modTime": guardedModTime.Format(time.RFC3339Nano),
					"generation": 1, "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
				})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files/moved-1":
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{
					"id": "moved-1", "name": "moved", "kind": "folder",
					"encryption": false, "status": "active", "modTime": guardedModTime.Format(time.RFC3339Nano),
					"generation": 1, "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
				})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
				if r.URL.Query().Get("parentId") == "" {
					nameListings++
				}
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
				creates++
				require.NoError(t, json.NewDecoder(r.Body).Decode(&createBody))
				writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", createBody.Name, "parent-1", createBody.Size, createBody.MimeType, "open"))
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
				statusCalls++
				w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
				w.Header().Set(uploadGuardHeader, "1")
				writeGuardedJSON(t, w, http.StatusOK, guardedSessionBody("upload", createBody.Name, "parent-1", createBody.Size, createBody.MimeType, "open"))
			default:
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
			}
		})
		admission := &uploadAdmission{kind: "upload", key: uuid.NewString()}
		src := object.NewStaticObjectInfo("file.txt", guardedModTime, 4, true, nil, nil)
		_, err := o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
		require.NoError(t, err)
		require.NotNil(t, createBody.Destination.ParentID)
		assert.Equal(t, "parent-1", *createBody.Destination.ParentID)
		assert.Zero(t, nameListings)
		assert.Equal(t, 1, parentFetches)
		assert.Equal(t, 1, creates)

		// A retained attempt probes the selected session; it must never
		// re-resolve or re-create the captured destination.
		_, err = o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
		require.NoError(t, err)
		assert.Equal(t, 1, statusCalls)
		assert.Equal(t, 1, parentFetches)
		assert.Equal(t, 1, creates)
	})

	t.Run("bare path match is refused", func(t *testing.T) {
		var mu sync.Mutex
		var creates, nameListings int
		o := newGuardedFolderObject(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
				w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files/parent-1":
				writeGuardedJSON(t, w, http.StatusNotFound, guardedErrorBody("not_found"))
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
				nameListings++
				writeGuardedJSON(t, w, http.StatusOK, map[string]any{
					"items": []any{map[string]any{
						"id": "other-folder", "name": "dir", "kind": "folder", "encryption": false,
						"status": "active", "modTime": guardedModTime.Format(time.RFC3339Nano), "generation": 1,
						"createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
					}},
					"nextCursor": "",
				})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
				creates++
				w.WriteHeader(http.StatusCreated)
			default:
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
			}
		})
		admission := &uploadAdmission{kind: "upload", key: uuid.NewString()}
		src := object.NewStaticObjectInfo("file.txt", guardedModTime, 4, true, nil, nil)
		_, err := o.prepareGuardedUpload(context.Background(), admission, admission.snapshot(), o.remote, src)
		require.Error(t, err)
		assert.ErrorIs(t, err, errUploadDestinationChanged)
		assert.Zero(t, creates)
		assert.Zero(t, nameListings)
	})
}

func TestB3GuardedClientOrdinaryUploadUnchanged(t *testing.T) {
	var guardedCalls int
	o := newUploadTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v1/uploads/guarded"):
			guardedCalls++
			w.WriteHeader(http.StatusBadRequest)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads":
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads":
			var request api.UploadCreateRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", request.Name, "", request.Size, request.MimeType, "open"))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	src := noHashSource{object.NewStaticObjectInfo("file.txt", guardedModTime, 4, true, nil, nil)}
	info, err := o.prepareUpload(context.Background(), o.remote, src)
	require.NoError(t, err)
	assert.Equal(t, "upload", info.uploadID)
	assert.Nil(t, info.guarded)
	assert.Zero(t, guardedCalls)
}

func TestB3GuardedClientUploadHost(t *testing.T) {
	const data = "host payload"
	var mu sync.Mutex
	var uploadStatus, uploadPart int
	var partIncarnation string
	uploadServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded/upload":
			uploadStatus++
			assert.Equal(t, guardedIncarnationFixture, r.Header.Get(recoveryIncarnationHeader))
			w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
			w.Header().Set(uploadGuardHeader, "1")
			writeGuardedJSON(t, w, http.StatusOK, guardedSessionBody("upload", "file.txt", "", int64(len(data)), "text/plain; charset=utf-8", "open"))
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/uploads/guarded/upload/parts/1":
			uploadPart++
			partIncarnation = r.Header.Get(recoveryIncarnationHeader)
			_, err := io.Copy(io.Discard, r.Body)
			require.NoError(t, err)
			writeGuardedJSON(t, w, http.StatusCreated, map[string]any{
				"uploadId": "upload", "partNo": 1, "state": "stored",
				"plainSize": len(data), "checksum": tdhash.SumString([]byte(data)),
			})
		default:
			t.Errorf("unexpected upload-host request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(uploadServer.Close)

	o := newGuardedTestObject(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/uploads/guarded":
			w.Header().Set(recoveryIncarnationHeader, guardedIncarnationFixture)
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/files":
			writeGuardedJSON(t, w, http.StatusOK, map[string]any{"items": []any{}, "nextCursor": ""})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded":
			var body api.GuardedUploadCreateRequest
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			writeGuardedJSON(t, w, http.StatusCreated, guardedSessionBody("upload", body.Name, "", body.Size, body.MimeType, "open"))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/uploads/guarded/upload/complete":
			w.Header().Set("Etag", `"1"`)
			w.Header().Set("Location", "/files/file-1")
			writeGuardedJSON(t, w, http.StatusOK, guardedEntryBody("file-1", "file.txt", int64(len(data)), tdhash.SumString([]byte(data))))
		default:
			t.Errorf("unexpected api-host request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	o.fs.opt.UploadHost = uploadServer.URL

	src := guardedStaticSource(int64(len(data)))
	info, err := o.uploadMultipart(context.Background(), o.remote, strings.NewReader(data), src)
	require.NoError(t, err)
	_, err = o.completeUpload(context.Background(), info)
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, uploadStatus)
	assert.Equal(t, 1, uploadPart)
	assert.Equal(t, guardedIncarnationFixture, partIncarnation)
}

// A fence moved by an event, whose identity lookup never settles, is retried
// rather than treated as a conflict, so the cache does not hold it.
func TestReconcileGuardedReceiptRetriesOnEpochMove(t *testing.T) {
	f, proof, stream, applied := b3ReceiptFixture(t, b3Resource, func(f *Fs) { f.dirCache.FlushDir("left") })
	stream.send(t, b3Data(11, "file.created", b3Resource, `"kind":"file","after":`+b3Location(b3Left, "file.txt")))
	b3Receive(t, applied)
	_, err := f.ReconcileGuardedReceipt(t.Context(), proof)
	require.ErrorIs(t, err, dircache.ErrNamespaceChanged)
	assert.NotErrorIs(t, err, fs.ErrGuardedConflict)
}

// A status answered for another session is definitive: it conflicts and names
// the mismatch for the cache hold.
func TestReconcileGuardedReceiptHoldsForeignSession(t *testing.T) {
	f, proof, _, _ := b3ReceiptFixture(t, b3Resource, nil)
	proof.SessionID = "other"
	_, err := f.ReconcileGuardedReceipt(t.Context(), proof)
	require.ErrorIs(t, err, fs.ErrGuardedConflict)
	var named interface{ GuardedHoldReason() string }
	require.ErrorAs(t, err, &named)
	assert.Equal(t, "upload session does not match the receipt", named.GuardedHoldReason())
}

// folders returns the active folders, by path.
func (s *wrapServer) folders() (folders []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, file := range s.files {
		if file.Kind != "folder" || file.Status != "active" {
			continue
		}
		p := file.Name
		for parent := file.ParentId; parent != ""; parent = s.files[parent].ParentId {
			p = path.Join(s.files[parent].Name, p)
		}
		folders = append(folders, p)
	}
	slices.Sort(folders)
	return folders
}

// A missing destination folder is created, with the guard as without it.
func TestUploadIntoMissingFolder(t *testing.T) {
	files := map[string]string{"a": "first", "d/e/b": "second", "d/e/c": "third", "d/f/g": "fourth"}
	for _, tc := range []struct {
		name    string
		exists  string            // folder at the destination
		files   map[string]string // source
		empty   bool              // --create-empty-src-dirs
		folders []string          // afterwards
	}{
		{"missing root", "", files, false, []string{"up", "up/dst", "up/dst/d", "up/dst/d/e", "up/dst/d/f"}},
		{"missing nested folder", "up/dst/d", files, false, []string{"up", "up/dst", "up/dst/d", "up/dst/d/e", "up/dst/d/f"}},
		{"empty source folder", "", files, true, []string{"up", "up/dst", "up/dst/d", "up/dst/d/e", "up/dst/d/f", "up/dst/empty", "up/dst/empty/nested"}},
		{"only empty source folders", "", nil, true, []string{"up", "up/dst", "up/dst/empty", "up/dst/empty/nested"}},
		{"name-transform", "", files, false, []string{"up", "up/dst", "up/dst/D", "up/dst/D/E", "up/dst/D/F"}},
	} {
		for _, op := range []string{"sync", "copy", "move", "copy one file"} {
			if op == "copy one file" && (tc.empty || tc.files == nil || tc.name == "name-transform") {
				continue
			}
			t.Run(tc.name+" "+op, func(t *testing.T) {
				eachGuard(t, func(t *testing.T, guarded bool) {
					ctx, s := wrapContext(t), newWrapServer(t)
					dir, _, src := retrySource(ctx, t)
					require.NoError(t, os.MkdirAll(filepath.Join(dir, "empty", "nested"), 0o700))
					for name, data := range tc.files {
						require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700))
						heldWrite(t, dir, name, 2000, data)
					}
					if tc.exists != "" {
						s.put(tc.exists, 0, nil)
					}
					dst := s.plain(ctx, "up/dst", guarded)
					want, folders := tc.files, tc.folders
					if tc.name == "name-transform" {
						require.NoError(t, transform.SetOptions(ctx, "all,uppercase"))
						want = map[string]string{}
						for name, data := range tc.files {
							want[strings.ToUpper(name)] = data
						}
					}
					switch op {
					case "sync":
						require.NoError(t, fssync.Sync(ctx, dst, src, tc.empty))
					case "copy":
						require.NoError(t, fssync.CopyDir(ctx, dst, src, tc.empty))
					case "move":
						require.NoError(t, fssync.MoveDir(ctx, dst, src, false, tc.empty))
					case "copy one file":
						require.NoError(t, operations.CopyFile(ctx, dst, src, "d/e/b", "d/e/b"))
						want, folders = map[string]string{"d/e/b": "second"}, []string{"up", "up/dst", "up/dst/d", "up/dst/d/e"}
					}
					require.Equal(t, folders, s.folders())
					requireWrapped(ctx, t, s.plain(ctx, "up/dst", guarded), text(want))
					require.Equal(t, guarded && len(want) != 0, s.guarded != 0)
				})
			})
		}
	}
}

// The folders above a missing root were seen when the remote was opened. They
// can change before the first file creates the root, so the path is resolved
// again: the file must be under the requested path, not in the moved folder.
func TestMissingRootIsResolvedAgain(t *testing.T) {
	for _, root := range []string{"top/up/dst", "top/up/new/dst"} {
		for _, change := range []string{"unchanged", "moved", "deleted", "replaced"} {
			for _, op := range []string{"copy", "move", "copy one file", "move one file", "mkdir", "move folder"} {
				if (change == "deleted" || change == "replaced") && op != "mkdir" && op != "move folder" {
					continue // refused before this: the lookup of the destination fails
				}
				t.Run(root+" "+change+" "+op, func(t *testing.T) {
					eachGuard(t, func(t *testing.T, guarded bool) {
						ctx, s := wrapContext(t), newWrapServer(t)
						dir, _, src := retrySource(ctx, t)
						heldWrite(t, dir, "a", 2000, "own")
						s.put("top/up", 0, nil)
						if op == "move folder" {
							s.put("from/a", 2000, []byte("own"))
						}
						dst := s.plain(ctx, root, guarded)
						s.mu.Lock()
						up := s.at("top/up")
						switch change {
						case "moved":
							up.ParentId = ""
						case "deleted", "replaced":
							s.trash(up.Id)
						}
						if change == "replaced" {
							s.add("top/up/")
						}
						s.mu.Unlock()
						want := map[string]string{root + "/a": "own"}
						switch op {
						case "copy":
							require.NoError(t, fssync.CopyDir(ctx, dst, src, false))
						case "move":
							require.NoError(t, fssync.MoveDir(ctx, dst, src, false, false))
						case "copy one file":
							require.NoError(t, operations.CopyFile(ctx, dst, src, "a", "a"))
						case "move one file":
							require.NoError(t, operations.MoveFile(ctx, dst, src, "a", "a"))
						case "mkdir":
							require.NoError(t, dst.Mkdir(ctx, ""))
							want = nil
						case "move folder":
							require.NoError(t, fssync.MoveDir(ctx, dst, s.plain(ctx, "from", guarded), false, false))
						}
						folders := []string{"top", "top/up", root}
						if root == "top/up/new/dst" {
							folders = append(folders, "top/up/new")
						}
						if change == "moved" {
							folders = append(folders, "up")
						}
						require.ElementsMatch(t, folders, s.folders())
						requireWrapped(ctx, t, s.plain(ctx, "", guarded), text(want))
						_, err := os.Stat(filepath.Join(dir, "a"))
						require.Equal(t, op == "move" || op == "move one file", os.IsNotExist(err))
					})
				})
			}
		}
	}
}

func TestParallelUploadsCreateRootOnce(t *testing.T) {
	eachGuard(t, func(t *testing.T, guarded bool) {
		ctx, s := wrapContext(t), newWrapServer(t)
		dir, _, src := retrySource(ctx, t)
		heldWrite(t, dir, "a", 2000, "first")
		heldWrite(t, dir, "b", 2000, "second")
		s.put("top/up", 0, nil)
		dst := s.plain(ctx, "top/up/new/dst", guarded)
		s.mu.Lock()
		s.at("top/up").ParentId = ""
		s.mu.Unlock()
		errs := make(chan error)
		for _, name := range []string{"a", "b"} {
			go func() { errs <- operations.CopyFile(ctx, dst, src, name, name) }()
		}
		require.NoError(t, <-errs)
		require.NoError(t, <-errs)
		created := 0
		for _, request := range s.requests {
			if request == "POST /api/v1/folders" {
				created++
			}
		}
		require.Equal(t, 3, created, "top/up, new and dst")
		require.ElementsMatch(t, []string{"top", "top/up", "top/up/new", "top/up/new/dst", "up"}, s.folders())
		requireWrapped(ctx, t, s.plain(ctx, "", guarded), text(map[string]string{"top/up/new/dst/a": "first", "top/up/new/dst/b": "second"}))
	})
}

// A mount writes again to a name whose earlier upload has an unknown outcome.
func TestMountConflictHasNoName(t *testing.T) {
	eachGuard(t, func(t *testing.T, guarded bool) {
		ctx, s := wrapContext(t), newWrapServer(t)
		s.put("dst/d", 0, nil)
		s.failPart = func(int, int) bool { return true }
		f := s.plain(ctx, "dst", guarded)
		mount := fs.CopyConfig(context.Background(), fs.WithMountStream(ctx))
		write := func(data string) error {
			_, err := f.Put(mount, strings.NewReader(data), object.NewMemoryObject("d/b", time.Unix(2000, 0), []byte(data)))
			return err
		}
		require.Error(t, write("first"))
		s.acceptParts()
		for _, err := range []error{write("second one"), f.Mkdir(ctx, "d/b")} {
			require.ErrorContains(t, err, "the outcome of an earlier transfer is unknown")
			require.NotContains(t, err.Error(), "d/b")
			require.NotContains(t, err.Error(), "command")
		}
		requireWrapped(ctx, t, s.plain(ctx, "", guarded), nil)
	})
}

// The guard never follows a name: a folder that was seen and then moved away,
// deleted or replaced is not created again, and nothing is written to the new one.
func TestGuardedFolderChangesDuringRun(t *testing.T) {
	run := func(change, name string) {
		t.Run(change+" "+name, func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			dir, _, src := retrySource(ctx, t)
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "d", "new", "deep"), 0o700))
			heldWrite(t, dir, "d/a", 2000, "first")
			s.put("dst/d", 0, nil)
			dst := s.plain(ctx, "dst", true)
			require.NoError(t, retryPass(ctx, dst, src))
			heldWrite(t, dir, name, 2000, "second")
			s.mu.Lock()
			d := s.at("dst/d")
			if change == "moved out of the root" {
				d.ParentId = ""
			} else {
				s.trash(d.Id)
			}
			if change == "replaced" {
				s.add("dst/d/")
			}
			s.mu.Unlock()
			before, sessions := s.folders(), len(s.order)
			o, err := src.NewObject(ctx, name)
			require.NoError(t, err)
			_, err = operations.Copy(ctx, dst, nil, name, o)
			require.Error(t, err)
			if change == "moved out of the root" {
				require.ErrorIs(t, err, errUploadDestinationChanged)
				require.ErrorContains(t, err, "dst/"+name+": the upload was refused because the destination changed: check the file or its folder at the destination, then run the command again")
				requireAdvice(t, err.Error(), false)
				if name == "d/b" { // the request exists, so its name is still taken
					require.ErrorContains(t, dst.Mkdir(ctx, name), "refused because the destination changed")
				}
			}
			require.Equal(t, before, s.folders())
			require.Len(t, s.order, sessions)
			want := map[string]string{}
			if change == "moved out of the root" {
				want["d/a"] = "first"
			}
			requireWrapped(ctx, t, s.plain(ctx, "", true), text(want))
		})
	}
	for _, change := range []string{"deleted", "replaced", "moved out of the root"} {
		for _, name := range []string{"d/b", "d/new/b", "d/new/deep/b"} {
			run(change, name)
		}
	}
}

// A mounted file belongs to the folder that its writer saw, whether it comes
// from the cache or is a stream.
func TestGuardedMountCreatesNoFolder(t *testing.T) {
	src := object.NewMemoryObject("d/b", time.Unix(2000, 0), []byte("second"))
	for _, cached := range []bool{false, true} {
		t.Run("cached="+strconv.FormatBool(cached), func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			s.put("dst/d", 0, nil)
			f := s.plain(ctx, "dst", true)
			opt := vfscommon.Opt
			opt.PollInterval = 0
			v := vfs.New(ctx, f, &opt)
			defer v.Shutdown()
			_, err := v.Stat("d")
			require.NoError(t, err)
			s.mu.Lock()
			s.trash(s.at("dst/d").Id)
			s.mu.Unlock()
			f.dirCache.InvalidateNamespace(nil)
			if cached {
				ctx = fs.WithUploadAdmissionStore(ctx, &b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}})
				ctx = fs.WithUploadAdmissionIntent(ctx, fs.UploadAdmissionIntent{Source: src, Destination: f, DestinationRemote: "d/b"})
				_, err = f.Put(ctx, bytes.NewReader([]byte("second")), src)
			} else {
				err = v.WriteFile("d/b", []byte("second"), 0o600)
			}
			require.ErrorIs(t, err, fs.ErrorDirNotFound)
			require.Equal(t, []string{"dst"}, s.folders())
			require.Empty(t, s.order)
			requireWrapped(ctx, t, f, map[string][]byte{})
		})
	}
}

// A stream that does not come from a mount is a transfer, so it creates the
// folder, unless a folder that was seen above it changed.
func TestStreamIntoMissingFolder(t *testing.T) {
	small, large := []byte("second"), bytes.Repeat([]byte("second"), 30000)
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(small)
	}))
	defer web.Close()
	streams := map[string]func(ctx context.Context, f fs.Fs) ([]byte, error){
		"rcat small": func(ctx context.Context, f fs.Fs) ([]byte, error) {
			_, err := operations.Rcat(ctx, f, "d/new/b", io.NopCloser(bytes.NewReader(small)), time.Unix(2000, 0), nil)
			return small, err
		},
		"rcat large": func(ctx context.Context, f fs.Fs) ([]byte, error) {
			_, err := operations.Rcat(ctx, f, "d/new/b", io.NopCloser(bytes.NewReader(large)), time.Unix(2000, 0), nil)
			return large, err
		},
		"copyurl": func(ctx context.Context, f fs.Fs) ([]byte, error) {
			_, err := operations.CopyURL(ctx, f, "d/new/b", web.URL, false, false, false)
			return small, err
		},
	}
	for name, stream := range streams {
		t.Run(name, func(t *testing.T) {
			eachGuard(t, func(t *testing.T, guarded bool) {
				ctx, s := wrapContext(t), newWrapServer(t)
				want, err := stream(ctx, s.plain(ctx, "up/dst", guarded))
				require.NoError(t, err)
				require.Equal(t, []string{"up", "up/dst", "up/dst/d", "up/dst/d/new"}, s.folders())
				require.Equal(t, guarded, s.guarded != 0)
				requireWrapped(ctx, t, s.plain(ctx, "up/dst", guarded), map[string][]byte{"d/new/b": want})
			})
			t.Run("moved out of the root", func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				s.put("dst/d", 0, nil)
				f := s.plain(ctx, "dst", true)
				_, err := f.dirCache.FindDir(ctx, "d", false)
				require.NoError(t, err)
				s.mu.Lock()
				s.at("dst/d").ParentId = ""
				s.mu.Unlock()
				_, err = stream(ctx, f)
				require.ErrorIs(t, err, errUploadDestinationChanged)
				require.Equal(t, []string{"d", "dst"}, s.folders())
				requireWrapped(ctx, t, s.plain(ctx, "", true), map[string][]byte{})
			})
		})
	}
}

// The log of a mount names no files, and its user runs no command again.
func TestGuardedMountRefusalHasNoName(t *testing.T) {
	src := object.NewMemoryObject("d/b", time.Unix(2000, 0), []byte("second"))
	for _, cached := range []bool{false, true} {
		t.Run("cached="+strconv.FormatBool(cached), func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			s.put("dst/d", 0, nil)
			s.failPart = func(int, int) bool {
				s.store(s.at("dst/d").Id, "b", time.Unix(1000, 0), []byte("foreign"))
				return false
			}
			f := s.plain(ctx, "dst", true)
			if cached {
				ctx = fs.WithUploadAdmissionStore(ctx, &b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}})
				ctx = fs.WithUploadAdmissionIntent(ctx, fs.UploadAdmissionIntent{Source: src, Destination: f, DestinationRemote: "d/b"})
			} else {
				ctx = fs.WithMountStream(ctx)
			}
			_, err := f.Put(ctx, bytes.NewReader([]byte("second")), src)
			require.ErrorIs(t, err, errUploadDestinationChanged)
			require.False(t, fs.IsUploadAdmissionError(err))
			require.NotContains(t, err.Error(), "d/b")
			require.NotContains(t, err.Error(), "command")
			requireWrapped(t.Context(), t, s.plain(ctx, "", true), map[string][]byte{"dst/d/b": []byte("foreign")})
		})
	}
}

// The journal of a mounted file pins its name, so --name-transform does not
// change the name that is sent.
func TestGuardedMountNameTransform(t *testing.T) {
	oldCacheDir := config.GetCacheDir()
	require.NoError(t, config.SetCacheDir(t.TempDir()))
	t.Cleanup(func() { _ = config.SetCacheDir(oldCacheDir) })
	ctx, s := wrapContext(t), newWrapServer(t)
	require.NoError(t, transform.SetOptions(ctx, "all,uppercase"))
	s.put("dst/d", 0, nil)
	v := wrapVFS(ctx, s.plain(ctx, "dst", true), 10*time.Millisecond)
	defer v.Shutdown()
	for i, data := range []string{"first", "second one"} {
		require.NoError(t, v.WriteFile("d/a", []byte(data), 0o600))
		v.WaitForWriters(10 * time.Second)
		require.Eventually(t, func() bool {
			stats := v.Stats()["diskCache"].(rc.Params)
			return stats["uploadsQueued"] == 0 && stats["uploadsInProgress"] == 0
		}, 10*time.Second, 10*time.Millisecond)
		require.Len(t, s.order, i+1)
		requireWrapped(ctx, t, s.plain(ctx, "dst", true), map[string][]byte{"d/a": []byte(data)})
	}
	require.Equal(t, []string{"dst", "dst/d"}, s.folders())
}
