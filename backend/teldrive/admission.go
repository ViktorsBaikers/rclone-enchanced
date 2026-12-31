package teldrive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/lib/readers"
)

var (
	errAdmissionConflict = errors.New("TelDrive upload admission conflicts with the original request")
	// errAdmissionOutdated is an errAdmissionConflict which a mount solves with
	// EndUploadAdmission and a new admission.
	errAdmissionOutdated   = fmt.Errorf("%w: %w", errAdmissionConflict, fs.ErrUploadAdmissionOutdated)
	errAdmissionUnresolved = errors.New("TelDrive original admission is unavailable or requires current source proof")
	// errSessionEnded is an errAdmissionUnresolved where the session was aborted
	// or has expired, so it has not stored a file and never will.
	errSessionEnded = fmt.Errorf("%w: its upload session has ended", errAdmissionUnresolved)
	// errSessionMissing is the answer of the server that it has no session, or
	// that the file which the session stored is deleted or in the trash.
	errSessionMissing = errors.New("upload session is missing")
	// errPartUnchecked is about a part which the server stored without a checksum,
	// so nothing proves that it has the bytes of the source.
	errPartUnchecked = errors.New("the server stores uploads without checksums, so rclone cannot check them: set uploads.hashing-enabled to true in the TelDrive server config (or TELDRIVE_UPLOADS_HASHING_ENABLED=true) and restart the server")
	// errCommittedConflict is an errAdmissionConflict where the server holds a
	// committed result that differs from this upload; retrying cannot change it.
	errCommittedConflict error = committedConflictError{}
)

// committedConflictError lets the VFS write-back recognise a repeated
// conflict with a committed result without importing this backend.
type committedConflictError struct{}

func (committedConflictError) Error() string { return errAdmissionConflict.Error() }

func (committedConflictError) Unwrap() error { return errAdmissionConflict }

// UploadConflict marks the error as a conflict with a committed upload.
func (committedConflictError) UploadConflict() bool { return true }

// Paths stay private and root-relative spellings are canonicalized before indexing.
// Source metadata and wire policy are fingerprints, not keys that can select a new attempt.
type admissionIdentity struct {
	remote          [32]byte
	source          [32]byte
	sourcePath      string
	requestedTarget string
}

type admissionSourceFingerprint struct {
	Size    int64
	ModTime time.Time
	MIME    string
}

type uploadAdmission struct {
	mu                 sync.Mutex
	busy               chan struct{}
	identity           admissionIdentity
	effectiveTarget    string
	kind               string
	fingerprint        [32]byte
	sourceFingerprint  admissionSourceFingerprint
	logicalFingerprint admissionSourceFingerprint
	key                string
	request            *api.UploadCreateRequest
	copyRequest        *api.FileCopy
	copySourceID       string
	uploadID           string
	partSize           int64
	encryption         bool
	resultID           string
	version            uint64
	store              fs.UploadAdmissionStore
	durable            fs.UploadAdmissionState
	guarded            *guardedIntent
	foreign            bool // the journal is of other options, perhaps of another server
	wrapped            bool // the upload of a wrapping remote: never resumed, never guarded
	finished           bool // the outcome is known, so the next attempt is a new request
	stored             bool // finished with success
	createSent         bool // so a refusal may not be the answer to the only request
	completes          int  // completions sent without a known outcome
	refused            bool // the last attempt failed because the destination changed, and stored nothing
	users              int  // attempts that prepared this upload
	copied             bool // a finished copy: the same copy again replays its receipt
	stream             bool // has no intent, so its entry is dropped when it finishes: a mount must not keep one per file
	mount              bool // a stream of a mount without a cache
	scope              *admissionScope
}

type admissionSnapshot struct {
	partSize     int64 // of a new request
	version      uint64
	key          string
	request      *api.UploadCreateRequest
	copyRequest  *api.FileCopy
	copySourceID string
	uploadID     string
	source       admissionSourceFingerprint
	finished     bool
	createSent   bool
}

type admissionScopeKey struct {
	kind string
	id   uint64
}

type admissionScope struct {
	entries map[admissionIdentity]*uploadAdmission
	live    map[*uploadAdmission]struct{} // the entries that are not finished, the only ones that can hold a file
	ready   chan struct{}
	closed  bool
	err     error
}

// One registry owns all ephemeral entries. Live jobs are never evicted by age.
var commandAdmissions = struct {
	sync.Mutex
	run    uint64
	scopes map[admissionScopeKey]*admissionScope
}{scopes: make(map[admissionScopeKey]*admissionScope)}

func admissionScopeForContext(ctx context.Context) (*admissionScope, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	var lifetime context.Context
	var key admissionScopeKey
	if fs.IsRCRequest(ctx) && cache.JobGetJobID == nil {
		return nil, errAdmissionUnresolved
	}
	if cache.JobGetJobID != nil {
		if id, ok := cache.JobGetJobID(fs.UploadAdmissionJobContext(ctx)); ok {
			if id <= 0 || cache.JobOnFinish == nil || cache.JobIsRunning == nil || !cache.JobIsRunning(id) {
				return nil, errAdmissionUnresolved
			}
			key = admissionScopeKey{"job", uint64(id)}
		}
	}
	if key.kind == "" {
		if run := commandAdmissionRun(ctx); run != 0 {
			key = admissionScopeKey{"command", run}
		}
	}
	if key.kind == "" {
		if id, owner, ok := fs.UploadAdmissionTransientScopeFromContext(ctx); ok {
			if id == 0 || owner == nil {
				return nil, errAdmissionUnresolved
			}
			if err := context.Cause(owner); err != nil {
				return nil, err
			}
			key, lifetime = admissionScopeKey{"transient", id}, owner
		}
	}
	if key.kind == "" {
		return nil, nil
	}
	commandAdmissions.Lock()
	scope := commandAdmissions.scopes[key]
	if scope == nil {
		if key.kind == "command" {
			if key.id < commandAdmissions.run {
				commandAdmissions.Unlock()
				return nil, errAdmissionUnresolved
			}
			if key.id != commandAdmissions.run {
				delete(commandAdmissions.scopes, admissionScopeKey{"command", commandAdmissions.run})
				commandAdmissions.run = key.id
			}
		}
		scope = &admissionScope{entries: make(map[admissionIdentity]*uploadAdmission),
			live: make(map[*uploadAdmission]struct{}), ready: make(chan struct{})}
		commandAdmissions.scopes[key] = scope
		commandAdmissions.Unlock()
		var err error
		if key.kind == "job" {
			_, err = cache.JobOnFinish(int64(key.id), func() {
				commandAdmissions.Lock()
				scope.closed = true
				scope.entries = nil
				scope.live = nil
				delete(commandAdmissions.scopes, key)
				commandAdmissions.Unlock()
			})
			if err == nil && !cache.JobIsRunning(int64(key.id)) {
				err = errAdmissionUnresolved
			}
		}
		if key.kind == "transient" {
			context.AfterFunc(lifetime, func() {
				commandAdmissions.Lock()
				scope.closed = true
				scope.entries, scope.live = nil, nil
				delete(commandAdmissions.scopes, key)
				commandAdmissions.Unlock()
			})
		}
		commandAdmissions.Lock()
		scope.err = err
		if err != nil {
			scope.closed = true
			delete(commandAdmissions.scopes, key)
		}
		close(scope.ready)
		commandAdmissions.Unlock()
	} else {
		commandAdmissions.Unlock()
	}
	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-scope.ready:
	}
	commandAdmissions.Lock()
	defer commandAdmissions.Unlock()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if scope.closed || scope.err != nil {
		return nil, errAdmissionUnresolved
	}
	// A positive final probe admits this work; later completion cannot undo it.
	if key.kind == "job" && !cache.JobIsRunning(int64(key.id)) {
		return nil, errAdmissionUnresolved
	}
	return scope, nil
}

func loadDurableAdmission(ctx context.Context, store fs.UploadAdmissionStore) (fs.UploadAdmissionState, *api.UploadCreateRequest, error) {
	state, err := store.LoadUploadAdmission(ctx)
	if err != nil {
		return state, nil, err
	}
	if _, err := uuid.Parse(state.Generation); err != nil {
		return state, nil, errAdmissionUnresolved
	}
	if state.RequestKey == "" && len(state.Request) == 0 && state.IntentFingerprint == "" && state.UploadID == "" {
		return state, nil, nil
	}
	if _, err := uuid.Parse(state.RequestKey); err != nil {
		return state, nil, errAdmissionUnresolved
	}
	digest, err := hex.DecodeString(state.IntentFingerprint)
	if err != nil || len(digest) != sha256.Size {
		return state, nil, errAdmissionUnresolved
	}
	if state.UploadID != "" {
		if _, err := uuid.Parse(state.UploadID); err != nil {
			return state, nil, errAdmissionUnresolved
		}
	}
	var request api.UploadCreateRequest
	decoder := json.NewDecoder(bytes.NewReader(state.Request))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || request.Name == "" || request.Size < 0 {
		return state, nil, errAdmissionUnresolved
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return state, nil, errAdmissionUnresolved
	}
	return state, &request, nil
}

func canonicalAdmissionPath(root, remote string) string {
	return strings.TrimPrefix(path.Clean("/"+strings.Trim(root, "/")+"/"+strings.Trim(remote, "/")), "/")
}

func admissionDigest(value any) [32]byte {
	body, err := json.Marshal(value)
	if err != nil {
		panic("invalid internal admission fingerprint")
	}
	return sha256.Sum256(body)
}

// The credential participates only in this private digest, never in errors or journals.
func (f *Fs) admissionRemoteIdentity() [32]byte {
	return admissionDigest(struct {
		Name, Host, Credential string
		UserID                 int64
	}{
		f.name, strings.TrimRight(f.opt.ApiHost, "/"), f.opt.APIKey, f.userId,
	})
}

func admissionSourceIdentity(source fs.Info) [32]byte {
	if source == nil {
		return admissionDigest("source-less")
	}
	if f, ok := source.(*Fs); ok {
		return f.admissionRemoteIdentity()
	}
	return admissionDigest(struct{ Name string }{source.Name()})
}

func admissionSourcePath(source fs.ObjectInfo) string {
	root := ""
	if source.Fs() != nil {
		root = source.Fs().Root()
	}
	return canonicalAdmissionPath(root, source.Remote())
}

func commandAdmissionRun(ctx context.Context) uint64 {
	if fs.IsRCRequest(ctx) {
		return 0
	}
	return fs.GetConfig(ctx).CommandRunID
}

// wrappedIntent reports an intent whose destination is another remote that
// stores its objects here. Its source, name, size and hash describe the
// logical file, so they must not be compared with an object of this backend.
func wrappedIntent(ctx context.Context) bool {
	intent, ok := fs.UploadAdmissionIntentFromContext(ctx)
	if !ok || intent.Destination == nil {
		return false
	}
	_, plain := intent.Destination.(*Fs)
	return !plain
}

// admissionIntent returns the transfer intent if it is for this backend.
func admissionIntent(ctx context.Context) (fs.UploadAdmissionIntent, bool) {
	if wrappedIntent(ctx) {
		return fs.UploadAdmissionIntent{}, false
	}
	return fs.UploadAdmissionIntentFromContext(ctx)
}

// admissionStore returns the journal of the transfer if it is for this
// backend. A wrapping remote can send several objects for one journal.
func admissionStore(ctx context.Context) (fs.UploadAdmissionStore, bool) {
	if wrappedIntent(ctx) {
		return nil, false
	}
	return fs.UploadAdmissionStoreFromContext(ctx)
}

// isWrappedUpload reports whether source comes from a remote that wraps this
// one. A stream has no intent; then only the owner of source can show it.
func isWrappedUpload(ctx context.Context, source fs.ObjectInfo) bool {
	if _, ok := fs.UploadAdmissionIntentFromContext(ctx); ok || source == nil {
		return wrappedIntent(ctx)
	}
	_, ok := source.Fs().(fs.UnWrapper)
	return ok
}

// selectUploadAdmission is the single selector for upload and copy. Kind is a
// transport discriminator: a retained copy vetoes a replacement upload as well.
func (f *Fs) selectUploadAdmission(ctx context.Context, kind string, source fs.ObjectInfo, requestedRemote, effectiveRemote string, transport [32]byte) (*uploadAdmission, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	logical := source
	destinationRoot := f.root
	if intent, ok := admissionIntent(ctx); ok {
		primary, usable := intent.Destination.(*Fs)
		if !usable || primary.admissionRemoteIdentity() != f.admissionRemoteIdentity() || intent.Source == nil {
			return nil, errAdmissionConflict
		}
		logical, requestedRemote, destinationRoot = intent.Source, intent.DestinationRemote, primary.root
	}
	if logical == nil {
		return nil, errAdmissionUnresolved
	}
	identity := admissionIdentity{
		remote: f.admissionRemoteIdentity(), source: admissionSourceIdentity(logical.Fs()),
		sourcePath: admissionSourcePath(logical), requestedTarget: canonicalAdmissionPath(destinationRoot, requestedRemote),
	}
	// Static raw-stream metadata identifies transport only, not a persistent source.
	if _, _, transient := fs.UploadAdmissionTransientScopeFromContext(ctx); transient {
		if _, hasIntent := fs.UploadAdmissionIntentFromContext(ctx); !hasIntent {
			identity.source, identity.sourcePath = admissionSourceIdentity(nil), ""
		}
	}
	effective := canonicalAdmissionPath(f.root, effectiveRemote)
	sourceFingerprint := admissionSourceFingerprint{source.Size(), source.ModTime(ctx).UTC(), fs.MimeType(ctx, source)}
	logicalFingerprint := admissionSourceFingerprint{logical.Size(), logical.ModTime(ctx).UTC(), fs.MimeType(ctx, logical)}
	fingerprint := admissionDigest(struct {
		Size                                 int64
		ModTime, MIME, Effective, UploadHost string
		Transport                            [32]byte
		Logical                              admissionSourceFingerprint
		Encrypt                              bool
		ChunkSize                            fs.SizeSuffix
		ChannelID                            int64
		Encoding                             string
	}{sourceFingerprint.Size, sourceFingerprint.ModTime.Format(time.RFC3339Nano), sourceFingerprint.MIME, effective,
		f.opt.UploadHost, transport, logicalFingerprint, f.opt.EncryptFiles, f.opt.ChunkSize, f.opt.ChannelID, f.opt.Enc.String()})
	newAdmission := func() *uploadAdmission {
		return &uploadAdmission{identity: identity, effectiveTarget: effective, kind: kind, fingerprint: fingerprint,
			sourceFingerprint: sourceFingerprint, logicalFingerprint: logicalFingerprint, mount: fs.IsMountStream(ctx)}
	}
	if isWrappedUpload(ctx, source) {
		// Every attempt can send other bytes, so it shares no key, session or
		// request with an earlier attempt.
		selected := newAdmission()
		selected.key, selected.wrapped = uuid.NewString(), true
		return selected, nil
	}
	if store, ok := admissionStore(ctx); ok {
		if kind != "upload" {
			return nil, errAdmissionConflict
		}
		state, request, err := loadDurableAdmission(ctx, store)
		if err != nil {
			return nil, err
		}
		if request != nil && (request.Name != f.opt.Enc.FromStandardName(path.Base(effective)) ||
			request.Size != sourceFingerprint.Size || !request.ModTime.Equal(sourceFingerprint.ModTime) ||
			request.MimeType != sourceFingerprint.MIME || request.Encryption != f.opt.EncryptFiles ||
			request.ConflictPolicy != "replace" || request.PreferredPartSize <= 0 || request.PreferredPartSize > int64(f.opt.ChunkSize) ||
			request.PreferredPartSize%tdhash.BlockSize != 0 || state.PartSize < 0 || state.PartSize > request.PreferredPartSize ||
			state.PartSize%tdhash.BlockSize != 0) {
			return nil, f.outdatedAdmission()
		}
		if request != nil && state.PartSize != 0 {
			request.PreferredPartSize = state.PartSize
		}
		digest := admissionDigest([]any{identity.remote, identity.source, identity.sourcePath, identity.requestedTarget, fingerprint})
		binding := hex.EncodeToString(digest[:])
		// The session of the same file is good with other options too, if this
		// server knows it.
		foreign := state.IntentFingerprint != "" && state.IntentFingerprint != binding
		if foreign && (f.opt.GuardedUpload || state.UploadID == "") {
			return nil, f.outdatedAdmission()
		}
		selected := newAdmission()
		selected.store, selected.durable, selected.foreign = store, state, foreign
		selected.durable.IntentFingerprint = cmp.Or(state.IntentFingerprint, binding)
		selected.request, selected.key, selected.uploadID = request, state.RequestKey, state.UploadID
		if selected.key == "" {
			selected.key = uuid.NewString()
		}
		return selected, nil
	}
	scope, err := admissionScopeForContext(ctx)
	if err != nil {
		return nil, err
	}
	if scope == nil {
		selected := newAdmission()
		selected.key = uuid.NewString()
		return selected, nil
	}
	commandAdmissions.Lock()
	defer commandAdmissions.Unlock()
	if scope.closed {
		return nil, errAdmissionUnresolved
	}
	if retained := scope.entries[identity]; retained != nil && (!retained.isFinished() ||
		kind == "copy" && retained.isCopied() && retained.fingerprint == fingerprint) {
		retained.mu.Lock()
		defer retained.mu.Unlock()
		if kind == "copy" && retained.kind == "upload" && retained.request != nil &&
			retained.logicalFingerprint == logicalFingerprint && retained.effectiveTarget == effective {
			return nil, fs.ErrorCantCopy // go on with the upload that already started
		}
		// Only an unfrozen preflight may take ordinary manual-copy fallback.
		if retained.kind != kind && retained.request == nil && retained.copyRequest == nil && retained.busy == nil &&
			retained.logicalFingerprint == logicalFingerprint && retained.effectiveTarget == effective {
			retained.kind, retained.fingerprint, retained.effectiveTarget = kind, fingerprint, effective
			retained.sourceFingerprint = sourceFingerprint
		}
		if retained.kind != kind || retained.fingerprint != fingerprint || retained.effectiveTarget != effective {
			return nil, retained.heldLocked(ctx, errAdmissionConflict)
		}
		return retained, nil
	}
	selected := newAdmission()
	selected.key = uuid.NewString()
	scope.entries[identity] = selected
	// Index pending selections too; a snapshot becomes admitted atomically when
	// FreezeRequest/SelectUploadID publishes its immutable request under entry.mu.
	scope.live[selected] = struct{}{}
	selected.scope = scope
	_, intent := fs.UploadAdmissionIntentFromContext(ctx)
	selected.stream = !intent
	return selected, nil
}

// finish records that the outcome of the request is known, and whether the
// server stored the file.
func (a *uploadAdmission) finish(stored bool) {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.finished, a.stored, a.copied = true, stored, stored && a.copied
	a.mu.Unlock()
	a.leave(a.stream)
}

// leave takes a finished entry out of the index of its scope, and out of the
// scope if it is not needed again.
func (a *uploadAdmission) leave(forget bool) {
	if a.scope == nil {
		return
	}
	commandAdmissions.Lock()
	defer commandAdmissions.Unlock()
	delete(a.scope.live, a)
	if forget && a.scope.entries[a.identity] == a {
		delete(a.scope.entries, a.identity)
	}
}

func (a *uploadAdmission) isFinished() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.finished
}

func (a *uploadAdmission) isCopied() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.copied
}

func (a *uploadAdmission) setCopied(copied bool) {
	a.mu.Lock()
	a.finished, a.stored, a.copied = true, copied, copied
	a.mu.Unlock()
	a.leave(false)
}

func (a *uploadAdmission) addUser() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.users++
}

// shared reports that more than one attempt used the session.
func (a *uploadAdmission) shared() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.users > 1
}

func (a *uploadAdmission) markCreateSent() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.createSent = true
}

// addCompletes counts a completion of the session uploadID before it is sent,
// and takes it back if the server refused it.
func (a *uploadAdmission) addCompletes(uploadID string, n int) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.uploadID != uploadID {
		return // replaced meanwhile, with its completions
	}
	a.completes += n
	a.refused = false
}

// completing reports a completion that was sent and has no known outcome.
func (a *uploadAdmission) completing() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.completes != 0
}

// refusedOutright reports that the server answered the only request sent with
// a refusal, so nothing changed. A 409 can also mean that an earlier request
// still runs or that the parent folder is gone, and an answer without an error
// code can come from a proxy.
func refusedOutright(err error, attempts int) bool {
	var status *apiError
	if attempts != 1 || !errors.As(err, &status) || status.DecodeErr != nil || status.Code == "" {
		return false
	}
	switch status.StatusCode {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound,
		http.StatusGone, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// acquireUploadAdmission selects an admission and waits for its turn to prepare
// it. If the request finished while this attempt waited, it selects a new one.
func (f *Fs) acquireUploadAdmission(ctx context.Context, kind string, source fs.ObjectInfo, requestedRemote, effectiveRemote string, transport [32]byte) (*uploadAdmission, func(), error) {
	for {
		admission, err := f.selectUploadAdmission(ctx, kind, source, requestedRemote, effectiveRemote, transport)
		if err != nil {
			return nil, nil, err
		}
		release, err := admission.acquire(ctx)
		if err != nil {
			return nil, nil, err
		}
		if !admission.isFinished() || admission.isCopied() {
			return admission, release, nil
		}
		release()
	}
}

// acquire serializes duplicate preparation without holding a mutex over IO.
func (a *uploadAdmission) acquire(ctx context.Context) (func(), error) {
	for {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		a.mu.Lock()
		if a.busy == nil {
			done := make(chan struct{})
			a.busy = done
			a.mu.Unlock()
			return func() { a.mu.Lock(); a.busy = nil; close(done); a.mu.Unlock() }, nil
		}
		done := a.busy
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-done:
		}
	}
}

func cloneAdmissionRequest(request *api.UploadCreateRequest) *api.UploadCreateRequest {
	if request == nil {
		return nil
	}
	copy := *request
	if request.Hash != nil {
		hash := *request.Hash
		copy.Hash = &hash
	}
	return &copy
}

func (a *uploadAdmission) snapshot() admissionSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	snapshot := admissionSnapshot{version: a.version, key: a.key, request: cloneAdmissionRequest(a.request), copySourceID: a.copySourceID, uploadID: a.uploadID, source: a.sourceFingerprint, finished: a.finished,
		createSent: a.createSent}
	if a.copyRequest != nil {
		copy := *a.copyRequest
		snapshot.copyRequest = &copy
	}
	return snapshot
}

func (a *uploadAdmission) selectionVersion() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.version
}

// freezeGuardedIntent binds the incarnation, keys and captured destination to
// this admission once. Later attempts must present the identical intent.
func (a *uploadAdmission) freezeGuardedIntent(ctx context.Context, incarnation string, destination api.GuardedUploadDestination) (*guardedIntent, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if _, err := uuid.Parse(incarnation); err != nil {
		return nil, errAdmissionConflict
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.kind != "upload" || a.request == nil || a.key == "" {
		return nil, errAdmissionConflict
	}
	if a.guarded != nil {
		if a.guarded.incarnation != incarnation || !guardedDestinationEqual(a.guarded.destination, destination) {
			return nil, errAdmissionConflict
		}
		copy := *a.guarded
		return &copy, nil
	}
	intent := guardedIntent{
		incarnation: incarnation, createKey: a.key, completeKey: uuid.NewString(), destination: destination,
	}
	a.guarded = &intent
	a.version++
	copy := intent
	return &copy, nil
}

func (a *uploadAdmission) guardedSnapshot() (*guardedIntent, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.guarded == nil {
		return nil, false
	}
	copy := *a.guarded
	return &copy, true
}

// FreezeRequest authorizes same-key POST replay only after successful absence discovery.
func (a *uploadAdmission) FreezeRequest(ctx context.Context, request api.UploadCreateRequest) error {
	return a.freezeUploadRequest(ctx, request, "")
}

// AdoptUpload commits request and selected ID together before the first exact GET.
func (a *uploadAdmission) AdoptUpload(ctx context.Context, request api.UploadCreateRequest, uploadID string) error {
	if uploadID == "" {
		return errAdmissionUnresolved
	}
	if a.store != nil {
		if _, err := uuid.Parse(uploadID); err != nil {
			return errAdmissionUnresolved
		}
	}
	return a.freezeUploadRequest(ctx, request, uploadID)
}

func (a *uploadAdmission) freezeUploadRequest(ctx context.Context, request api.UploadCreateRequest, uploadID string) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	request.ModTime = request.ModTime.UTC()
	a.mu.Lock()
	if a.kind != "upload" {
		a.mu.Unlock()
		return errAdmissionConflict
	}
	if a.request != nil {
		sameHash := (a.request.Hash == nil && request.Hash == nil) ||
			(a.request.Hash != nil && request.Hash != nil && *a.request.Hash == *request.Hash)
		original, candidate := *a.request, request
		original.Hash, candidate.Hash = nil, nil
		sameID := uploadID == "" || a.uploadID == uploadID
		a.mu.Unlock()
		if !sameHash || original != candidate || !sameID {
			return errAdmissionConflict
		}
		return nil
	}
	state, version := a.durable, a.version
	state.RequestKey, state.UploadID = a.key, uploadID
	if a.store != nil {
		state.Request, _ = json.Marshal(request)
	}
	a.mu.Unlock()
	if a.store != nil {
		if err := a.store.StoreUploadAdmission(ctx, state); err != nil {
			return err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.version != version {
		return errAdmissionConflict
	}
	a.request, a.uploadID, a.durable = cloneAdmissionRequest(&request), uploadID, state
	a.version++
	return nil
}

// SelectUploadID is monotone even when the following exact GET fails or truncates.
func (a *uploadAdmission) SelectUploadID(ctx context.Context, uploadID string) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if uploadID == "" {
		return errAdmissionUnresolved
	}
	if a.store != nil {
		if _, err := uuid.Parse(uploadID); err != nil {
			return errAdmissionUnresolved
		}
	}
	a.mu.Lock()
	if a.kind != "upload" || a.request == nil {
		a.mu.Unlock()
		return errAdmissionConflict
	}
	if a.uploadID != "" {
		same := a.uploadID == uploadID
		a.mu.Unlock()
		if !same {
			return errAdmissionConflict
		}
		return nil
	}
	state, version := a.durable, a.version
	state.UploadID = uploadID
	a.mu.Unlock()
	if a.store != nil {
		if err := a.store.StoreUploadAdmission(ctx, state); err != nil {
			return err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.version != version {
		return errAdmissionConflict
	}
	a.uploadID, a.durable = uploadID, state
	a.version++
	return nil
}

// setPartSize makes the request that follows restart ask for parts of this size.
func (a *uploadAdmission) setPartSize(size int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.request = cloneAdmissionRequest(a.request)
	a.request.PreferredPartSize, a.durable.PartSize = size, size
}

// restart makes the next attempt send the same request as a new one, because the
// session ended has no file for it and never will. ended is the key of the
// request if the server never told the name of the session.
func (a *uploadAdmission) restart(ctx context.Context, ended string) error {
	a.mu.Lock()
	if cmp.Or(a.uploadID, a.key) != ended {
		a.mu.Unlock()
		return nil // another attempt did it
	}
	state, version := a.durable, a.version
	state.RequestKey, state.UploadID, state.Ended = uuid.NewString(), "", ended
	a.mu.Unlock()
	if a.store != nil {
		err := a.store.StoreUploadAdmission(ctx, state)
		if err == nil {
			state, err = a.store.LoadUploadAdmission(ctx) // the next change must have the bytes of the store
		}
		if err != nil {
			return err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.version != version {
		return errAdmissionConflict
	}
	state.Ended = ""
	a.key, a.uploadID, a.durable = state.RequestKey, "", state
	a.partSize, a.encryption, a.createSent, a.resultID, a.completes = 0, false, false, "", 0
	a.version++
	return nil
}

// sessionHasEnded reports that err is about a session that was aborted or has
// expired.
func sessionHasEnded(err error) bool {
	var status *apiError
	return errors.Is(err, errSessionEnded) ||
		errors.As(err, &status) && status.StatusCode == http.StatusGone && status.Code == "upload_expired"
}

// sameKeyHasEnded reports that err, the answer to a repeated creation, is about
// a session that has ended.
func sameKeyHasEnded(err error) bool {
	var status *apiError
	return sessionHasEnded(err) ||
		errors.As(err, &status) && status.StatusCode == http.StatusConflict && status.Code == "upload_invalid_state"
}

func (a *uploadAdmission) observeSession(ctx context.Context, session api.UploadSession) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if session.ID != a.uploadID || session.PartSize <= 0 || !session.RequiresCompletionManifest {
		return errAdmissionUnresolved
	}
	if a.partSize != 0 && (a.partSize != session.PartSize || a.encryption != session.Encryption) {
		return errAdmissionConflict
	}
	if a.resultID != "" && a.resultID != session.FileId {
		return errAdmissionConflict
	}
	if a.partSize == 0 {
		a.partSize, a.encryption = session.PartSize, session.Encryption
		a.version++
	}
	if session.State == "completed" && a.resultID == "" {
		if session.FileId == "" {
			return errAdmissionUnresolved
		}
		a.resultID = session.FileId
		a.version++
	}
	return nil
}

func (a *uploadAdmission) freezeCopyRequest(ctx context.Context, sourceID string, request api.FileCopy) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.kind != "copy" || sourceID == "" {
		return errAdmissionConflict
	}
	if a.copyRequest != nil {
		if a.copySourceID != sourceID || *a.copyRequest != request {
			return errAdmissionConflict
		}
		return nil
	}
	a.copySourceID = sourceID
	a.copyRequest = &request
	a.version++
	return nil
}

func admissionPathContains(parent, child string) bool {
	return parent == "" || parent == child || strings.HasPrefix(child, parent+"/")
}

// reconcileAdmissions reads original authorized sessions only. Frozen POSTs and
// metadata-only completed results never authorize folder creation or a move.
func (f *Fs) reconcileAdmissions(ctx context.Context, source fs.Info, sourceRemote, destinationRemote string, subtree bool) error {
	return f.reconcileAdmissionTarget(ctx, source, sourceRemote, canonicalAdmissionPath(f.root, destinationRemote), subtree)
}

// heldError names the file that a refusal is about and tells the user what to do.
type heldError struct {
	path    string // from the top of the remote, empty for a mount
	err     error
	refused bool   // the server certainly did not store the file
	advice  string // what to do after the check
}

func (e *heldError) Error() string {
	if e.refused {
		return e.path + ": the upload was refused because the destination changed: check the file or its folder at the destination" + e.advice
	}
	cause := ""
	if !errors.Is(e.err, errAdmissionUnresolved) && !errors.Is(e.err, errAdmissionConflict) {
		cause = " (" + logCause(e.err) + ")" // the error itself can contain ids
	}
	if e.path == "" {
		return "the outcome of an earlier transfer is unknown" + cause
	}
	return e.path + ": the outcome of an earlier transfer is unknown" + cause + ": check the file at the destination" + e.advice
}

func (e *heldError) Unwrap() error { return e.err }

// Is lets a caller outside the backend see that the outcome is known.
func (e *heldError) Is(target error) bool { return e.refused && target == fs.ErrGuardedRefused }

// held wraps err, a refusal because of a.
func (a *uploadAdmission) held(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.heldLocked(ctx, err)
}

// heldLocked needs a.mu. The log of a mount names no files, and its user runs
// no command again.
func (a *uploadAdmission) heldLocked(ctx context.Context, err error) error {
	if a.mount {
		return &heldError{err: err}
	}
	return &heldError{a.effectiveTarget, err, a.refused, fs.NextCommandAdvice(ctx)}
}

// destinationChanged names the file in err if err says that its destination
// changed. known reports that no request can have stored the file.
func (a *uploadAdmission) destinationChanged(ctx context.Context, err error, known bool) error {
	if !errors.Is(err, errUploadDestinationChanged) || a.store != nil || a.mount {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.refused = known
	return a.heldLocked(ctx, err)
}

// checkHeld refuses to delete or move away the file at remote, or the folder
// that contains it, while the outcome of its transfer is unknown. A stream, which
// has no intent, is not covered: a mount is one long command, and its user must
// be able to delete the file.
func (f *Fs) checkHeld(ctx context.Context, remote string, subtree bool) error {
	scope, err := admissionScopeForContext(ctx)
	if err != nil {
		return &fs.UploadAdmissionError{Err: err}
	}
	if scope == nil {
		return nil
	}
	self := f.admissionRemoteIdentity()
	target := canonicalAdmissionPath(f.root, remote)
	var affected []*uploadAdmission
	commandAdmissions.Lock()
	for entry := range scope.live {
		if entry.identity.remote != self || entry.stream {
			continue
		}
		if entry.effectiveTarget == target || subtree && admissionPathContains(target, entry.effectiveTarget) {
			affected = append(affected, entry)
		}
	}
	commandAdmissions.Unlock()
	for _, entry := range affected {
		if admitted, err := f.reconcileAdmissionEntry(ctx, entry); admitted || err != nil {
			return &fs.UploadAdmissionError{Err: entry.held(ctx, cmp.Or(err, errAdmissionUnresolved))}
		}
	}
	return nil
}

func (f *Fs) reconcileCreateDir(ctx context.Context, pathID, leaf string) error {
	parent, ok := f.dirCache.GetInv(pathID)
	if !ok {
		return f.reconcileAdmissions(ctx, nil, "", "", true)
	}
	root := f.root
	// Before FindRoot completes the inverse cache is relative to the drive root.
	// Do not call FoundRoot here: dircache holds its own mutex during this callback.
	if cachedRoot, ok := f.dirCache.Get(""); ok && cachedRoot == rootID {
		root = ""
	}
	return f.reconcileAdmissionTarget(ctx, nil, "", canonicalAdmissionPath(root, path.Join(parent, leaf)), true)
}

func (f *Fs) reconcileAdmissionTarget(ctx context.Context, source fs.Info, sourceRemote, target string, subtree bool) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if wrappedIntent(ctx) {
		return nil // an earlier stream through the wrapper left an entry that no retry resolves
	}
	if store, ok := fs.UploadAdmissionStoreFromContext(ctx); ok {
		state, request, err := loadDurableAdmission(ctx, store)
		if err != nil {
			return err
		}
		if request == nil {
			return nil
		}
		if state.UploadID == "" {
			return errAdmissionUnresolved
		}
		if _, err := (&Object{fs: f}).getUploadSession(ctx, state.UploadID); err != nil {
			return err
		}
		return errAdmissionUnresolved
	}
	scope, err := admissionScopeForContext(ctx)
	if err != nil {
		return err
	}
	if scope == nil {
		return nil
	}
	remote := f.admissionRemoteIdentity()
	sourceID := admissionSourceIdentity(source)
	sourcePath := ""
	if source != nil {
		sourcePath = canonicalAdmissionPath(source.Root(), sourceRemote)
	}
	commandAdmissions.Lock()
	if scope.closed {
		commandAdmissions.Unlock()
		return errAdmissionUnresolved
	}
	var affected []*uploadAdmission
	{
		for entry := range scope.live {
			identity := entry.identity
			if identity.remote != remote {
				continue
			}
			targetMatch := identity.requestedTarget == target || entry.effectiveTarget == target
			if subtree {
				targetMatch = admissionPathContains(target, identity.requestedTarget) || admissionPathContains(target, entry.effectiveTarget)
			}
			sourceMatch := source != nil && identity.source == sourceID && identity.sourcePath == sourcePath
			if subtree && source != nil {
				sourceMatch = identity.source == sourceID && admissionPathContains(sourcePath, identity.sourcePath)
			}
			if targetMatch || sourceMatch {
				affected = append(affected, entry)
			}
		}
	}
	commandAdmissions.Unlock()
	for _, entry := range affected {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		snapshot := entry.snapshot()
		// A selector with no frozen request has not admitted any remote work.
		if snapshot.finished || snapshot.request == nil && snapshot.copyRequest == nil {
			continue
		}
		if snapshot.uploadID == "" {
			return entry.held(ctx, errAdmissionUnresolved)
		}
		_, err := (&Object{fs: f}).getUploadSession(ctx, snapshot.uploadID)
		if err != nil {
			return entry.held(ctx, err)
		}
		// No body/manifest was verified by this directory or movement callback.
		return entry.held(ctx, errAdmissionUnresolved)
	}
	return nil
}

// outdatedAdmission returns the error for a stored admission which does not fit the
// source. A guarded upload never replaces it.
func (f *Fs) outdatedAdmission() error {
	if f.opt.GuardedUpload {
		return errAdmissionConflict
	}
	return errAdmissionOutdated
}

// EndUploadAdmission aborts the session of the stored admission. If that is not
// possible any more, the session has stored its file already. It returns a
// conflict if the server has another file or folder at remote since.
func (f *Fs) EndUploadAdmission(ctx context.Context, remote string) error {
	store, ok := admissionStore(ctx)
	if !ok || f.opt.GuardedUpload {
		return errAdmissionConflict
	}
	state, request, err := loadDurableAdmission(ctx, store)
	if err != nil {
		return err
	}
	if state.UploadID != "" { // else nothing was sent to a session whose name was never known
		if err := f.endAdmittedUpload(ctx, state.UploadID, *request); err != nil {
			return err
		}
	}
	if request == nil {
		return nil
	}
	_, err = f.findObject(ctx, parentIDOrRoot(request.ParentId), f.opt.Enc.ToStandardName(request.Name))
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return errCommittedConflict // the folder is gone, and what is in another one of its name came later
	} else if err != nil {
		return err
	}
	id, err := f.lookupFolder(ctx, path.Dir(remote))
	if errors.Is(err, fs.ErrorDirNotFound) {
		return nil // it was moved away, and nothing has its name
	} else if err == nil && id != parentIDOrRoot(request.ParentId) {
		return errCommittedConflict // the same if it was moved away
	}
	return err
}

// endAdmittedUpload is EndUploadAdmission for the session uploadID of request.
func (f *Fs) endAdmittedUpload(ctx context.Context, uploadID string, request api.UploadCreateRequest) error {
	o := &Object{fs: f}
	if ended, err := o.endUploadSession(ctx, uploadID); ended || err != nil {
		return err
	}
	session, err := o.getUploadSession(ctx, uploadID)
	leaf, directoryID := f.opt.Enc.ToStandardName(request.Name), parentIDOrRoot(request.ParentId)
	if errors.Is(err, errSessionMissing) {
		_, err = o.presentUpload(ctx, uploadID, request, leaf, directoryID)
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return nil // the folder is gone too, or it is another server
		}
		return err
	}
	if sessionHasEnded(err) {
		return nil
	}
	if err != nil {
		return err
	}
	switch session.State {
	case "completed":
		files, err := f.findObject(ctx, directoryID, leaf)
		if err == nil && len(files) != 0 && files[0].Id != session.FileId {
			return errCommittedConflict // what it stored was moved away
		} else if errors.Is(err, fs.ErrorObjectNotFound) {
			return nil
		}
		return err
	case "aborted", "expired":
		return nil
	}
	return errAdmissionUnresolved // it is storing the file now
}

// CheckUploadAdmission never allocates or replays a POST to prove absence.
func (f *Fs) CheckUploadAdmission(ctx context.Context, source fs.Object, destinationRemote string) (bool, error) {
	if err := context.Cause(ctx); err != nil {
		return false, err
	}
	if source == nil {
		return false, errAdmissionUnresolved
	}
	if intent, ok := admissionIntent(ctx); ok {
		primary, usable := intent.Destination.(*Fs)
		if !usable || primary.admissionRemoteIdentity() != f.admissionRemoteIdentity() || intent.Source == nil {
			return false, errAdmissionConflict
		}
		f, source, destinationRemote = primary, intent.Source, intent.DestinationRemote
	}
	if store, ok := admissionStore(ctx); ok {
		state, request, err := loadDurableAdmission(ctx, store)
		if err != nil {
			return false, err
		}
		if request == nil {
			return false, nil
		}
		// Reconstruct through the same selector to validate the durable binding.
		entry, err := f.selectUploadAdmission(ctx, "upload", source, destinationRemote, destinationRemote, [32]byte{})
		if err != nil {
			return true, err
		}
		if state.RequestKey != entry.snapshot().key {
			return true, errAdmissionConflict
		}
		return f.reconcileAdmissionEntry(ctx, entry)
	}
	scope, err := admissionScopeForContext(ctx)
	if err != nil || scope == nil {
		return false, err
	}
	entry, closed := f.admissionEntry(scope, source, destinationRemote)
	if closed {
		return false, errAdmissionUnresolved
	}
	if entry == nil || entry.isFinished() {
		return false, nil
	}
	entry.mu.Lock()
	original := entry.logicalFingerprint
	entry.mu.Unlock()
	current := admissionSourceFingerprint{source.Size(), source.ModTime(ctx).UTC(), fs.MimeType(ctx, source)}
	admitted, err := f.reconcileAdmissionEntry(ctx, entry)
	if current != original {
		if admitted || err != nil {
			return true, entry.held(ctx, errAdmissionConflict)
		}
		entry.finish(false) // the old version was never published, so the new one is a new transfer
	}
	return admitted, entry.held(ctx, err)
}

func (f *Fs) admissionEntry(scope *admissionScope, source fs.Object, destinationRemote string) (entry *uploadAdmission, closed bool) {
	identity := admissionIdentity{f.admissionRemoteIdentity(), admissionSourceIdentity(source.Fs()),
		admissionSourcePath(source), canonicalAdmissionPath(f.root, destinationRemote)}
	commandAdmissions.Lock()
	defer commandAdmissions.Unlock()
	return scope.entries[identity], scope.closed
}

// UnfinishedUpload reports that this command tried to store source at
// destinationRemote and has not succeeded, so a file there can be foreign.
func (f *Fs) UnfinishedUpload(ctx context.Context, source fs.Object, destinationRemote string) bool {
	scope, err := admissionScopeForContext(ctx)
	if err != nil || scope == nil {
		return err != nil
	}
	entry, closed := f.admissionEntry(scope, source, destinationRemote)
	if closed || entry == nil {
		return closed
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return !entry.stored
}

// reconcileAdmissionEntry returns false, nil if the destination is certainly
// unchanged by entry: no copy was sent, and the session, if known, has ended
// without a file or is still open while no completion has an unknown outcome.
// The next attempt then continues entry.
func (f *Fs) reconcileAdmissionEntry(ctx context.Context, entry *uploadAdmission) (bool, error) {
	snapshot := entry.snapshot()
	if snapshot.finished {
		return false, nil
	}
	if snapshot.request == nil && snapshot.copyRequest == nil {
		if entry.selectionVersion() != snapshot.version {
			return false, errAdmissionUnresolved
		}
		return false, nil
	}
	if snapshot.uploadID == "" {
		if snapshot.request != nil && entry.store == nil {
			return false, nil // at most an empty session exists, and the same key finds it
		}
		return true, errAdmissionUnresolved
	}
	session, err := (&Object{fs: f}).getUploadSession(ctx, snapshot.uploadID)
	if entry.store == nil && !entry.completing() && sessionHasEnded(err) {
		return false, nil // a completion that still runs can win against the expiry
	}
	if err != nil {
		return true, err
	}
	if entry.selectionVersion() != snapshot.version {
		return true, errAdmissionUnresolved
	}
	if snapshot.request == nil {
		return true, errAdmissionConflict
	}
	matches := uploadSessionRequestMatches(*session, *snapshot.request)
	if _, guarded := entry.guardedSnapshot(); guarded {
		matches = guardedSessionMatches(*session, *snapshot.request) == nil
	}
	if !matches {
		return true, errAdmissionConflict
	}
	// A journal does not say whether an earlier process sent a completion.
	if entry.store == nil && (session.State == "open" && session.ExpiresAt.After(time.Now()) && !entry.completing() ||
		session.State == "aborted" || session.State == "expired") {
		return false, nil
	}
	// A read-only discovery has not read current source bytes through EOF or
	// authorized the original result after that read, even for completed work.
	return true, errAdmissionUnresolved
}

type admissionSourceReadKey struct{}

func (f *Fs) reconcileDiscovery(ctx context.Context, destinationRemote string, subtree bool) error {
	if reading, _ := ctx.Value(admissionSourceReadKey{}).(bool); reading {
		return nil
	}
	source, exact, marked := fs.UploadAdmissionDiscoveryFromContext(ctx)
	if !marked {
		return nil
	}
	refuse := func(err error) error {
		if err == nil || fs.IsUploadAdmissionError(err) {
			return err
		}
		return &fs.UploadAdmissionError{Err: err}
	}
	if source == nil {
		return refuse(errAdmissionUnresolved)
	}
	if _, durable := admissionStore(ctx); durable {
		intent, ok := admissionIntent(ctx)
		if !ok || intent.Source == nil {
			return refuse(errAdmissionUnresolved)
		}
		_, err := f.CheckUploadAdmission(ctx, intent.Source, intent.DestinationRemote)
		return refuse(err)
	}
	scope, err := admissionScopeForContext(ctx)
	if err != nil || scope == nil {
		return refuse(err)
	}
	target := canonicalAdmissionPath(f.root, destinationRemote)
	remote, sourceID := f.admissionRemoteIdentity(), admissionSourceIdentity(source)
	sourceRoot := canonicalAdmissionPath(source.Root(), "")
	commandAdmissions.Lock()
	if scope.closed {
		commandAdmissions.Unlock()
		return refuse(errAdmissionUnresolved)
	}
	var affected []*uploadAdmission
	for entry := range scope.live {
		identity := entry.identity
		if identity.remote != remote || identity.source != sourceID {
			continue
		}
		if identity.requestedTarget != target && entry.effectiveTarget != target &&
			!(subtree && (admissionPathContains(target, identity.requestedTarget) || admissionPathContains(target, entry.effectiveTarget))) {
			continue
		}
		if exact != nil && identity.sourcePath != canonicalAdmissionPath(source.Root(), *exact) {
			continue
		}
		if !admissionPathContains(sourceRoot, identity.sourcePath) {
			continue
		}
		affected = append(affected, entry)
	}
	commandAdmissions.Unlock()
	for _, entry := range affected {
		if exact == nil {
			owner, ok := source.(fs.Fs)
			if !ok {
				return refuse(errAdmissionUnresolved)
			}
			sourceRemote := strings.TrimPrefix(strings.TrimPrefix(entry.identity.sourcePath, sourceRoot), "/")
			current, err := owner.NewObject(context.WithValue(ctx, admissionSourceReadKey{}, true), sourceRemote)
			if errors.Is(err, fs.ErrorObjectNotFound) && !fs.IsUploadAdmissionError(err) {
				continue
			}
			if err != nil {
				return refuse(err)
			}
			if !filter.GetConfig(ctx).IncludeObject(ctx, current) {
				continue
			}
		}
		if _, err := f.reconcileAdmissionEntry(ctx, entry); err != nil {
			return refuse(entry.held(ctx, err))
		}
	}
	return nil
}

func (f *Fs) verifyAdmissionCopy(ctx context.Context, source, result fs.Object) error {
	if source == nil || result == nil {
		return errAdmissionUnresolved
	}
	current := source
	if owner, ok := source.Fs().(fs.Fs); ok {
		fresh, err := owner.NewObject(ctx, source.Remote())
		if err != nil {
			return err
		}
		if fresh.Size() != source.Size() || !fresh.ModTime(ctx).Equal(source.ModTime(ctx)) {
			return errAdmissionConflict
		}
		current = fresh
	}
	digest := func(object fs.Object) ([32]byte, int64, error) {
		in, err := object.Open(ctx)
		if err != nil {
			return [32]byte{}, 0, err
		}
		hash := sha256.New()
		size, readErr := io.Copy(hash, readers.NewContextReader(ctx, in))
		closeErr := in.Close()
		var sum [32]byte
		copy(sum[:], hash.Sum(nil))
		return sum, size, errors.Join(readErr, closeErr, context.Cause(ctx))
	}
	sourceSum, sourceSize, err := digest(current)
	if err != nil {
		return err
	}
	resultSum, resultSize, err := digest(result)
	if err != nil {
		return err
	}
	if sourceSum != resultSum || sourceSize != resultSize ||
		(current.Size() >= 0 && sourceSize != current.Size()) || resultSize != result.Size() {
		return errAdmissionConflict
	}
	// Re-resolve after reading: a historical copy response is not current access.
	authorized, err := f.NewObject(ctx, result.Remote())
	if err != nil {
		return err
	}
	actual, ok := authorized.(*Object)
	original, originalOK := result.(*Object)
	if !ok || !originalOK || actual.id != original.id {
		return errAdmissionUnresolved
	}
	if owner, ok := source.Fs().(fs.Fs); ok {
		after, err := owner.NewObject(ctx, source.Remote())
		if err != nil {
			return err
		}
		if after.Size() != current.Size() || !after.ModTime(ctx).Equal(current.ModTime(ctx)) {
			return errAdmissionConflict
		}
	}
	return context.Cause(ctx)
}
