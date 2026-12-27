package vfscache

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/file"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
)

// A store is bound to the captured generation, never to the next user write.
type itemAdmissionStore struct {
	item       *Item
	generation string
}

func (item *Item) admissionStore() fs.UploadAdmissionStore {
	item.mu.Lock()
	defer item.mu.Unlock()
	return &itemAdmissionStore{item: item, generation: item.info.UploadGeneration}
}

func (store *itemAdmissionStore) load(ctx context.Context) (fs.UploadAdmissionState, error) {
	item := store.item
	if err := ctx.Err(); err != nil {
		return fs.UploadAdmissionState{}, err
	}
	if item.admissionErr != nil {
		return fs.UploadAdmissionState{}, item.admissionErr
	}
	if item.admissionChanging || store.generation == "" || item.info.UploadGeneration != store.generation {
		return fs.UploadAdmissionState{}, errors.New("vfs cache: unavailable or stale upload generation")
	}
	var state fs.UploadAdmissionState
	decoder := json.NewDecoder(bytes.NewReader(item.info.UploadAdmission))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return state, fmt.Errorf("vfs cache: invalid upload admission: %w", err)
	}
	if state.Generation != store.generation {
		return state, errors.New("vfs cache: upload admission generation mismatch")
	}
	return state, nil
}

func (store *itemAdmissionStore) LoadUploadAdmission(ctx context.Context) (fs.UploadAdmissionState, error) {
	store.item.mu.Lock()
	defer store.item.mu.Unlock()
	state, err := store.load(ctx)
	if err != nil {
		return state, err
	}
	// A prior dirty-marker save may have failed; no remote send may bypass it.
	if store.item.admissionUnsaved {
		return state, store.item._save()
	}
	return state, nil
}

func (store *itemAdmissionStore) StoreUploadAdmission(ctx context.Context, state fs.UploadAdmissionState) error {
	item := store.item
	item.mu.Lock()
	defer item.mu.Unlock()
	previous, err := store.load(ctx)
	if err != nil {
		return err
	}
	restart := !item.guardActive && state.Ended != "" && state.Ended == cmp.Or(previous.UploadID, previous.RequestKey) &&
		state.RequestKey != "" && state.UploadID == ""
	if state.Generation != previous.Generation ||
		(previous.RequestKey != "" && (previous.RequestKey != state.RequestKey && !restart ||
			previous.IntentFingerprint != state.IntentFingerprint || string(previous.Request) != string(state.Request) ||
			previous.PartSize != state.PartSize && !restart)) ||
		(previous.UploadID != "" && previous.UploadID != state.UploadID && !restart) {
		return errors.New("vfs cache: conflicting upload admission")
	}
	body, err := json.Marshal(state)
	if err != nil {
		return err
	}
	old := item.info.UploadAdmission
	item.info.UploadAdmission = body
	if err = item._save(); err != nil {
		item.info.UploadAdmission = old
	} else if state.RequestKey != "" {
		item.admissionFrozen = true
	}
	return err
}

func (item *Item) _newUploadGeneration() {
	item.info.UploadGeneration = uuid.NewString()
	body, _ := json.Marshal(fs.UploadAdmissionState{Generation: item.info.UploadGeneration})
	item.info.UploadAdmission = body
	item.admissionErr = nil
	item.admissionFrozen = false
}

// errAdmissionRenewed makes _store send the file again.
var errAdmissionRenewed = errors.New("vfs cache: a new upload of the file begins")

// _renewAdmission replaces an admission that no attempt can go on with, so that it
// does not hold the file for ever. Its upload ends first, so that it does not store
// the older data later.
//
// Call with the lock held. It unlocks.
func (item *Item) _renewAdmission(ctx context.Context) error {
	ender, ok := item.c.fremote.(fs.UploadAdmissionEnder)
	if !ok {
		return fs.ErrUploadAdmissionOutdated
	}
	name, generation := item.name, item.info.UploadGeneration
	var o fs.Object
	var endErr, err error
	unlockMutexForCall(&item.mu, func() {
		if endErr = ender.EndUploadAdmission(ctx, name); endErr == nil || writeback.IsConflict(endErr) {
			o, err = item.c.fremote.NewObject(ctx, name)
		}
	})
	if endErr != nil && !writeback.IsConflict(endErr) {
		return fmt.Errorf("vfs cache: failed to end the upload of an older version of this file: %w", endErr)
	} else if err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
		return fmt.Errorf("vfs cache: failed to compare with the remote version: %w", err)
	} else if item.name != name || item.admissionChanging || item.info.UploadGeneration != generation {
		return errors.New("vfs cache: file was changed or renamed meanwhile")
	}
	item._newUploadGeneration()
	if err == nil {
		// That upload was stored, so o came later whatever its time is, unless it is
		// the version that the file was made from.
		item.info.Conflict = item.info.Conflict || endErr != nil &&
			(item.info.Fingerprint == "" || !sameVersion(item.info.Fingerprint, fs.Fingerprint(ctx, o, item.c.opt.FastFingerprint)))
		item._checkNewer(o, true)
	}
	if !item.info.Conflict {
		fs.Logf(name, "vfs cache: %v, so all of it is sent in a new one", fs.ErrUploadAdmissionOutdated)
	}
	return item._save()
}

// _loadGuard restores the durable guarded journal and any interrupted local
// mutation. Old, malformed or path-only proof stays held, never runnable.
//
// Called once during construction before the item is published.
func (item *Item) _loadGuard() {
	if item.info.GuardHold != "" {
		item.guardHeld = item.info.GuardHold
	}
	if item.info.MutationMarker != "" {
		item.mutationUncertain = true
		if item.guardHeld == "" {
			item.guardHeld = "vfs cache: uncertain local mutation"
		}
		// The saved ranges describe the bytes before the interrupted write.
		// They are not proof for the bytes now on disk.
		item.info.Rs = nil
	}
	if len(item.info.UploadGuard) != 0 {
		var journal fs.GuardedWriteJournal
		decoder := json.NewDecoder(bytes.NewReader(item.info.UploadGuard))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&journal); err != nil || journal.Version != fs.GuardedWriteJournalVersion {
			if item.guardHeld == "" {
				item.guardHeld = "vfs cache: unreadable guarded journal"
			}
		} else {
			item.guardJournal = &journal
			if journal.Reason != "" && item.guardHeld == "" {
				item.guardHeld = journal.Reason
			}
			if journal.Generation != item.info.UploadGeneration && item.guardHeld == "" {
				item.guardHeld = "vfs cache: guarded journal generation mismatch"
			}
		}
	} else if item.info.Dirty && item.guardHeld == "" {
		item.guardHeld = "vfs cache: missing guarded journal"
	}
	if item.guardHeld != "" {
		item.info.GuardHold = item.guardHeld
		if item.guardJournal != nil {
			item.guardJournal.Reason = item.guardHeld
		}
	}
}

// guardHeldReason returns the guard hold reason, if any.
func (item *Item) guardHeldReason() string {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.guardHeld
}

// HeldReason returns the sticky non-runnable reason, if any.
func (item *Item) HeldReason() string {
	item.mu.Lock()
	reason, id := item.guardHeld, item.writeBackID
	item.mu.Unlock()
	if reason == "" && id != 0 {
		// A write-back hold, such as repeated upload conflicts, lives in the queue.
		reason = item.c.writeback.Held(id)
	}
	return reason
}

// _holdLocked records a definitive hold and returns a queue disposition
// which can never fall into generic retry or success.
//
// Call with item.mu held.
func (item *Item) _holdLocked(reason string) error {
	if reason == "" {
		reason = "vfs cache: guarded write is held"
	}
	item.guardHeld = reason
	item.info.GuardHold = reason
	if item.guardJournal != nil {
		item.guardJournal.Reason = reason
		_ = item._saveGuardLocked()
	}
	if err := item._save(); err != nil {
		fs.Errorf(item.name, "vfs cache: failed to persist held reason: %v", err)
	}
	return &writeback.HeldError{Reason: reason}
}

// _saveGuardLocked serialises the guarded journal into the persisted info.
//
// Call with item.mu held.
func (item *Item) _saveGuardLocked() error {
	if item.guardJournal == nil {
		return nil
	}
	body, err := json.Marshal(item.guardJournal)
	if err != nil {
		return err
	}
	item.info.UploadGuard = body
	return nil
}

// _admissionStateLocked decodes the current B2 admission for the journal.
//
// Call with item.mu held.
func (item *Item) _admissionStateLocked() (fs.UploadAdmissionState, bool) {
	var state fs.UploadAdmissionState
	if len(item.info.UploadAdmission) == 0 {
		return state, false
	}
	if err := json.Unmarshal(item.info.UploadAdmission, &state); err != nil || state.Generation != item.info.UploadGeneration {
		return state, false
	}
	return state, true
}

// _beginMutation durably pins the destination and marker before any local byte
// changes. It verifies the complete original plaintext for a partial edit of an
// authoritative file. Call with item.mu held; item.mu may be released during
// backend calls, which the mutation gate protects across all handles.
func (item *Item) _beginMutation(ctx context.Context, preserveOriginal bool) (began bool, err error) {
	if item.stale {
		return false, errStale // the bytes would be lost without a word
	}
	if err := item._putBack(); err != nil {
		return false, err
	}
	if !item.guardActive {
		return item._beginWrite()
	}
	if item.mutationUncertain || item.guardHeld != "" {
		return false, &writeback.HeldError{Reason: item.guardHeld}
	}
	guard := item.c.fremote.(fs.GuardedWriteFs)
	generation := item.info.UploadGeneration
	var intent fs.GuardedWriteIntent
	if item.guardJournal != nil && item.guardJournal.Generation == generation {
		intent = item.guardJournal.Intent
	} else {
		item.mu.Unlock()
		captured, captureErr := guard.CaptureWriteDestination(ctx, item.name)
		item.mu.Lock()
		if captureErr != nil {
			return false, captureErr
		}
		intent = captured
	}
	if preserveOriginal && !item.info.Dirty {
		switch intent.Baseline.Kind {
		case fs.GuardedBaselineAbsent:
		case fs.GuardedBaselineVersion:
			if intent.Baseline.Hash == nil || intent.Baseline.Hash.Algorithm != "blake3" {
				return false, fs.ErrGuardedProofUnavailable
			}
			size, sizeErr := item._getSize()
			if sizeErr != nil {
				return false, sizeErr
			}
			if size != intent.Baseline.Size {
				return false, fs.ErrGuardedConflict
			}
			if err := item._ensure(0, size); err != nil {
				return false, err
			}
			item.mu.Unlock()
			_, verifyErr := guard.VerifyGuardedOriginal(ctx, intent, io.NewSectionReader(item.fd, 0, size), size)
			item.mu.Lock()
			if verifyErr != nil {
				return false, verifyErr
			}
		default:
			return false, fs.ErrGuardedProofUnavailable
		}
	}
	began, err = item._beginWrite()
	if err != nil {
		return false, err
	}
	journal := &fs.GuardedWriteJournal{
		Version: fs.GuardedWriteJournalVersion, Intent: intent, Generation: item.info.UploadGeneration,
	}
	if state, ok := item._admissionStateLocked(); ok {
		journal.AdmissionKey, journal.SessionID = state.RequestKey, state.UploadID
	}
	item.guardJournal = journal
	marker := item.info.UploadGeneration
	if marker == "" {
		marker = mutationMarkerPending
	}
	item.info.MutationMarker = marker
	oldGuard := item.info.UploadGuard
	saveErr := item._saveGuardLocked()
	if saveErr == nil {
		saveErr = item._save()
	}
	if saveErr != nil {
		item.info.UploadGuard, item.info.MutationMarker = oldGuard, ""
		item.guardJournal = nil
		if began {
			item.info.Dirty = item.writeWasDirty
			item.admissionChanging = false
			item.cond.Broadcast()
		}
		return false, fmt.Errorf("vfs cache: failed to persist local mutation marker: %w", saveErr)
	}
	return began, nil
}

// mutationMarkerPending marks a first mutation whose upload generation is
// created only when the changed bytes are durably synced.
const mutationMarkerPending = "pending"

// GuardedReceiptProof returns the durable, read-only proof for one unresolved
// guarded generation. It is only valid when the local bytes and digest survived.
func (item *Item) GuardedReceiptProof() (fs.GuardedReceiptProof, bool) {
	item.mu.Lock()
	defer item.mu.Unlock()
	if !item.guardActive || item.guardJournal == nil || item.mutationUncertain ||
		item.info.MutationMarker != "" || item.guardJournal.Receipt != nil ||
		item.guardJournal.PlainHash == nil || item.guardJournal.PlainSize < 0 {
		return fs.GuardedReceiptProof{}, false
	}
	journal := *item.guardJournal
	if journal.AdmissionKey == "" || journal.SessionID == "" {
		// The journal is the durable attempt. The admission state is only a
		// fallback for a save that never completed.
		if state, ok := item._admissionStateLocked(); ok {
			if journal.AdmissionKey == "" {
				journal.AdmissionKey = state.RequestKey
			}
			if journal.SessionID == "" {
				journal.SessionID = state.UploadID
			}
		}
	}
	if journal.AdmissionKey == "" || journal.SessionID == "" {
		return fs.GuardedReceiptProof{}, false
	}
	return fs.GuardedReceiptProof{
		Service: journal.Intent.Service, PartOrigin: journal.Intent.PartOrigin, Owner: journal.Intent.Owner,
		MountRoot: journal.Intent.MountRoot, RecoveryIncarnation: journal.Intent.RecoveryIncarnation,
		AdmissionKey: journal.AdmissionKey, SessionID: journal.SessionID,
		LocalGeneration: journal.Generation, Size: journal.PlainSize, Hash: *journal.PlainHash,
	}, true
}

// guardedLocalProof hashes the complete local plaintext. An existing version
// was verified in _beginMutation before the first byte changed, and the server
// enforces its id and generation at create, so the edited bytes are never
// compared with the original. The cache item must be unlocked by the caller.
func (item *Item) guardedLocalProof(ctx context.Context, guard fs.GuardedWriteFs, cacheObj fs.Object, intent fs.GuardedWriteIntent, size int64) (fs.ContentHash, error) {
	hasher, ok := guard.(fs.GuardedPlaintextHasher)
	if intent.Baseline.Kind == fs.GuardedBaselineVersion && !ok {
		return fs.ContentHash{}, fs.ErrGuardedProofUnavailable
	}
	in, err := cacheObj.Open(ctx)
	if err != nil {
		return fs.ContentHash{}, fmt.Errorf("vfs cache: failed to open guarded source: %w", err)
	}
	var hash fs.ContentHash
	var verifyErr error
	if intent.Baseline.Kind == fs.GuardedBaselineVersion {
		hash, verifyErr = hasher.HashGuardedPlaintext(ctx, in, size)
	} else {
		hash, verifyErr = guard.VerifyGuardedOriginal(ctx, intent, in, size)
	}
	return hash, errors.Join(verifyErr, in.Close())
}

// guardedNamespaceEpoch snapshots the receipt-installation fence, or zero when
// the backend publishes no namespace epoch.
func guardedNamespaceEpoch(f fs.Fs) uint64 {
	if ns, ok := f.(fs.GuardedNamespaceFs); ok {
		return ns.GuardedNamespaceEpoch()
	}
	return 0
}

// _proveGuardedBytes re-hashes the complete local plaintext against the digest
// captured before the send. Bytes that cannot be proven never reconcile.
//
// Call with item.mu held.
func (item *Item) _proveGuardedBytes(ctx context.Context, journal *fs.GuardedWriteJournal) error {
	if journal.PlainHash == nil || journal.PlainSize < 0 {
		return fs.ErrGuardedProofUnavailable
	}
	hasher, ok := item.c.fremote.(fs.GuardedPlaintextHasher)
	if !ok {
		return fs.ErrGuardedUnsupported
	}
	in, err := file.Open(item.c.toOSPath(item.name)) // No locking in Cache
	if err != nil {
		return err
	}
	hash, hashErr := hasher.HashGuardedPlaintext(ctx, in, journal.PlainSize)
	closeErr := in.Close()
	if hashErr != nil || closeErr != nil {
		return errors.Join(hashErr, closeErr)
	}
	if hash.Algorithm != journal.PlainHash.Algorithm ||
		!strings.EqualFold(hash.Value, journal.PlainHash.Value) {
		return fs.ErrGuardedConflict
	}
	return nil
}

// errGuardNamespaceMoved reports that a namespace invalidation crossed an
// attempt before its publication fence, so the attempt proved nothing durable.
var errGuardNamespaceMoved = errors.New("vfs cache: guarded namespace moved during reconciliation")

// guardReverifyAttempts bounds the re-reads of a result whose fence moved, as
// postUploadLookupAttempts bounds them in the backend.
const guardReverifyAttempts = 3

// _fenceGuardLocked lets an installation cross a moved namespace fence only
// when the frozen intent still holds: its parent resolves to the directory of
// item.name and that name holds resultID. A real mismatch holds; lookups which
// never settle return the retryable errGuardNamespaceMoved. On success *epoch
// is the fence the proof was taken in.
//
// Call with item.mu held; it is released during backend calls.
func (item *Item) _fenceGuardLocked(ctx context.Context, intent fs.GuardedWriteIntent, resultID string, epoch *uint64) error {
	for range guardReverifyAttempts {
		mark := guardedNamespaceEpoch(item.c.fremote)
		if mark == *epoch {
			return nil
		}
		resolver, ok := item.c.fremote.(fs.GuardedAliasResolver)
		if !ok {
			return item._holdLocked("vfs cache: guarded alias cannot be resolved")
		}
		name := item.name
		var obj fs.Object
		item.mu.Unlock()
		alias, err := resolver.ResolveGuardedAlias(ctx, intent)
		if err == nil && alias == name {
			obj, err = item.c.fremote.NewObject(ctx, alias)
		}
		item.mu.Lock()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if errors.Is(err, dircache.ErrNamespaceChanged) {
			continue
		}
		if alias != name {
			// Only a definitive parent answer holds; a transient one is retried.
			if err != nil && !guardedDefinitive(err) {
				return err
			}
			return item._holdLocked(guardedMismatchReason(err, "vfs cache: guarded parent resolves elsewhere"))
		}
		if err != nil && !errors.Is(err, fs.ErrorObjectNotFound) && !errors.Is(err, fs.ErrorIsDir) {
			return err
		}
		if current, ok := obj.(fs.IDer); err != nil || !ok || current.ID() != resultID {
			return item._holdLocked("vfs cache: guarded name does not hold the result")
		}
		*epoch = mark
		return nil
	}
	return errGuardNamespaceMoved
}

// guardedDefinitive reports whether a destination lookup failed with a
// definitive answer, which holds, rather than a transient one, which retries.
func guardedDefinitive(err error) bool {
	return errors.Is(err, fs.ErrGuardedConflict) || errors.Is(err, fs.ErrorObjectNotFound) ||
		errors.Is(err, fs.ErrorDirNotFound)
}

// guardedMismatchReason returns the hold reason a backend names for a
// mismatch, or fallback.
func guardedMismatchReason(err error, fallback string) string {
	var named interface{ GuardedHoldReason() string }
	if errors.As(err, &named) {
		return "vfs cache: " + named.GuardedHoldReason()
	}
	return fallback
}

// reconcileGuard resolves one reloaded guarded generation without a new attempt.
// It adopts a durable receipt, or the exact read-only result, and re-homes the
// local alias onto the authoritative destination. It returns true only when the
// generation became clean. Only a definitive mismatch persists a hold; any
// other outcome is returned for the caller to retry.
//
// A restart can replay the invalidation for the very move its receipt already
// records. Nothing turns clean before an attempt's fence, so a fresh attempt
// under the new epoch is safe.
func (item *Item) reconcileGuard(ctx context.Context) (bool, error) {
	const attempts = 5
	var err error
	for range attempts {
		var adopted bool
		adopted, err = item.reconcileGuardAttempt(ctx)
		if !errors.Is(err, errGuardNamespaceMoved) || ctx.Err() != nil {
			return adopted, err
		}
	}
	return false, err
}

// reconcileUnsettledReason classifies why reconciliation did not settle
// without carrying the cause's text into the reason.
func reconcileUnsettledReason(cause error) string {
	class := "transient error"
	switch {
	case cause == nil:
		class = "no outcome"
	case errors.Is(cause, errGuardNamespaceMoved):
		class = "namespace moved"
	}
	return "vfs cache: reconcile did not settle: " + class
}

// _holdTransientLocked keeps a dirty guarded generation which reconciliation
// left neither adopted nor durably held visible and non-runnable. The hold is
// memory only, so a server outage never needs a manual release; it reports
// whether the caller must reconcile again. Call with item.mu held.
func (item *Item) _holdTransientLocked(cause error) bool {
	if !item.guardActive || !item.info.Dirty || item.info.GuardHold != "" {
		return false
	}
	item.guardHeld = reconcileUnsettledReason(cause)
	return true
}

// errGuardNeverAttempted reports a generation which provably sent nothing, so
// it is queued for write-back instead of reconciled or held.
var errGuardNeverAttempted = errors.New("vfs cache: guarded generation was never attempted")

// _neverAttemptedLocked reports whether the durable journal proves that this
// generation sent nothing: _store persists PlainHash before any send and the
// admission store records a request before any session. Any ambiguity falls
// back to reconciliation. Call with item.mu held.
func (item *Item) _neverAttemptedLocked() bool {
	journal := item.guardJournal
	if item.mutationUncertain || item.guardHeld != "" || item.info.GuardHold != "" || item.info.MutationMarker != "" ||
		journal == nil || journal.Generation != item.info.UploadGeneration ||
		journal.AdmissionKey != "" || journal.SessionID != "" ||
		journal.PublicationOutcome() != fs.GuardedPublicationAbsent || journal.PlainHash != nil || journal.PlainSize != 0 {
		return false
	}
	state, ok := item._admissionStateLocked()
	return ok && state.RequestKey == "" && state.IntentFingerprint == "" && len(state.Request) == 0 && state.UploadID == ""
}

// ErrRenameRolledBack reports a file rename of a pending guarded file which
// was refused before any name changed, because its new destination could not
// be captured.
var ErrRenameRolledBack = errors.New("vfs cache: rename rolled back")

// RenameCapture is the write destination captured at the new name of a
// pending guarded new file before a file rename changes any name.
type RenameCapture struct {
	generation string
	intent     fs.GuardedWriteIntent
}

// _renameCapturableLocked reports whether a file rename may re-capture the
// destination: only a dirty guarded new file (absent baseline) which provably
// sent nothing. A version baseline keeps its pinned version, so its renamed
// generation is held. Call with item.mu held.
func (item *Item) _renameCapturableLocked() bool {
	return item.guardActive && item.info.Dirty && item._neverAttemptedLocked() &&
		item.guardJournal.Intent.Baseline.Kind == fs.GuardedBaselineAbsent && item.guardJournal.Intent.Baseline.FileID == ""
}

// captureRename captures the destination at newName for a pending new file.
// It returns nil, nil when the rename does not re-capture.
func (item *Item) captureRename(newName string) (*RenameCapture, error) {
	item.mu.Lock()
	if !item._renameCapturableLocked() {
		item.mu.Unlock()
		return nil, nil
	}
	generation := item.info.UploadGeneration
	item.mu.Unlock()
	intent, err := item.c.fremote.(fs.GuardedWriteFs).CaptureWriteDestination(item.c.ctx, newName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRenameRolledBack, err)
	}
	return &RenameCapture{generation: generation, intent: intent}, nil
}

// reconcileGuardAttempt performs one read-only receipt proof and alias
// placement fenced by the namespace epoch it started in.
func (item *Item) reconcileGuardAttempt(ctx context.Context) (bool, error) {
	item.mu.Lock()
	if !item.guardActive || !item.info.Dirty {
		item.mu.Unlock()
		return false, nil
	}
	if item._neverAttemptedLocked() {
		item.mu.Unlock()
		return false, errGuardNeverAttempted
	}
	journal := item.guardJournal
	generation := item.info.UploadGeneration
	uncertain := item.mutationUncertain
	item.mu.Unlock()

	if uncertain || journal == nil || journal.Generation != generation {
		item.mu.Lock()
		defer item.mu.Unlock()
		if item.info.GuardHold != "" {
			return false, &writeback.HeldError{Reason: item.info.GuardHold}
		}
		return false, item._holdLocked("vfs cache: uncertain guarded generation")
	}

	item.mu.Lock()
	proofErr := item._proveGuardedBytes(ctx, journal)
	if proofErr != nil {
		if errors.Is(proofErr, fs.ErrGuardedConflict) || errors.Is(proofErr, fs.ErrGuardedProofUnavailable) ||
			errors.Is(proofErr, fs.ErrGuardedUnsupported) {
			heldErr := item._holdLocked("vfs cache: local guarded bytes are not proven")
			item.mu.Unlock()
			return false, heldErr
		}
		item.mu.Unlock()
		return false, proofErr
	}
	epoch := guardedNamespaceEpoch(item.c.fremote)
	item.mu.Unlock()

	resolver, ok := item.c.fremote.(fs.GuardedAliasResolver)
	if !ok {
		item.mu.Lock()
		defer item.mu.Unlock()
		return false, item._holdLocked("vfs cache: guarded alias cannot be resolved")
	}
	alias, err := resolver.ResolveGuardedAlias(ctx, journal.Intent)
	if err != nil {
		if !guardedDefinitive(err) {
			return false, err
		}
		item.mu.Lock()
		defer item.mu.Unlock()
		return false, item._holdLocked(guardedMismatchReason(err, "vfs cache: guarded destination is not current"))
	}

	var receipt fs.GuardedCommit
	var object fs.Object
	if journal.Receipt != nil {
		receipt = *journal.Receipt
		if receipt.Generation != generation || receipt.Size != journal.PlainSize ||
			journal.PlainHash == nil || receipt.Hash.Algorithm != journal.PlainHash.Algorithm ||
			!strings.EqualFold(receipt.Hash.Value, journal.PlainHash.Value) {
			item.mu.Lock()
			defer item.mu.Unlock()
			return false, item._holdLocked("vfs cache: durable receipt does not match the local proof")
		}
		object, err = item.c.fremote.NewObject(ctx, alias)
		if err != nil {
			if !guardedDefinitive(err) {
				return false, err
			}
			item.mu.Lock()
			defer item.mu.Unlock()
			return false, item._holdLocked("vfs cache: guarded result is not readable")
		}
	} else {
		reconciler, ok := item.c.fremote.(fs.GuardedReceiptFs)
		if !ok {
			item.mu.Lock()
			defer item.mu.Unlock()
			return false, item._holdLocked("vfs cache: guarded receipt cannot be reconciled")
		}
		proof, ok := item.GuardedReceiptProof()
		if !ok {
			item.mu.Lock()
			defer item.mu.Unlock()
			if item.info.GuardHold != "" {
				return false, &writeback.HeldError{Reason: item.info.GuardHold}
			}
			return false, item._holdLocked("vfs cache: guarded attempt is not proven")
		}
		proof.NamespaceEpoch = epoch
		result, reconcileErr := reconciler.ReconcileGuardedReceipt(ctx, proof)
		if errors.Is(reconcileErr, dircache.ErrNamespaceChanged) {
			return false, errGuardNamespaceMoved
		}
		if reconcileErr != nil {
			if !guardedDefinitive(reconcileErr) && !errors.Is(reconcileErr, fs.ErrGuardedProofUnavailable) &&
				!errors.Is(reconcileErr, fs.ErrGuardedUnsupported) {
				return false, reconcileErr
			}
			item.mu.Lock()
			defer item.mu.Unlock()
			return false, item._holdLocked(guardedMismatchReason(reconcileErr, "vfs cache: guarded result could not be reconciled"))
		}
		if result.ResultID == "" || result.Size != journal.PlainSize ||
			result.Hash.Algorithm != journal.PlainHash.Algorithm ||
			!strings.EqualFold(result.Hash.Value, journal.PlainHash.Value) ||
			(result.NamespaceEpoch != 0 && result.NamespaceEpoch != epoch) {
			item.mu.Lock()
			defer item.mu.Unlock()
			return false, item._holdLocked("vfs cache: reconciled result does not match the local proof")
		}
		object = result.Object
		receipt = fs.GuardedCommit{
			AdmissionKey: journal.AdmissionKey, SessionID: journal.SessionID, Generation: generation,
			ResultID: result.ResultID, ResultGeneration: result.Generation,
			ParentSegments: append([]string(nil), result.ParentSegments...), LocationKnown: result.LocationKnown,
			NamespaceEpoch: epoch, Size: result.Size, Hash: result.Hash,
		}
	}

	// Persist the exact receipt before the alias is reserved and before the
	// generation may turn clean.
	if err := ctx.Err(); err != nil {
		// Shutdown writes nothing, not even an adopted receipt.
		return false, err
	}
	item.mu.Lock()
	if item.info.UploadGeneration != generation {
		item.mu.Unlock()
		return false, &writeback.HeldError{Reason: "vfs cache: guarded generation changed during reconciliation"}
	}
	journal.Receipt = &receipt
	journal.Reason = ""
	if saveErr := item._saveGuardLocked(); saveErr != nil {
		item.mu.Unlock()
		return false, &writeback.HeldError{Reason: "vfs cache: reconciled receipt save failed"}
	}
	if saveErr := item._save(); saveErr != nil {
		item.mu.Unlock()
		return false, &writeback.HeldError{Reason: "vfs cache: reconciled receipt save failed"}
	}
	item.mu.Unlock()

	if err := item.c.AdoptAlias(item, alias); err != nil {
		item.mu.Lock()
		defer item.mu.Unlock()
		return false, item._holdLocked("vfs cache: guarded alias is occupied")
	}

	item.mu.Lock()
	defer item.mu.Unlock()
	if err := item._fenceGuardLocked(ctx, journal.Intent, receipt.ResultID, &epoch); err != nil {
		return false, err
	}
	item.o = object
	// No fingerprint yet: the adopted local bytes stay authoritative until a
	// real listing binds this item to its object. A nil-object open must not
	// treat the proven result as a deleted remote.
	item.guardHeld = ""
	item.info.GuardHold = ""
	item.info.MutationMarker = ""
	item.info.Dirty = false
	if err := item._save(); err != nil {
		item.info.Dirty = true
		return false, item._holdLocked("vfs cache: reconciled clean metadata save failed")
	}
	return true, nil
}

// _syncGuardAttemptLocked copies the B2 admission identity into the durable
// journal so a restart can prove this exact attempt read-only. Call with
// item.mu held.
func (item *Item) _syncGuardAttemptLocked() {
	if !item.guardActive || item.guardJournal == nil {
		return
	}
	state, ok := item._admissionStateLocked()
	if !ok {
		return
	}
	if item.guardJournal.AdmissionKey == state.RequestKey && item.guardJournal.SessionID == state.UploadID {
		return
	}
	item.guardJournal.AdmissionKey, item.guardJournal.SessionID = state.RequestKey, state.UploadID
	if err := item._saveGuardLocked(); err != nil {
		fs.Errorf(item.name, "vfs cache: failed to persist guarded attempt: %v", err)
		return
	}
	if err := item._save(); err != nil {
		fs.Errorf(item.name, "vfs cache: failed to persist guarded attempt: %v", err)
	}
}

// guardedHoldReason maps a typed guard refusal to one stable durable reason.
func guardedHoldReason(err error) string {
	switch {
	case errors.Is(err, fs.ErrGuardedProofUnavailable):
		return "vfs cache: original content proof is unavailable"
	case errors.Is(err, fs.ErrGuardedHold):
		return "vfs cache: guarded write is held"
	default:
		return guardedMismatchReason(err, "vfs cache: guarded destination conflict")
	}
}

// _recordGuardedReceipt persists the exact completed result and path before any
// clean transition. Call with item.mu held.
func (item *Item) _recordGuardedReceipt(o fs.Object, generation string) error {
	published, ok := o.(fs.GuardedPublishedObject)
	if !ok {
		return item._holdLocked("vfs cache: guarded completion has no exact result")
	}
	result, ok := published.GuardedWriteResult()
	if !ok || result.ResultID == "" {
		return item._holdLocked("vfs cache: guarded completion has no exact result")
	}
	journal := item.guardJournal
	if journal == nil || journal.Generation != generation || journal.PlainHash == nil {
		return item._holdLocked("vfs cache: guarded journal does not match the completed generation")
	}
	if result.Size != journal.PlainSize || result.Hash.Algorithm != journal.PlainHash.Algorithm ||
		!strings.EqualFold(result.Hash.Value, journal.PlainHash.Value) {
		return item._holdLocked("vfs cache: guarded result does not match the local proof")
	}
	journal.Receipt = &fs.GuardedCommit{
		AdmissionKey: journal.AdmissionKey, SessionID: journal.SessionID, Generation: generation,
		ResultID: result.ResultID, ResultGeneration: result.Generation,
		ParentSegments: append([]string(nil), result.ParentSegments...), LocationKnown: result.LocationKnown,
		NamespaceEpoch: result.NamespaceEpoch, Size: result.Size, Hash: result.Hash,
	}
	journal.Reason = ""
	return item._saveGuardLocked()
}

// _beginWrite cancels the old writer before content can change.
// Call with item.mu held; the transition keeps later stores fail-closed.
func (item *Item) _beginWrite() (bool, error) {
	for item.admissionChanging {
		item.cond.Wait()
	}
	if item.modified && item.storeCancel == nil && !item.admissionFrozen {
		if item.admissionUnsaved {
			return false, item._save()
		}
		return false, nil
	}
	item.admissionChanging = true
	done, id := item.storeDone, item.writeBackID
	if item.storeCancel != nil {
		item.storeCancel()
	}
	item.mu.Unlock()
	item.c.writeback.Remove(id)
	if done != nil {
		<-done
	}
	item.mu.Lock()
	item.writeWasDirty = item.info.Dirty
	isNew := item._isNew() // then _finishWrite saves soon enough
	if !item.writeWasDirty {
		item.info.SourceEnd = nil
		item._distrust()
		if err := item._syncData(); err != nil {
			item.admissionChanging = false
			item.cond.Broadcast()
			return false, fmt.Errorf("vfs cache item: failed to sync data: %w", err)
		}
	}
	if item.stale { // replaced on the remote while the lock was free
		item.admissionChanging = false
		item.cond.Broadcast()
		return false, errStale
	}
	if err := item._putBack(); err != nil {
		item.admissionChanging = false
		item.cond.Broadcast()
		return false, err
	}
	item.info.Dirty = true
	item.info.Unclosed = item.info.Unclosed || !item.writeWasDirty && !item.guardActive
	// Retain the old admission until bytes actually change. A crash here must
	// not replay an old clean flag over newly written source bytes.
	if !item.writeWasDirty && !isNew || item.admissionUnsaved {
		if err := item._saveDirty(); err != nil {
			item.info.Dirty = item.writeWasDirty
			item.admissionChanging = false
			item.cond.Broadcast()
			return false, err
		}
	}
	return true, nil
}

func (item *Item) _finishWrite(begin, changed bool) (err error) {
	marker := item.info.MutationMarker
	if changed {
		if begin {
			item._newUploadGeneration()
		}
		wasClosed := !item.info.Unclosed
		item.modified, item.info.Dirty, item.info.Conflict, item.info.Unclosed = true, true, false, true
		item.info.Legacy, item.waited = false, false
		item.info.ModTime = time.Now()
		item.info.ATime, item.info.Changed = item.info.ModTime, item.info.ModTime
		if marker != "" && (marker == item.info.UploadGeneration || marker == mutationMarkerPending || begin) {
			item.info.MutationMarker = ""
			if journal := item.guardJournal; journal != nil {
				journal.Generation = item.info.UploadGeneration
				if begin {
					// The new generation has sent nothing; saved with it in one
					// metadata write, so no restart sees the old attempt's identity.
					journal.AdmissionKey, journal.SessionID, journal.PlainHash, journal.PlainSize, journal.Receipt = "", "", nil, 0, nil
				}
				_ = item._saveGuardLocked()
			}
		}
		// Without a remote version nothing can refill unrecorded ranges, so an
		// unguarded write saves only with a new generation, as upstream.
		if begin || marker != "" || item.guardActive {
			err = item._save()
		} else if item.info.Fingerprint != "" || wasClosed {
			for item.admissionChanging {
				item.cond.Wait() // a rename may have saved the ranges already
			}
			if wasClosed && item._append(appended{Range: item.changed}) != nil {
				err = item._save()
			}
			if err == nil && item.info.Fingerprint != "" {
				err = item._saveRanges()
			}
		}
		if err != nil && marker != "" {
			// The bytes changed but the ranges and generation were not
			// durably synced, so no range on disk is proof any more.
			item.info.MutationMarker = marker
			item.mutationUncertain = true
			item.guardHeld = "vfs cache: local mutation metadata save failed"
			item.info.GuardHold = item.guardHeld
			if item.guardJournal != nil {
				item.guardJournal.Reason = item.guardHeld
				_ = item._saveGuardLocked()
			}
		}
	} else {
		if marker != "" {
			// No byte changed, so the marker can be cleared alone.
			item.info.MutationMarker = ""
			_ = item._saveGuardLocked()
			if saveErr := item._save(); saveErr != nil {
				item.info.MutationMarker = marker
				item.mutationUncertain = true
				item.guardHeld = "vfs cache: local mutation marker clear failed"
				item.info.GuardHold = item.guardHeld
			} else {
				err = saveErr
			}
		} else if begin && !item.writeWasDirty {
			item.info.Dirty, item.info.Unclosed = false, false
			err = item._save()
		}
	}
	if begin {
		item.admissionChanging = false
		item.cond.Broadcast()
	}
	return err
}
