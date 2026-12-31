// Package teldrive implements TelDrive v2 upload sessions.
package teldrive

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"math"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/lib/multipart"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/readers"
	"github.com/rclone/rclone/lib/rest"
	"github.com/zeebo/blake3"
)

type storedPart struct {
	size     int64
	checksum string
}

type uploadInfo struct {
	uploadID        string
	chunkSize       int64
	expectedSize    int64
	totalChunks     int64
	fileName        string
	dir             string
	storedParts     map[int]storedPart
	source          fs.ObjectInfo
	sourceSize      int64
	completed       bool
	completedFileID string
	completedHash   string // published content hash reported by a completed session
	// present is the file at the destination of a session that is missing: the
	// source is compared with it, and nothing is sent.
	present         *api.FileInfo
	admission       *uploadAdmission
	guarded         *guardedIntent
	guardedReceipt  *api.GuardedCompletedReceipt
	guardedResult   *api.GuardedFileEntry
	receiptVerified bool
	sourceTime      time.Time
	blockMu         sync.Mutex
	blockHashes     map[int][]byte
	chunkSizes      map[int]int64
	hashInvalid     bool
	started         time.Time
	differs         sync.Mutex // held while the session ends because of differsErr
	differsErr      error      // the first stored part that differs from the source
}

type objectChunkWriter struct {
	o          *Object
	uploadInfo *uploadInfo
}

func (w *objectChunkWriter) WriteChunk(ctx context.Context, chunkNumber int, reader io.ReadSeeker) (n int64, err error) {
	info := w.uploadInfo
	defer func() {
		if err != nil {
			info.blockMu.Lock()
			info.hashInvalid = true
			info.blockMu.Unlock()
			// The server refuses the other parts once the session has ended.
			info.differs.Lock()
			err = cmp.Or(info.differsErr, err)
			info.differs.Unlock()
		}
	}()
	if info.chunkSize <= 0 || chunkNumber < 0 || int64(chunkNumber) >= math.MaxInt32 || int64(chunkNumber) > math.MaxInt64/info.chunkSize {
		return 0, errors.New("invalid upload chunk number")
	}
	size, err := reader.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	if _, err = reader.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	if size == 0 && chunkNumber == 0 && info.expectedSize <= 0 {
		return 0, nil
	}
	if size <= 0 || size > info.chunkSize {
		return 0, errors.New("invalid upload chunk size")
	}
	if info.expectedSize >= 0 {
		expected, ok := expectedUploadPartSize(info.expectedSize, info.chunkSize, chunkNumber+1)
		if !ok || size != expected {
			return 0, errors.New("upload chunk does not match expected size")
		}
	}
	var blocks []byte
	if stored, ok := info.storedParts[chunkNumber+1]; ok || info.present != nil {
		if info.expectedSize >= 0 {
			if delay, ok := reader.(interface{ DelayAccounting(int) }); ok {
				delay.DelayAccounting(2)
			}
		}
		h := tdhash.New()
		if _, err = io.CopyN(h, reader, size); err != nil {
			return 0, err
		}
		blocks = h.(interface{ BlockHashes() []byte }).BlockHashes()
		if ok && (stored.size != size || !validPartChecksum(stored.checksum) || !strings.EqualFold(stored.checksum, hex.EncodeToString(tdhash.SumBlockHashes(blocks)))) {
			return 0, w.o.storedPartDiffers(ctx, info, chunkNumber+1)
		}
		if info.expectedSize >= 0 {
			var accountErr error
			switch r := reader.(type) {
			case *operations.ReOpen:
				accountErr = r.Account(int(size))
			case *pool.RW:
				accountErr = r.Account(int(size))
			}
			if accountErr != nil {
				return 0, accountErr
			}
		}
	} else {
		if info.completed {
			return 0, errAdmissionUnresolved
		}
		blocks, err = w.o.putUploadPart(ctx, info, chunkNumber+1, reader, size)
		if err != nil {
			return 0, err
		}
	}
	info.addBlockHashes(chunkNumber, int64(chunkNumber)*info.chunkSize, size, blocks)
	return size, nil
}

func (w *objectChunkWriter) Close(ctx context.Context) error {
	if _, err := w.o.completeUpload(ctx, w.uploadInfo); err != nil {
		return err
	}
	return w.o.confirmUpload(ctx, w.uploadInfo)
}

// StoredObject returns the file which Close has stored.
func (w *objectChunkWriter) StoredObject() fs.Object {
	return w.o
}

// confirmUpload finishes the admission of a completed upload. A replayed
// receipt is adopted only while its file is still at this name.
func (o *Object) confirmUpload(ctx context.Context, info *uploadInfo) error {
	if info.completed {
		current, err := o.fs.lookupAcknowledgedUpload(ctx, o.Remote())
		if err == nil {
			if found, ok := current.(*Object); !ok || found.id != info.completedFileID {
				err = errCommittedConflict
			}
		} else if errors.Is(err, fs.ErrorObjectNotFound) {
			err = errCommittedConflict
		}
		if err != nil {
			return err
		}
	}
	info.admission.finish(true)
	return nil
}

func (w *objectChunkWriter) Abort(ctx context.Context) error {
	info := w.uploadInfo
	if info == nil || info.uploadID == "" || info.guarded != nil || info.completed {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), retryAfterCap+30*time.Second)
	defer cancel()
	if info.admission.shared() {
		return nil // another stream can still use the session; the server expires it
	}
	known := false
	if info.admission != nil {
		admitted, err := w.o.fs.reconcileAdmissionEntry(cleanupCtx, info.admission)
		known = !admitted && err == nil
	}
	_, err := w.o.endUploadSession(cleanupCtx, info.uploadID)
	if err == nil && known {
		info.admission.finish(false)
	}
	return err
}

// endUploadSession aborts a session, so that the server deletes its parts.
// ended reports that it has not stored a file and can not do so any more.
func (o *Object) endUploadSession(ctx context.Context, uploadID string) (ended bool, err error) {
	opts := rest.Opts{
		Method:     http.MethodDelete,
		Path:       "/api/v1/uploads/" + url.PathEscape(uploadID),
		NoResponse: true,
	}
	err = o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
		resp, err := o.fs.srv.Call(ctx, &opts)
		if resp != nil && (resp.StatusCode == http.StatusNotFound && errors.Is(err, fs.ErrorObjectNotFound) || resp.StatusCode == http.StatusConflict) {
			return false, nil
		}
		ended = err == nil || sessionHasEnded(err)
		if ended {
			return false, nil
		}
		return shouldRetry(ctx, resp, err)
	})
	return ended, err
}

// restartUpload ends the session of admission, so that its next request begins
// a new one. Only the server can tell that no completion has won meanwhile.
func (o *Object) restartUpload(ctx context.Context, admission *uploadAdmission, uploadID, why string) error {
	ended, err := o.endUploadSession(ctx, uploadID)
	if err == nil && !ended {
		err = errAdmissionUnresolved
	}
	if err != nil {
		return err
	}
	return o.replaceSession(ctx, admission, uploadID, why)
}

// replaceSession makes the next request of admission begin a new session.
func (o *Object) replaceSession(ctx context.Context, admission *uploadAdmission, uploadID, why string) error {
	if err := admission.restart(ctx, uploadID); err != nil {
		return err
	}
	fs.Logf(o.fs, "upload session %s %s: all parts are sent again in a new session", uploadID, why)
	return nil
}

// storedPartDiffers returns the error for a stored part that is not that of the
// source, which has changed since. No attempt can use the session any more, so
// it ends, unless it has stored the old content already, and the next attempt
// begins a new one.
func (o *Object) storedPartDiffers(ctx context.Context, info *uploadInfo, partNo int) error {
	err := fmt.Errorf("stored upload part %d does not match source", partNo)
	if info.admission == nil || info.guarded != nil || info.admission.completing() ||
		info.expectedSize < 0 && info.admission.shared() { // another stream can still use the session
		return err
	}
	info.differs.Lock()
	defer info.differs.Unlock()
	if info.differsErr != nil {
		return info.differsErr
	}
	replace, why := o.restartUpload, "ended because its part %d differs from the source"
	if info.completed {
		replace, why = o.replaceSession, "stored other content, its part %d differs from the source"
	}
	if endErr := replace(ctx, info.admission, info.uploadID, fmt.Sprintf(why, partNo)); endErr != nil {
		info.differsErr = fmt.Errorf("%w, and its session did not end: %w", err, endErr)
	} else {
		info.differsErr = fserrors.RetryError(fmt.Errorf("%w: a new session begins", err))
	}
	return info.differsErr
}

// Values of Fs.partSums. A server with uploads.hashing-enabled off stores a
// checksum only for a part that came with one, and then it checks the part.
const (
	partSumsUnknown int32 = iota
	partSumsServer        // the server does it for each part
	partSumsClient        // rclone sends the checksum with each part
)

const partChecksumHeader = "X-Part-Checksum"

// partUnchecked returns the error for a part which the server stored without a
// checksum. No attempt can use the session any more, so it ends. The next attempt
// sends checksums; sent reports that this one did, which cannot be helped.
func (o *Object) partUnchecked(ctx context.Context, info *uploadInfo, partNo int, sent bool) error {
	err := fmt.Errorf("upload part %d: %w", partNo, errPartUnchecked)
	if sent {
		err = fserrors.FatalError(fmt.Errorf("%w, although rclone sent one", err))
	} else {
		if o.fs.partSums.Swap(partSumsClient) != partSumsClient {
			fs.Infof(o.fs, "the server does not calculate checksums of uploads (uploads.hashing-enabled is off), so rclone sends them")
		}
		err = fserrors.RetryError(err)
	}
	if info.admission == nil || info.guarded != nil || info.admission.completing() ||
		info.expectedSize < 0 && info.admission.shared() { // another stream can still use the session
		return err
	}
	info.differs.Lock()
	defer info.differs.Unlock()
	if info.differsErr != nil {
		return info.differsErr
	}
	info.differsErr = err
	ended, endErr := o.endUploadSession(ctx, info.uploadID)
	if ended {
		endErr = info.admission.restart(ctx, info.uploadID)
	}
	if endErr != nil { // the next attempt ends it
		fs.Debugf(o.fs, "upload session %s did not end: %s", info.uploadID, logCause(endErr))
	}
	return err
}

// prepareUpload selects or creates the session of an upload that sends one part
// after the other.
func (o *Object) prepareUpload(ctx context.Context, remote string, src fs.ObjectInfo) (*uploadInfo, error) {
	return o.prepareStreams(ctx, remote, src, 1)
}

// prepareStreams is prepareUpload for up to streams parts at once.
func (o *Object) prepareStreams(ctx context.Context, remote string, src fs.ObjectInfo, streams int) (info *uploadInfo, err error) {
	requestedRemote := remote
	if intent, ok := admissionIntent(ctx); ok {
		requestedRemote = intent.DestinationRemote
	}
	admission, release, err := o.fs.acquireUploadAdmission(ctx, "upload", src, requestedRemote, remote, [32]byte{})
	if err != nil {
		return nil, err
	}
	defer release()
	defer func() {
		if info != nil {
			info.admission = admission
		}
	}()
	admission.addUser()
	selected := admission.snapshot()
	fresh := !selected.createSent
	if selected.request == nil {
		selected.partSize = o.fs.partSlots.reserve(admission, src.Size(), int64(o.fs.opt.ChunkSize), streams)
	}
	if o.fs.opt.GuardedUpload && admission.wrapped {
		o.fs.noteUnguardedWrapper()
	} else if o.fs.opt.GuardedUpload {
		info, err = o.prepareGuardedUpload(ctx, admission, selected, remote, src)
		return info, admission.destinationChanged(ctx, err, !admission.completing())
	}
	if selected.request == nil {
		// Inspect an existing parent before adoption; create a missing path only
		// when no compatible session can already identify that destination.
		var leaf, directoryID string
		var existingParent bool
		pathErr := o.fs.retryNamespace(ctx, func() (err error) {
			leaf, directoryID, err = o.fs.dirCache.FindPath(ctx, remote, false)
			existingParent = err == nil
			if errors.Is(err, fs.ErrorDirNotFound) {
				leaf, directoryID, err = o.fs.dirCache.FindPath(ctx, remote, true)
				if err == nil && admission.store != nil { // a mount makes each folder at once
					fs.Logf(remote, "the folder %q was not on the remote any more, so it was made again for this file", path.Dir(path.Join(o.fs.root, remote)))
				}
			}
			return err
		})
		if pathErr != nil {
			return nil, pathErr
		}
		request := api.UploadCreateRequest{
			ParentId: requestParentID(directoryID), Name: o.fs.opt.Enc.FromStandardName(leaf),
			Size: selected.source.Size, MimeType: selected.source.MIME, ModTime: selected.source.ModTime,
			Encryption: o.fs.opt.EncryptFiles, ConflictPolicy: "replace", PreferredPartSize: selected.partSize,
		}
		if existingParent && !admission.wrapped {
			resumed, err := o.findResumableUpload(ctx, request, leaf, directoryID, admission)
			if errors.Is(err, errPartUnchecked) {
				err = o.restartUpload(ctx, admission, admission.snapshot().uploadID, "has parts without a checksum")
			}
			if err != nil {
				return nil, err
			}
			if resumed != nil {
				resumed.source, resumed.sourceSize, resumed.sourceTime = src, request.Size, request.ModTime
				fs.Debugf(o.fs, "upload session resumed: session %s, stored parts %d", resumed.uploadID, len(resumed.storedParts))
				return resumed, nil
			}
		}
		if err := admission.FreezeRequest(ctx, request); err != nil {
			return nil, err
		}
		selected = admission.snapshot()
	}
	request := selected.request
	if request == nil {
		return nil, errAdmissionUnresolved
	}
	leaf, directoryID := o.fs.opt.Enc.ToStandardName(request.Name), parentIDOrRoot(request.ParentId)
	if selected.uploadID != "" {
		info, err := o.selectedUploadInfo(ctx, selected.uploadID, *request, leaf, directoryID, admission)
		smaller := int64(0)
		if err == nil {
			smaller = o.fs.partSlots.smallerPart(admission, info)
		}
		if err == nil && smaller == 0 {
			info.source, info.sourceSize, info.sourceTime = src, request.Size, request.ModTime
			fs.Debugf(o.fs, "upload session resumed: session %s, stored parts %d", info.uploadID, len(info.storedParts))
			return info, nil
		}
		switch {
		case smaller != 0:
			why := fmt.Sprintf("has stored no part of %v before rclone was restarted, so they get smaller (%v)", fs.SizeSuffix(info.chunkSize), fs.SizeSuffix(smaller))
			admission.setPartSize(smaller)
			if err := o.restartUpload(ctx, admission, selected.uploadID, why); err != nil {
				return nil, err
			}
		case admission.foreign && errors.Is(err, errSessionMissing):
			return nil, errAdmissionOutdated
		case admission.store != nil && errors.Is(err, errSessionMissing):
			// A command holds the file until it ends; the journal of a mount would
			// hold it for ever.
			info, err := o.presentUpload(ctx, selected.uploadID, *request, leaf, directoryID)
			if err != nil {
				if apiErrorCode(err) == "not_found" {
					err = o.folderGone(remote, err)
				}
				return nil, err
			}
			if info != nil {
				info.source, info.sourceSize, info.sourceTime = src, request.Size, request.ModTime
				return info, nil
			}
			if err := o.replaceSession(ctx, admission, selected.uploadID, "is missing on the server"); err != nil {
				return nil, err
			}
		case sessionHasEnded(err):
			if err := o.restartUpload(ctx, admission, selected.uploadID, "has ended"); err != nil {
				return nil, err
			}
		case errors.Is(err, errPartUnchecked):
			if err := o.restartUpload(ctx, admission, selected.uploadID, "has parts without a checksum"); err != nil {
				return nil, err
			}
		case admission.store != nil && err == errAdmissionConflict: // the session has other data than its request
			return nil, errAdmissionOutdated
		case admission.store != nil && apiErrorCode(err) == "upload_parent_unavailable":
			return nil, o.folderLost(ctx, remote, directoryID, true, err)
		default:
			return nil, err
		}
		selected, fresh = admission.snapshot(), true
		request = selected.request
	}
	opts := rest.Opts{
		Method: http.MethodPost, Path: "/api/v1/uploads",
		ExtraHeaders: map[string]string{"Idempotency-Key": selected.key},
	}
	var session api.UploadSession
	var resp *http.Response
	attempts := 0
	admission.markCreateSent()
	err = o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
		attempts++
		var callErr error
		var response uploadSessionResponse
		response, resp, callErr = callUploadResponse[uploadSessionResponse](ctx, o.fs.srv, &opts, request)
		session = response.UploadSession
		return shouldRetry(ctx, resp, callErr)
	})
	if err != nil {
		fs.Debugf(o.fs, "upload session create failed: %s", logCause(err))
		if sameKeyHasEnded(err) { // this rclone has sent nothing to that session, because it never knew its name
			if err := admission.restart(ctx, selected.key); err != nil {
				return nil, err
			}
			fs.Logf(o.fs, "upload session has ended before it was used: a new session begins")
			return nil, fserrors.RetryError(err)
		}
		refused := fresh && refusedOutright(err, attempts)
		if refused {
			admission.finish(false)
		}
		switch code := apiErrorCode(err); {
		case admission.store != nil && (refused && code == "not_found" || code == "upload_parent_unavailable"):
			// If the server knows the request, its session has no part and never gets
			// one, as nobody knows its name, also if the folder was restored.
			err = o.folderLost(ctx, remote, directoryID, code != "not_found", err)
		}
		return nil, err
	}
	if err := admission.SelectUploadID(ctx, session.ID); err != nil {
		return nil, err
	}
	if admission.store != nil {
		o.fs.partSlots.firstUse(session.ID)
	}
	if session.State != "" && session.State != "open" && session.State != "completed" {
		return nil, errAdmissionUnresolved
	}
	if err := admission.observeSession(ctx, session); err != nil {
		return nil, err
	}
	// A same-key create replay can return an already completed original.
	if session.State == "completed" {
		info, err = o.selectedUploadInfo(ctx, session.ID, *request, leaf, directoryID, admission)
	} else {
		info, err = uploadInfoFromSession(session, leaf, directoryID, nil)
	}
	if err == nil {
		info.source, info.sourceSize, info.sourceTime = src, request.Size, request.ModTime
		fs.Debugf(o.fs, "upload session created: session %s, state %s, size %d, part size %d, parts %d", info.uploadID, session.State, info.expectedSize, info.chunkSize, info.totalChunks)
	}
	return info, err
}

// lookupFolder returns the ID of the folder dir, as path.Dir returns it, from the
// server. Only that of the root folder can come from the cache.
func (f *Fs) lookupFolder(ctx context.Context, dir string) (id string, err error) {
	err = f.retryNamespace(ctx, func() (err error) {
		if dir == "." {
			id, err = f.dirCache.RootID(ctx, false)
			return err
		}
		err = f.refreshPath(ctx, dir)
		id, _ = f.dirCache.Get(dir)
		return err
	})
	return id, err
}

// folderLost returns the error for a stored request whose folder, directoryID, is
// deleted on the server. A mount sends the file in a new request, which makes
// the folder again, unless that is the root folder of this remote. session
// reports that the request has a session; the mount ends it first, and so the
// server tells whether it has stored the file.
func (o *Object) folderLost(ctx context.Context, remote, directoryID string, session bool, err error) error {
	dir := path.Dir(remote)
	isRoot := dir == "."
	id, pathErr := o.fs.lookupFolder(ctx, dir)
	switch {
	case errors.Is(pathErr, fs.ErrorDirNotFound), pathErr == nil && (session || id != directoryID):
		return errAdmissionOutdated
	case pathErr == nil && !isRoot: // it is there, so err has another cause
		return err
	}
	return o.folderGone(remote, err)
}

// folderGone names the folder of remote in err, which says that it is deleted.
// The journal of a mount keeps the id of that folder, so the file is not sent to
// a new one of the same name either.
func (o *Object) folderGone(remote string, err error) error {
	return fmt.Errorf("the folder %q of this file was deleted on the server: restart rclone, then move the file to another folder of the mount, or write it again: %w",
		path.Dir(path.Join(o.fs.root, remote)), err)
}

// presentUpload returns the upload for a session that is missing and whose
// destination has a file, or nil if it has none. The server forgets a session
// only when it has stored the file, so a file that is there now came later: it
// is never replaced. If it is the same as the source, the upload is done.
func (o *Object) presentUpload(ctx context.Context, uploadID string, request api.UploadCreateRequest, leaf, directoryID string) (*uploadInfo, error) {
	files, err := o.fs.findObject(ctx, directoryID, leaf)
	if err != nil || len(files) == 0 {
		return nil, err
	}
	file := files[0]
	session := api.UploadSession{
		ID: uploadID, State: "completed", FileId: file.Id, Name: file.Name, ExpectedSize: file.Size, ExpectedHash: file.Hash,
		MimeType: file.MimeType, ModTime: file.ModTime, Encryption: file.Encryption,
		PartSize: request.PreferredPartSize, RequiresCompletionManifest: true,
	}
	if file.Kind != "file" || file.Hash == nil || file.Encryption != request.Encryption || !uploadSessionRequestMatches(session, request) {
		return nil, errCommittedConflict
	}
	info, err := uploadInfoFromSession(session, leaf, directoryID, nil)
	if err != nil {
		return nil, err
	}
	info.present, info.completed, info.completedFileID, info.completedHash = &file, true, file.Id, file.Hash.Value
	return info, nil
}

func (o *Object) findResumableUpload(ctx context.Context, request api.UploadCreateRequest, leaf, directoryID string, admission *uploadAdmission) (*uploadInfo, error) {
	cursor := ""
	var seen map[string]struct{}
	for {
		parameters := url.Values{"state": []string{"open"}, "limit": []string{"200"}}
		if cursor != "" {
			parameters.Set("cursor", cursor)
		}
		opts := rest.Opts{Method: http.MethodGet, Path: "/api/v1/uploads", Parameters: parameters}
		var page uploadPageResponse[uploadSessionResponse]
		var resp *http.Response
		err := o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
			var callErr error
			page, resp, callErr = callUploadResponse[uploadPageResponse[uploadSessionResponse]](ctx, o.fs.srv, &opts, nil)
			return shouldRetry(ctx, resp, callErr)
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Items {
			session := row.UploadSession
			if !uploadSessionMatches(session, request, time.Now().UTC()) {
				continue
			}
			if err := admission.AdoptUpload(ctx, request, session.ID); err != nil {
				return nil, err
			}
			// Listing is only a hint. Unknown/terminal/missing candidates stay
			// selected even when this exact currently authorized GET fails.
			return o.selectedUploadInfo(ctx, session.ID, request, leaf, directoryID, admission)
		}
		next := page.NextCursor.value
		if next == "" {
			return nil, nil
		}
		if _, duplicate := seen[next]; duplicate {
			return nil, errors.New("cyclic upload session cursor")
		}
		if seen == nil {
			seen = make(map[string]struct{})
		}
		seen[next] = struct{}{}
		cursor = next
	}
}

func (o *Object) getUploadSession(ctx context.Context, uploadID string) (*api.UploadSession, error) {
	opts := rest.Opts{Method: http.MethodGet, Path: "/api/v1/uploads/" + url.PathEscape(uploadID)}
	var session api.UploadSession
	var resp *http.Response
	err := o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
		var callErr error
		var response uploadSessionResponse
		response, resp, callErr = callUploadResponse[uploadSessionResponse](ctx, o.fs.srv, &opts, nil)
		session = response.UploadSession
		return shouldRetry(ctx, resp, callErr)
	})
	if status := (*apiError)(nil); errors.As(err, &status) && status.StatusCode == http.StatusNotFound && status.Code == "not_found" {
		return nil, fmt.Errorf("%w: %w", errSessionMissing, err)
	}
	if err != nil {
		return nil, err
	}
	if session.ID != uploadID {
		return nil, errAdmissionUnresolved
	}
	return &session, nil
}

func (o *Object) selectedUploadInfo(ctx context.Context, uploadID string, request api.UploadCreateRequest, leaf, directoryID string, admission *uploadAdmission) (*uploadInfo, error) {
	version := admission.selectionVersion()
	session, err := o.getUploadSession(ctx, uploadID)
	if err != nil {
		return nil, err
	}
	if admission.selectionVersion() != version {
		return nil, errAdmissionUnresolved
	}
	if session.State == "aborted" || session.State == "expired" {
		return nil, errSessionEnded
	}
	if session.State != "open" && session.State != "completed" {
		return nil, errAdmissionUnresolved
	}
	if !uploadSessionRequestMatches(*session, request) ||
		(session.State == "open" && !session.ExpiresAt.After(time.Now().UTC())) ||
		(session.State == "completed" && session.FileId == "") {
		return nil, errAdmissionConflict
	}
	if err := admission.observeSession(ctx, *session); err != nil {
		return nil, err
	}
	version = admission.selectionVersion()
	parts, err := o.listUploadParts(ctx, uploadID)
	if err != nil {
		return nil, err
	}
	if admission.selectionVersion() != version {
		return nil, errAdmissionUnresolved
	}
	if session.State == "open" && slices.ContainsFunc(parts, func(part api.UploadPart) bool { return part.State == "stored" && part.Checksum == "" }) {
		return nil, errPartUnchecked
	}
	stored, ok := compatibleStoredParts(*session, parts)
	if !ok {
		return nil, errAdmissionConflict
	}
	info, err := uploadInfoFromSession(*session, leaf, directoryID, stored)
	if err != nil {
		return nil, err
	}
	info.completed = session.State == "completed"
	// A completed session is accepted only because completeUpload enforces the
	// content-hash bar (completedHash) before any adoption; keep that call.
	if info.completed {
		info.completedFileID = session.FileId
		if session.ExpectedHash != nil {
			info.completedHash = strings.ToLower(session.ExpectedHash.Value)
		}
	}
	if info.completed && info.expectedSize >= 0 && int64(len(stored)) != info.totalChunks {
		return nil, errAdmissionUnresolved
	}
	return info, nil
}

func (o *Object) listUploadParts(ctx context.Context, uploadID string) ([]api.UploadPart, error) {
	cursor := ""
	var seen map[string]struct{}
	var parts []api.UploadPart
	for {
		parameters := url.Values{"limit": []string{"200"}}
		if cursor != "" {
			parameters.Set("cursor", cursor)
		}
		opts := rest.Opts{
			Method:     http.MethodGet,
			Path:       "/api/v1/uploads/" + uploadID + "/parts",
			Parameters: parameters,
		}
		var page uploadPageResponse[uploadPartResponse]
		var resp *http.Response
		err := o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
			var callErr error
			page, resp, callErr = callUploadResponse[uploadPageResponse[uploadPartResponse]](ctx, o.fs.srv, &opts, nil)
			return shouldRetry(ctx, resp, callErr)
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Items {
			if row.UploadPart.UploadId != uploadID {
				return nil, errors.New("upload part belongs to another session")
			}
			parts = append(parts, row.UploadPart)
		}
		next := page.NextCursor.value
		if next == "" {
			return parts, nil
		}
		if _, duplicate := seen[next]; duplicate {
			return nil, errors.New("cyclic upload part cursor")
		}
		if seen == nil {
			seen = make(map[string]struct{})
		}
		seen[next] = struct{}{}
		cursor = next
	}
}

func uploadSessionMatches(session api.UploadSession, request api.UploadCreateRequest, now time.Time) bool {
	return session.State == "open" &&
		session.ID != "" && session.PartSize > 0 && session.ExpiresAt.After(now) &&
		uploadSessionRequestMatches(session, request)
}

func uploadSessionRequestMatches(session api.UploadSession, request api.UploadCreateRequest) bool {
	// A completed session is the server's receipt: it may have lost its old
	// parent FK, reports a synthesized "fail" policy and carries the published
	// file's hash. Only its currently authorized result, read-only part proof
	// and an equal completion manifest hash can authorize replay.
	completed := session.State == "completed"
	return (completed || session.ExpectedHash == nil && session.ParentId == request.ParentId &&
		session.ConflictPolicy == request.ConflictPolicy) &&
		(!completed || session.ExpectedHash == nil || session.ExpectedHash.Algorithm == "blake3") &&
		session.Name == request.Name &&
		session.ExpectedSize == request.Size && session.MimeType == request.MimeType &&
		(session.Encryption || !request.Encryption) && // the server can be set to encrypt every upload
		session.ModTime.UTC().Truncate(time.Microsecond).Equal(request.ModTime.UTC().Truncate(time.Microsecond))
}

func compatibleStoredParts(session api.UploadSession, parts []api.UploadPart) (map[int]storedPart, bool) {
	stored := make(map[int]storedPart)
	maxPart := 0
	for _, part := range parts {
		if part.State != "stored" {
			continue
		}
		if part.PartNo < 1 || part.PlainSize <= 0 || !validPartChecksum(part.Checksum) || part.UploadId != session.ID {
			return nil, false
		}
		if _, duplicate := stored[part.PartNo]; duplicate {
			return nil, false
		}
		if session.ExpectedSize >= 0 {
			expected, ok := expectedUploadPartSize(session.ExpectedSize, session.PartSize, part.PartNo)
			if !ok || part.PlainSize != expected {
				return nil, false
			}
		} else if part.PlainSize > session.PartSize {
			return nil, false
		}
		stored[part.PartNo] = storedPart{size: part.PlainSize, checksum: part.Checksum}
		maxPart = max(maxPart, part.PartNo)
	}
	if session.ExpectedSize < 0 {
		if maxPart != len(stored) {
			return nil, false
		}
		for partNo := 1; partNo < maxPart; partNo++ {
			if stored[partNo].size != session.PartSize {
				return nil, false
			}
		}
	}
	return stored, true
}

func expectedUploadPartSize(totalSize, partSize int64, partNo int) (int64, bool) {
	if totalSize < 0 || partSize <= 0 || partNo < 1 || int64(partNo) > math.MaxInt32 || int64(partNo-1) > math.MaxInt64/partSize {
		return 0, false
	}
	offset := int64(partNo-1) * partSize
	if offset >= totalSize {
		return 0, false
	}
	remaining := totalSize - offset
	if remaining < partSize {
		return remaining, true
	}
	return partSize, true
}

func uploadInfoFromSession(session api.UploadSession, leaf, directoryID string, stored map[int]storedPart) (*uploadInfo, error) {
	if !session.RequiresCompletionManifest || session.ID == "" || session.PartSize <= 0 || session.PartSize%tdhash.BlockSize != 0 || session.ExpectedSize < -1 {
		return nil, fmt.Errorf("invalid TelDrive upload session")
	}
	totalChunks := int64(0)
	if session.ExpectedSize > 0 {
		totalChunks = (session.ExpectedSize-1)/session.PartSize + 1
		if totalChunks > math.MaxInt32 {
			return nil, errors.New("upload exceeds part number limit")
		}
	}
	if stored == nil {
		stored = make(map[int]storedPart)
	}
	return &uploadInfo{
		uploadID: session.ID, chunkSize: session.PartSize, expectedSize: session.ExpectedSize, totalChunks: totalChunks,
		fileName: leaf, dir: directoryID, storedParts: stored, started: time.Now(),
	}, nil
}

// logUploadComplete logs the completion stage by ids only.
func (f *Fs) logUploadComplete(info *uploadInfo, file *api.FileInfo, err error) {
	if err != nil {
		fs.Debugf(f, "upload complete failed: session %s, cause %s", info.uploadID, logCause(err))
		return
	}
	if file == nil {
		fs.Debugf(f, "upload complete: session %s, no file", info.uploadID)
		return
	}
	fs.Debugf(f, "upload complete: session %s, file %s", info.uploadID, file.Id)
	fs.Infof(f, "upload finished: file %s, size %d, parts %d, duration %s", file.Id, file.Size, info.totalChunks, time.Since(info.started).Round(time.Millisecond))
}

// logCause renders err for a stage log from a whitelist, never raw error text:
// URLs, local paths and server messages can all carry names or channel ids.
func logCause(err error) string {
	if err == nil {
		return "none"
	}
	var apiErr *apiError
	var netErr net.Error
	var pathErr *iofs.PathError
	var errno syscall.Errno
	switch {
	case errors.As(err, &apiErr):
		if apiErr.foreignMissing() {
			return apiErr.Error()
		}
		if apiErr.Code == "" {
			return fmt.Sprintf("TelDrive API error %d", apiErr.StatusCode)
		}
		return fmt.Sprintf("TelDrive API error %d (%s)", apiErr.StatusCode, apiErr.Code)
	case errors.Is(err, context.Canceled):
		return "context canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "context deadline exceeded"
	case errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.As(err, &pathErr):
		return pathErr.Op + ": " + logCause(pathErr.Err)
	case errors.As(err, &errno):
		return errno.Error()
	case errors.Is(err, io.EOF):
		return io.EOF.Error()
	case errors.Is(err, io.ErrUnexpectedEOF):
		return io.ErrUnexpectedEOF.Error()
	}
	for inner := errors.Unwrap(err); inner != nil; inner = errors.Unwrap(err) {
		err = inner
	}
	return fmt.Sprintf("%T", err)
}
func (o *Object) uploadMultipart(ctx context.Context, remote string, in io.Reader, src fs.ObjectInfo) (*uploadInfo, error) {
	info, err := o.prepareUpload(ctx, remote, src)
	if err != nil {
		return nil, err
	}
	if info.guardedReceipt != nil {
		// A lost Complete acknowledgement reconciles by read-only proof of the
		// exact current source; no part or completion request is resent.
		if err := verifyGuardedReceiptSource(ctx, in, info); err != nil {
			return nil, err
		}
		info.receiptVerified = true
		fs.Debugf(o.fs, "upload completed receipt adopted: session %s, file %s", info.uploadID, info.completedFileID)
		return info, nil
	}
	var consumed int64
	for partNo := int64(1); partNo <= info.totalChunks; partNo++ {
		partSize := info.chunkSize
		if remaining := info.expectedSize - consumed; remaining < partSize {
			partSize = remaining
		}
		if stored, ok := info.storedParts[int(partNo)]; ok || info.present != nil {
			h := tdhash.New()
			if _, err := io.CopyN(h, in, partSize); err != nil {
				return nil, fmt.Errorf("read stored upload part %d: %w", partNo, err)
			}
			blocks := h.(interface{ BlockHashes() []byte }).BlockHashes()
			if ok && (stored.size != partSize || !validPartChecksum(stored.checksum) || !strings.EqualFold(stored.checksum, hex.EncodeToString(tdhash.SumBlockHashes(blocks)))) {
				return nil, o.storedPartDiffers(ctx, info, int(partNo))
			}
			info.addBlockHashes(int(partNo-1), consumed, partSize, blocks)
			consumed += partSize
			fs.Debugf(o.fs, "upload part %d reused: session %s, size %d", partNo, info.uploadID, partSize)
			continue
		}
		if info.completed {
			return nil, errAdmissionUnresolved
		}
		var blocks []byte
		info, blocks, err = o.sendPart(ctx, remote, src, info, int(partNo), in, partSize)
		if err != nil {
			return nil, err
		}
		info.addBlockHashes(int(partNo-1), consumed, partSize, blocks)
		consumed += partSize
	}
	var tail [1]byte
	if n, err := io.ReadFull(in, tail[:]); n != 0 || err != io.EOF {
		return nil, errors.New("source exceeds declared upload size")
	}
	return info, nil
}

// sendPart sends the next part of in. If the first part shows that the server
// needs checksums from rclone, it sends that part again in a new session, as the
// caller may not be able to read in twice. It returns the upload that goes on.
func (o *Object) sendPart(ctx context.Context, remote string, src fs.ObjectInfo, info *uploadInfo, partNo int, in io.Reader, size int64) (*uploadInfo, []byte, error) {
	body := newSeekableLimitReader(in, size)
	seeker, ok := body.(io.Seeker)
	if sums := o.fs.partSums.Load(); !ok && info.guarded == nil && (sums == partSumsClient || sums == partSumsUnknown && partNo == 1) {
		rw := multipart.NewRW().Reserve(size)
		defer func() { _ = rw.Close() }() // it has no error
		if _, err := io.CopyN(rw, in, size); err != nil {
			return info, nil, fmt.Errorf("read upload part %d: %w", partNo, err)
		}
		body, seeker, ok = rw, rw, true
	}
	blocks, err := o.putUploadPart(ctx, info, partNo, body, size)
	if partNo != 1 || !ok || !errors.Is(err, errPartUnchecked) || !fserrors.IsRetryError(err) {
		return info, blocks, err
	}
	next, prepareErr := o.prepareUpload(ctx, remote, src)
	if prepareErr != nil {
		return info, nil, prepareErr
	}
	if next.completed || next.present != nil || len(next.storedParts) != 0 || next.chunkSize != info.chunkSize {
		return info, nil, err
	}
	if _, err := seeker.Seek(0, io.SeekStart); err != nil {
		return next, nil, err
	}
	blocks, err = o.putUploadPart(ctx, next, partNo, body, size)
	return next, blocks, err
}

type seekableLimitReader struct {
	reader    io.Reader
	seeker    io.Seeker
	start     int64
	size      int64
	remaining int64
}

// newSeekableLimitReader bounds a part without hiding an underlying Seeker, so
// putUploadPart can rewind the source after a retryable request failure.
func newSeekableLimitReader(in io.Reader, size int64) io.Reader {
	if size < 0 {
		return io.LimitReader(in, size)
	}
	seeker, ok := in.(io.Seeker)
	if !ok {
		// Normal copy/RcatSize callers wrap the source in an unbuffered
		// accounting.Account. Its WithSeeker keeps accounting active while
		// exposing the underlying seekable reader for part retries.
		if account, isAccount := in.(*accounting.Account); isAccount {
			if accountSeeker, seekerErr := account.WithSeeker(); seekerErr == nil {
				in = accountSeeker
				seeker, ok = accountSeeker, true
			}
		}
		if !ok {
			return io.LimitReader(in, size)
		}
	}
	start, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil {
		return io.LimitReader(in, size)
	}
	return &seekableLimitReader{reader: in, seeker: seeker, start: start, size: size, remaining: size}
}

func (r *seekableLimitReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.reader.Read(p)
	r.remaining -= int64(n)
	return n, err
}

func (r *seekableLimitReader) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekStart || offset < 0 || offset > r.size {
		return 0, fmt.Errorf("invalid upload part seek offset=%d whence=%d", offset, whence)
	}
	if _, err := r.seeker.Seek(r.start+offset, io.SeekStart); err != nil {
		return 0, err
	}
	r.remaining = r.size - offset
	return offset, nil
}

func (o *Object) putUploadPart(ctx context.Context, info *uploadInfo, partNo int, reader io.Reader, size int64) ([]byte, error) {
	if info == nil || info.uploadID == "" || partNo < 1 || size < 0 {
		return nil, fmt.Errorf("invalid TelDrive upload part")
	}
	defer o.fs.partSlots.use(info.admission)()
	path := fmt.Sprintf("/api/v1/uploads/%s/parts/%d", info.uploadID, partNo)
	var guardHeaders map[string]string
	if info.guarded != nil {
		path = fmt.Sprintf("/api/v1/uploads/guarded/%s/parts/%d", info.uploadID, partNo)
		guardHeaders = map[string]string{recoveryIncarnationHeader: info.guarded.incarnation}
		// The probe must succeed at the exact origin that receives the body.
		if err := o.probeGuardedPartOrigin(ctx, info.uploadID, info.guarded); err != nil {
			return nil, o.fs.noteGuardedError(err)
		}
	}
	opts := rest.Opts{
		Method: "PUT", Path: path, Body: reader, ContentLength: &size,
		ContentType: "application/octet-stream", ExtraHeaders: guardHeaders,
	}
	if o.fs.opt.ChannelID != 0 {
		opts.Parameters = url.Values{"channelId": {strconv.FormatInt(o.fs.opt.ChannelID, 10)}}
	}
	if o.fs.opt.UploadHost != "" {
		opts.RootURL = strings.TrimRight(o.fs.opt.UploadHost, "/") + path
		opts.Path = ""
	}
	var resp *http.Response
	var previousErr error
	attempt := 0
	hasher := tdhash.New().(interface {
		io.Writer
		Reset()
		BlockHashes() []byte
	})
	seeker, seekable := reader.(io.Seeker)
	sums := o.fs.partSums.Load()
	// A stream of unknown size cannot be read again to send its first part twice.
	sendSum := seekable && info.guarded == nil && (sums == partSumsClient || sums == partSumsUnknown && info.expectedSize < 0)
	if sendSum {
		if delay, ok := reader.(pool.DelayAccountinger); ok {
			delay.DelayAccounting(2)
		}
		if _, err := io.CopyN(hasher, reader, size); err != nil {
			return nil, fmt.Errorf("read upload part %d: %w", partNo, err)
		}
		if _, err := seeker.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		opts.ExtraHeaders = map[string]string{partChecksumHeader: hex.EncodeToString(tdhash.SumBlockHashes(hasher.BlockHashes()))}
	}
	err := o.fs.partPacer.CallRetryAfter(ctx, func() (again bool, err error) {
		if attempt > 0 {
			if _, seekErr := seeker.Seek(0, io.SeekStart); seekErr != nil {
				return false, seekErr
			}
		}
		defer func() {
			if again && !seekable { // only the caller can send the bytes again
				again, err = false, fserrors.RetryError(previousErr)
			}
		}()
		var body io.Reader = io.LimitReader(reader, size)
		if hasher != nil {
			hasher.Reset()
			body = io.TeeReader(body, hasher)
		}
		tracked := &uploadPartBody{reader: body}
		opts.Body = tracked
		attempt++
		defer func() {
			if fs.GetConfig(ctx).LogLevel < fs.LogLevelDebug {
				return
			}
			status := 0
			if resp != nil {
				status = resp.StatusCode
			}
			fs.Debugf(o.fs, "upload part %d sent: session %s, size %d, attempt %d, status %d, cause %s", partNo, info.uploadID, size, attempt, status, logCause(previousErr))
		}()
		var callErr error
		resp, callErr = o.fs.srv.Call(ctx, &opts)
		if callErr != nil {
			previousErr = callErr
			// A busy lease is temporary; other conflicts must not be retried blindly.
			// Defensive: this server currently waits out busy parts server-side.
			var apiErr *apiError
			if ctx.Err() == nil && errors.As(callErr, &apiErr) && apiErr.StatusCode == http.StatusConflict && apiErr.Code == "upload_part_busy" {
				return true, callErr
			}
			return shouldRetry(ctx, resp, callErr)
		}
		// An existing part can be acknowledged without consuming the request body.
		// lib/rest waits for the transport to close tracked before returning.
		var remaining int64
		remaining, callErr = io.Copy(io.Discard, body)
		if callErr == nil && tracked.n+remaining != size {
			callErr = fmt.Errorf("upload part %d: read %d bytes, expected %d: %w", partNo, tracked.n+remaining, size, io.ErrUnexpectedEOF)
		}
		if callErr == nil {
			var response uploadPartResponse
			if resp == nil || (resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated) {
				callErr = errors.New("missing upload part acknowledgement")
			} else {
				callErr = decodeUploadResponse(resp, &response)
				resp.Body = nil // decodeUploadResponse owns the body; retain retry status.
				ack := response.UploadPart
				if callErr == nil && ack.UploadId == info.uploadID && ack.PartNo == partNo && ack.State == "stored" && ack.Checksum == "" {
					callErr = errPartUnchecked
				} else if callErr == nil && (ack.UploadId != info.uploadID || ack.PartNo != partNo || ack.State != "stored" || ack.PlainSize != size || !validPartChecksum(ack.Checksum) || !strings.EqualFold(ack.Checksum, hex.EncodeToString(tdhash.SumBlockHashes(hasher.BlockHashes())))) {
					callErr = errors.New("upload part acknowledgement does not match current bytes")
				}
			}
		}
		if resp != nil && resp.Body != nil {
			_, drainErr := io.Copy(io.Discard, resp.Body)
			callErr = errors.Join(callErr, drainErr, resp.Body.Close())
		}
		previousErr = callErr
		return shouldRetry(ctx, resp, callErr)
	})
	if errors.Is(err, errPartUnchecked) {
		return nil, o.partUnchecked(ctx, info, partNo, sendSum)
	}
	if err != nil {
		return nil, o.fs.noteGuardedError(err)
	}
	if !sendSum {
		o.fs.partSums.CompareAndSwap(partSumsUnknown, partSumsServer)
	}
	return hasher.BlockHashes(), nil
}

type uploadPartBody struct {
	reader io.Reader
	n      int64
}

func (body *uploadPartBody) Read(p []byte) (int, error) {
	n, err := body.reader.Read(p)
	body.n += int64(n)
	return n, err
}

func (body *uploadPartBody) Close() error {
	return nil
}

// completeGrace is how long a canceled upload waits for the answer to its
// completion. The server can store the file all the same, and a rename, which
// cancels the upload, has to find it to move it.
const completeGrace = 5 * time.Second

// withGrace returns a context which ends grace after ctx.
func withGrace(ctx context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	later, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() { time.AfterFunc(grace, cancel) })
	return later, func() {
		stop()
		cancel()
	}
}

func (o *Object) completeUpload(ctx context.Context, info *uploadInfo) (completed *api.FileInfo, err error) {
	if info == nil || info.uploadID == "" {
		return nil, fmt.Errorf("invalid TelDrive upload session")
	}
	defer func() { o.fs.logUploadComplete(info, completed, err) }()
	o.fs.partSlots.release(info.admission)
	o.fs.partSlots.forget(info.uploadID)
	if info.guarded != nil {
		return o.completeGuardedUpload(ctx, info)
	}
	manifest, err := info.completionManifest()
	if err != nil {
		return nil, err
	}
	if intent, ok := admissionIntent(ctx); ok {
		if err := verifyAdmissionUploadSource(ctx, intent.Source, manifest); err != nil {
			return nil, err
		}
	} else if !isWrappedUpload(ctx, info.source) { // the bytes sent need not be those of a local source
		if err := info.verifyLocalSource(ctx, manifest); err != nil {
			return nil, err
		}
	}
	if info.completedHash != "" && (manifest.Hash == nil || !strings.EqualFold(info.completedHash, manifest.Hash.Value)) {
		return nil, errCommittedConflict
	}
	if info.present != nil {
		o.applyFileInfo(info.present)
		return info.present, nil
	}
	unlock, err := places.lock(ctx, o.fs.place(info.dir, info.fileName))
	if err != nil {
		return nil, err
	}
	defer unlock()
	opts := rest.Opts{
		Method:       "POST",
		Path:         "/api/v1/uploads/" + info.uploadID + "/complete",
		ExtraHeaders: map[string]string{"Idempotency-Key": uuid.NewString()},
	}
	var file api.FileInfo
	var resp *http.Response
	attempts := 0
	info.admission.addCompletes(info.uploadID, 1)
	sent, stop := withGrace(ctx, completeGrace)
	defer stop()
	err = o.fs.pacer.CallRetryAfter(ctx, func() (bool, error) {
		attempts++
		var callErr error
		var response uploadFileResponse
		response, resp, callErr = callUploadResponse[uploadFileResponse](sent, o.fs.srv, &opts, manifest)
		file = response.FileInfo
		if callErr == nil {
			return false, nil
		}
		return shouldRetry(ctx, resp, callErr)
	})
	if err != nil {
		if refusedOutright(err, attempts) {
			info.admission.addCompletes(info.uploadID, -1)
		}
		return nil, err
	}
	if file.Id == "" {
		return nil, errAdmissionConflict
	}
	if info.completed && file.Id != info.completedFileID {
		return nil, errCommittedConflict
	}
	if file.Size != manifest.Size || file.Hash == nil || file.Hash.Algorithm != "blake3" || !strings.EqualFold(file.Hash.Value, manifest.Hash.Value) {
		return nil, errors.New("completed upload does not match current stream manifest")
	}
	o.applyFileInfo(&file)
	return &file, nil
}

func (info *uploadInfo) verifyLocalSource(ctx context.Context, manifest *api.UploadCompleteRequest) error {
	if info.source == nil {
		return nil
	}
	sourceFs := info.source.Fs()
	if sourceFs == nil || sourceFs.Features() == nil || !sourceFs.Features().IsLocal {
		return nil
	}
	source := fs.UnWrapObjectInfo(info.source)
	if source == nil {
		return errors.New("local source cannot be reopened for verification")
	}
	owner, ok := source.Fs().(fs.Fs)
	if !ok || owner.Features() == nil || !owner.Features().IsLocal {
		return errors.New("local source filesystem cannot provide fresh verification")
	}
	fresh, err := owner.NewObject(ctx, source.Remote())
	if err != nil {
		return fmt.Errorf("reopen local source for verification: %w", err)
	}
	if fresh.Size() != info.sourceSize || !fresh.ModTime(ctx).Equal(info.sourceTime) || manifest.Size != info.sourceSize {
		return errors.New("local source metadata changed before upload completion")
	}
	size, value, err := proveSource(ctx, source, fresh, manifest)
	if err != nil {
		return fmt.Errorf("read local source for verification: %w", err)
	}
	after, err := owner.NewObject(ctx, source.Remote())
	if err != nil {
		return fmt.Errorf("restat local source after verification: %w", err)
	}
	if size != info.sourceSize || fresh.Size() != info.sourceSize || !fresh.ModTime(ctx).Equal(info.sourceTime) ||
		after.Size() != info.sourceSize || !after.ModTime(ctx).Equal(info.sourceTime) ||
		!strings.EqualFold(value, manifest.Hash.Value) {
		return errors.New("local source bytes or metadata changed before upload completion")
	}
	// This proof is not an atomic compare-and-unlink against a later concurrent writer.
	return nil
}

// proveSource returns the size and hash that source has now. A local file that
// did not change since its bytes were sent has those of manifest; any other
// source is read again. current is a new object for the same source.
func proveSource(ctx context.Context, source, current fs.Object, manifest *api.UploadCompleteRequest) (int64, string, error) {
	local, isLocal := source.(interface {
		AdoptHash(ty hash.Type, value string, size int64) bool
		ForgetReads()
	})
	if isLocal {
		if local.AdoptHash(telDriveHash, manifest.Hash.Value, manifest.Size) {
			return manifest.Size, manifest.Hash.Value, nil
		}
		local.ForgetReads()
		current = source
	}
	in, err := current.Open(ctx)
	if err != nil {
		return 0, "", err
	}
	h := tdhash.New()
	size, err := io.CopyBuffer(h, readers.NewContextReader(ctx, in), make([]byte, 1<<20))
	if err = errors.Join(err, in.Close()); err != nil {
		return 0, "", err
	}
	value := hex.EncodeToString(h.Sum(nil))
	if isLocal {
		// Only a hash that shows every later change may answer the check after the
		// copy, which decides whether a move deletes the source.
		local.AdoptHash(telDriveHash, value, size)
	}
	return size, value, nil
}

func verifyAdmissionUploadSource(ctx context.Context, source fs.Object, manifest *api.UploadCompleteRequest) error {
	if source == nil || manifest == nil || manifest.Hash == nil {
		return errAdmissionUnresolved
	}
	current := source
	if owner, ok := source.Fs().(fs.Fs); ok && owner.Features().IsLocal {
		fresh, err := owner.NewObject(ctx, source.Remote())
		if err != nil {
			return err
		}
		if fresh.Size() != source.Size() || !fresh.ModTime(ctx).Equal(source.ModTime(ctx)) {
			return errAdmissionConflict
		}
		current = fresh
	}
	size, value, err := proveSource(ctx, source, current, manifest)
	if err != nil {
		return err
	}
	if size != manifest.Size || (current.Size() >= 0 && size != current.Size()) ||
		!strings.EqualFold(value, manifest.Hash.Value) {
		return errAdmissionConflict
	}
	if owner, ok := source.Fs().(fs.Fs); ok && owner.Features().IsLocal {
		after, err := owner.NewObject(ctx, source.Remote())
		if err != nil {
			return err
		}
		if after.Size() != current.Size() || !after.ModTime(ctx).Equal(current.ModTime(ctx)) {
			return errAdmissionConflict
		}
	}
	return ctx.Err()
}

func (info *uploadInfo) addBlockHashes(chunk int, offset, size int64, blocks []byte) {
	if len(blocks) == 0 {
		return
	}
	if offset%tdhash.BlockSize != 0 || (info.expectedSize >= 0 && offset+size < info.expectedSize && size%tdhash.BlockSize != 0) || len(blocks)%32 != 0 {
		info.blockMu.Lock()
		info.hashInvalid = true
		info.blockMu.Unlock()
		return
	}
	info.blockMu.Lock()
	if info.blockHashes == nil {
		info.blockHashes = make(map[int][]byte)
	}
	if info.chunkSizes == nil {
		info.chunkSizes = make(map[int]int64)
	}
	info.blockHashes[chunk] = blocks
	info.chunkSizes[chunk] = size
	info.blockMu.Unlock()
}

func validPartChecksum(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32
}

func (info *uploadInfo) completionManifest() (*api.UploadCompleteRequest, error) {
	info.blockMu.Lock()
	defer info.blockMu.Unlock()
	if info.hashInvalid {
		return nil, errors.New("invalid upload coverage")
	}
	count := len(info.chunkSizes)
	if int64(count) > math.MaxInt32 || (info.expectedSize >= 0 && int64(count) != info.totalChunks) {
		return nil, errors.New("incomplete upload coverage")
	}
	var size int64
	root := blake3.New()
	for chunk := range count {
		n, ok := info.chunkSizes[chunk]
		digests := info.blockHashes[chunk]
		if !ok || n <= 0 || n > info.chunkSize || (chunk < count-1 && n != info.chunkSize) || int64(len(digests)) != ((n-1)/tdhash.BlockSize+1)*32 || size > math.MaxInt64-n {
			return nil, errors.New("incomplete upload coverage")
		}
		size += n
		_, _ = root.Write(digests)
	}
	for part := range info.storedParts {
		if part < 1 || part > count {
			return nil, errors.New("unvisited stored upload tail")
		}
	}
	if info.expectedSize >= 0 && size != info.expectedSize {
		return nil, errors.New("upload coverage size mismatch")
	}
	return &api.UploadCompleteRequest{Size: size, Hash: &api.FileHash{Algorithm: "blake3", Value: hex.EncodeToString(root.Sum(nil))}}, nil
}

func (o *Object) createFile(ctx context.Context, _ fs.ObjectInfo, info *uploadInfo) error {
	_, err := o.completeUpload(ctx, info)
	return err
}
