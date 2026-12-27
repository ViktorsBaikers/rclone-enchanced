package vfscache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/ranges"
)

type reloadRetryKey struct{}

// ErrIncompleteSource reports a partially cached file that is kept dirty
// because no remote object can complete it.
var ErrIncompleteSource = errors.New("vfs cache: partially cached file not sent, its remote source is missing")

// unreadableMetaSuffix names a data file kept aside because its metadata
// could not be read; the cache reload walk skips names keptUnreadableName matches.
const unreadableMetaSuffix = ".#vfs-unreadable-meta-"

var keptUnreadableName = regexp.MustCompile(regexp.QuoteMeta(unreadableMetaSuffix) + `[0-9]+$`)

// lookupFailed handles a dirty item whose destination lookup failed at
// reload. A fully cached item is queued, and _compareWithRemote looks again. Otherwise
// the missing ranges cannot be filled, so the item stays dirty and listed
// and the reload is retried through the write-back queue with its backoff.
func (item *Item) lookupFailed(ctx context.Context, lookupErr error) (proceed bool, err error) {
	if ctx.Value(reloadRetryKey{}) != nil {
		return false, lookupErr
	}
	item.mu.Lock()
	unknown := item.metaUnreadable
	present, name := !unknown && item._present(), item.name
	item.mu.Unlock()
	if present && !fs.IsUploadAdmissionError(lookupErr) {
		fs.Errorf(name, "vfs cache: destination lookup failed, trying again before the upload: %v", lookupErr)
		return true, nil
	}
	fs.Errorf(name, "vfs cache: destination lookup failed, retrying before upload: %v", lookupErr)
	size, err := item.GetSize()
	if err != nil {
		return false, fmt.Errorf("reload: failed to read size: %w", err)
	}
	// Data whose metadata is unreadable is not listed until it is known to be the only copy.
	if !unknown {
		if err = item.c.AddVirtual(name, size, false); err != nil {
			fs.Errorf(name, "vfs cache: failed to add virtual dir entry: %v", err) // the next try does it
		}
	}
	// A separate handle: the real upload is queued under item.writeBackID once the lookup succeeds.
	id := item.c.writeback.Add(0, name, size, true, func(ctx context.Context) error {
		if !item.IsDirty() {
			return nil
		}
		return item.reload(context.WithValue(ctx, reloadRetryKey{}, true))
	})
	item.queueFromChange(id)
	return false, nil
}

// shortDataError reports a dirty file which lost its end, as after a power cut.
type shortDataError struct{ size, recorded int64 }

func (e *shortDataError) Error() string {
	return fmt.Sprintf("cached file is shorter than recorded (%d of %d bytes)", e.size, e.recorded)
}

// _unreadableMeta marks an unguarded item whose metadata could not be read or
// does not match its data.
// Nothing is saved, opened or sent until reload resolves it.
//
// Call with the lock held.
func (item *Item) _unreadableMeta(loadErr error) {
	item.metaUnreadable = true
	item.admissionErr = loadErr
	now := time.Now()
	item.info = Info{ModTime: now, ATime: now, Size: item.info.Size, Dirty: true}
}

// keepAside renames the data file at osPath so that the cache leaves it alone.
func keepAside(osPath string) (kept string, err error) {
	kept = osPath + unreadableMetaSuffix + strconv.FormatInt(time.Now().UnixNano(), 10)
	if _, err := os.Lstat(kept); !os.IsNotExist(err) {
		return "", fmt.Errorf("cannot keep cache data aside: %q exists", filepath.Base(kept))
	}
	if err := os.Rename(osPath, kept); err != nil {
		return "", fmt.Errorf("cannot keep cache data aside: %w", err)
	}
	// Without its metadata the data would be dropped under its old name.
	if err := syncDir(filepath.Dir(osPath)); err != nil {
		return "", errors.Join(fmt.Errorf("cannot keep cache data aside: %w", err), os.Rename(kept, osPath))
	}
	return kept, nil
}

// recoverUnreadableMeta resolves an unguarded item whose metadata could not
// be used, so the file never stays unreadable. Which ranges are present is
// unknowable, so the data is never sent: it is kept aside, as it may hold
// unsent changes, and the item is dropped so a remote object, if any, is
// served. A failed lookup decides nothing and is retried.
func (item *Item) recoverUnreadableMeta(ctx context.Context) error {
	name := item.GetName()
	_, lookupErr := item.c.fremote.NewObject(ctx, name)
	if lookupErr != nil && (fs.IsUploadAdmissionError(lookupErr) || !errors.Is(lookupErr, fs.ErrorObjectNotFound)) {
		_, err := item.lookupFailed(ctx, lookupErr)
		return err
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.name != name {
		return errors.New("reload: file was renamed meanwhile")
	}
	osPath := item.c.toOSPath(name)
	_, statErr := os.Stat(osPath)
	if statErr != nil && !os.IsNotExist(statErr) {
		return fmt.Errorf("reload: unreadable metadata: %w", statErr)
	}
	if statErr == nil {
		kept, err := keepAside(osPath)
		if err != nil {
			return fmt.Errorf("reload: %w", err)
		}
		item.c.addPreserved(kept)
		reason := "unreadable metadata"
		short, isShort := errors.AsType[*shortDataError](item.admissionErr)
		if isShort {
			reason = short.Error()
		}
		if lookupErr == nil && !isShort {
			fs.Errorf(item.name, "vfs cache: %s, as after a power cut, serving the remote object; kept the cached data, most probably a copy of parts of it, as %q: delete it, unless the file can have changes that were not uploaded yet (they wait for --vfs-write-back)", reason, filepath.Base(kept))
		} else if lookupErr == nil {
			fs.Errorf(item.name, "vfs cache: %s, serving the remote object; kept the cached data, which may hold unsent changes, as %q", reason, filepath.Base(kept))
		} else {
			fs.Errorf(item.name, "vfs cache: %s and no remote copy; kept the cached data, which may hold unsent changes, as %q", reason, filepath.Base(kept))
		}
	}
	item.metaUnreadable = false
	item.admissionErr = nil
	item.info.clean()
	item._removeMeta("metadata is unreadable")
	return nil
}

// _completeFromRemote enforces, with guarded upload off: an item that came
// from a remote object and is not fully present locally is never sent while
// there is no remote object to complete it from, whatever the reason. The
// missing ranges are fetched first from the item's object or, without one,
// from an object with the item's fingerprint at its current name or, after a rename
// that was only half done, at the new one. Otherwise the store fails retryably and the item
// stays dirty, listed and cached.
//
// Call with the lock held. It may unlock.
func (item *Item) _completeFromRemote(ctx context.Context) (err error) {
	if item.info.Legacy && !item.guardActive {
		if err := item._checkCopyOfOld(ctx); err != nil {
			return fmt.Errorf("vfs cache: failed to compare with the remote version: %w", err)
		}
	}
	if item._isCutOff() {
		return errHeldCutOff
	}
	if item.guardActive || item.info.Fingerprint == "" || item._presentFrom(item.o) {
		return nil
	}
	if err := item.c.ctx.Err(); err != nil {
		return err // endGrace does not wait any more
	}
	item.fetching.Add(1)
	defer func() {
		item.completing = false
		item.fetching.Done()
	}()
	if item._trustAgain(ctx) && item._presentFrom(item.o) {
		return nil
	}
	name, fingerprint, obj := item._remoteName(), item.info.Fingerprint, item.o
	unlockMutexForCall(&item.mu, func() {
		if obj == nil {
			obj, _ = item.c.fremote.NewObject(ctx, name)
			if obj == nil || !sameVersion(fingerprint, fs.Fingerprint(ctx, obj, item.c.opt.FastFingerprint)) {
				obj = nil
				return
			}
		}
		if err = item.Open(obj); err != nil {
			return
		}
		func() {
			item.mu.Lock()
			defer item.mu.Unlock() // also on a panic
			err = item._ensure(0, item.info.Size)
			item.completing = true // this is the upload which a close would queue
		}()
		err = errors.Join(err, item.Close(nil))
	})
	if obj != nil && err == nil && item._presentFrom(obj) {
		return nil
	}
	if err == nil {
		err = ErrIncompleteSource
	} else {
		err = fmt.Errorf("vfs cache: failed to complete partially cached file: %w", err)
	}
	item._logIncomplete(err)
	return err
}

// _checkCopyOfOld finds what rclone 1.76.1 makes, when it starts again, of a file
// that was being copied over a longer one when it stopped: it fetches the start of
// the version on the remote over the new data. An upload would only cut that
// version, so the file is not sent.
//
// Call with the lock held. It may unlock.
func (item *Item) _checkCopyOfOld(ctx context.Context) error {
	const tail = 64 << 10
	size, name, source, fingerprint, renames := item.info.Size, item.name, item._remoteName(), item.info.Fingerprint, item.renames
	oldSize, _, _ := splitFingerprint(fingerprint)
	if old, err := strconv.ParseInt(oldSize, 10, 64); err != nil || size == 0 || size >= old || !item._present() {
		item.info.Legacy = false
		return nil
	}
	pos, found := max(size-tail, 0), false
	var err error
	unlockMutexForCall(&item.mu, func() {
		var o fs.Object
		o, err = item.c.fremote.NewObject(ctx, source)
		if errors.Is(err, fs.ErrorObjectNotFound) || err == nil && !sameVersion(fingerprint, fs.Fingerprint(ctx, o, item.c.opt.FastFingerprint)) {
			err = nil
			return
		} else if err != nil {
			return
		}
		var in io.ReadCloser
		if in, err = o.Open(ctx, &fs.RangeOption{Start: pos, End: size - 1}); err != nil {
			return
		}
		remote := make([]byte, size-pos)
		_, err = io.ReadFull(in, remote)
		if err = errors.Join(err, in.Close()); err != nil {
			return
		}
		var fd *os.File
		if fd, err = os.Open(item.c.toOSPath(name)); err != nil {
			return
		}
		defer fs.CheckClose(fd, &err)
		local := make([]byte, size-pos)
		_, err = fd.ReadAt(local, pos)
		found = err == nil && bytes.Equal(remote, local)
	})
	if err == nil && item.renames != renames {
		err = errors.New("file was renamed meanwhile")
	}
	if err != nil || !item.info.Legacy {
		return err // or a program has changed the file meanwhile
	}
	item.info.Legacy = false
	if found {
		item.info.CutAt = item.info.Size // what a program adds makes it a mix
		item._logCutOff()
		return item._save()
	}
	return nil
}

// _logIncomplete reports once in each run that the item can not be sent.
//
// Call with the lock held.
func (item *Item) _logIncomplete(err error) {
	if !item.incompleteLogged {
		item.incompleteLogged = true
		where := ""
		if item.info.MovedTo != "" {
			where = fmt.Sprintf(" (the missing parts are in %q on the remote since a rename that failed halfway: do not delete, overwrite or rename that file before this one is uploaded)", item.info.MovedTo)
		}
		fs.Errorf(item.name, "vfs cache: cannot complete partially cached file, keeping it locally: %v%s", err, where)
	} else {
		fs.Debugf(item.c.fremote, "vfs cache: partially cached file still has no remote source")
	}
}

// _presentFrom reports whether every byte that o could supply is cached. As
// in _ensure, bytes beyond the end of o can only be local.
//
// Call with the lock held.
func (item *Item) _presentFrom(o fs.Object) bool {
	size := item.info.Size
	if o != nil {
		if remoteSize := item._sourceSize(o); remoteSize >= 0 && remoteSize < size {
			size = remoteSize
		}
	}
	return item.info.Rs.Present(ranges.Range{Pos: 0, Size: size})
}
