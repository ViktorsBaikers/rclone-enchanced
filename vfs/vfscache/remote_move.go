package vfscache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/rclone/rclone/fs"
)

// RecordMove has to be called before o moves on the remote from name to
// newName, if a rename in the cache follows with this pause. A file moves on the
// remote and then in the cache. If rclone is killed in between, the changes that
// wait for their upload would go to the wrong file: those of a replaced file over
// the one that took its place. So the next start checks how far the move came and
// finishes it.
func (pause *Pause) RecordMove(name, newName string, o fs.Object) error {
	c := pause.c
	if len(pause.items) == 0 || c.guarded() {
		return nil
	}
	info := Info{
		MoveFrom: clean(name), MoveTo: clean(newName), MoveCheck: true,
		Fingerprint: fs.Fingerprint(c.ctx, o, c.opt.FastFingerprint),
	}
	record, err := (&Item{c: c})._record(info, true, "")
	pause.record = record
	return err
}

// ReplacesUnknown reports whether the changes under name are to replace a file on
// the remote which the VFS may not know: they were moved over it, or are from an
// earlier run.
func (c *Cache) ReplacesUnknown(name string) bool {
	item := c.DirtyItem(name)
	if item == nil {
		return false
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	return !item.guardActive && item.o == nil && item._replacesRemote()
}

// dropRecord removes the record of RecordMove, if it is still there.
func (pause *Pause) dropRecord() {
	if pause == nil || pause.record == "" {
		return
	}
	if err := os.Remove(pause.record); err != nil && !os.IsNotExist(err) {
		fs.Errorf(pause.c.fremote, "vfs cache: failed to remove the record of a rename: %v", err)
	}
	pause.record = ""
}

// checkRemoteMove looks whether the move of a record from RecordMove happened on
// the remote. If so it finishes it in the cache, or makes the record one that
// finishMove goes on with. Otherwise it removes the record.
func (c *Cache) checkRemoteMove(record string, info Info) (goOn bool, err error) {
	from, to := info.MoveFrom, info.MoveTo
	switch moved, err := c.hasMoved(info); {
	case err != nil:
		var old Info
		_, _ = old.read(c.toOSPathMeta(to))
		if !old.Dirty {
			break
		}
		// They may belong to a file that is gone, so they can not be sent.
		kept, keepErr := keepAside(c.toOSPath(to))
		if keepErr == nil {
			keepErr = os.Remove(c.toOSPathMeta(to))
		} else if _, statErr := os.Stat(c.toOSPath(to)); os.IsNotExist(statErr) {
			break
		}
		if keepErr != nil {
			return false, keepErr
		}
		c.addPreserved(kept)
		fs.Errorf(to, "vfs cache: rclone ended while %q was renamed to this and it is unknown whether that happened: %v. Kept the changes that were not uploaded as %q", from, err, filepath.Base(kept))
	case moved:
		var moving Info
		_, statErr := os.Stat(c.toOSPath(from))
		if exists, err := moving.read(c.toOSPathMeta(from)); exists && err == nil && statErr == nil {
			moving.MoveFrom, moving.MoveTo = from, to
			moving.UploadGeneration, moving.UploadAdmission = "", nil // those are for the old name
			_, err = (&Item{c: c})._record(moving, true, record)
			return err == nil, err
		}
		for _, osPath := range []string{c.toOSPath(to), c.toOSPathMeta(to)} {
			if err := os.Remove(osPath); err != nil && !os.IsNotExist(err) {
				return false, err
			}
		}
		fs.Infof(to, "vfs cache: finished an interrupted rename from %q", from)
	}
	return false, os.Remove(record)
}

// hasMoved reports whether the file of a record from RecordMove has its new name
// on the remote.
func (c *Cache) hasMoved(info Info) (bool, error) {
	ctx := context.WithoutCancel(c.ctx)
	_, err := c.fremote.NewObject(ctx, info.MoveFrom)
	if err == nil {
		return false, nil
	} else if !errors.Is(err, fs.ErrorObjectNotFound) {
		return false, err
	}
	o, err := c.fremote.NewObject(ctx, info.MoveTo)
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if version := fs.Fingerprint(ctx, o, c.opt.FastFingerprint); !sameVersion(info.Fingerprint, version) {
		return false, fmt.Errorf("the remote has version %q of it and not %q", version, info.Fingerprint)
	}
	return true, nil
}
