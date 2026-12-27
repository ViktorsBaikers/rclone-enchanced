package vfscache

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
)

// RecordMove has to be called before o moves on the remote from name to
// newName, if a rename in the cache follows with this pause. A file moves on the
// remote and then in the cache. If rclone is killed in between, the changes that
// wait for their upload would go to the wrong file: those of a replaced file over
// the one that took its place. So the next start checks how far the move came and
// finishes it. The same goes for a file on the remote that is replaced, as it is
// deleted before the move.
func (pause *Pause) RecordMove(name, newName string, o fs.Object, replaces bool) error {
	c := pause.c
	if len(pause.items) == 0 && !replaces || c.guarded() {
		return nil
	}
	info := Info{
		MoveCheck: true, Fingerprint: fs.Fingerprint(c.ctx, o, c.opt.FastFingerprint),
		Dirty: c.DirtyItem(name) != nil,
	}
	if info.Dirty {
		if err := c.checkRoom(clean(newName)); err != nil {
			return err
		}
	} else {
		c.makeRoom(newName)
	}
	if err := c.fillRecord(&info, clean(name), clean(newName)); err != nil {
		return err
	}
	record, err := (&Item{c: c})._record(info, true, "")
	pause.record = record
	return err
}

// checkRoom finds out whether a file in the cache can get newName, as long as the
// one on the remote has not moved.
func (c *Cache) checkRoom(newName string) error {
	c.makeRoom(newName)
	osPath, err := c.createItemDir(newName)
	if err != nil {
		return err
	}
	if fi, err := os.Lstat(osPath); err == nil && !fi.Mode().IsRegular() {
		return fmt.Errorf("vfs cache: something that is no file is in the way in the cache: %q", osPath)
	}
	return c.checkReserve()
}

// ReplacesUnknown reports whether the changes under name are to replace a file on
// the remote. The VFS may not know it if they were moved over it, with their
// directory, or are from an earlier run.
func (c *Cache) ReplacesUnknown(name string) bool {
	item := c.DirtyItem(name)
	if item == nil {
		return false
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	return !item.guardActive && item._replacesRemote()
}

// RecordDirMove is RecordMove for a directory. The record stays until Resume,
// as the files in it are renamed one by one. It is needed also if nothing waits,
// as a file can change during the rename. Then a kill has to find it, but the
// rename does not wait for the disk, which takes longer than all the rest.
func (pause *Pause) RecordDirMove(name, newName string) (err error) {
	c := pause.c
	if c.guarded() {
		return nil
	}
	c.makeRoom(newName)
	from, to := clean(name), clean(newName)
	for _, file := range c.below(from + "/") {
		if c.InUse(file) { // also without changes, as a program that has it open can make some
			if err = c.checkRoom(to + file[len(from):]); err != nil {
				return err
			}
		}
	}
	info := Info{MoveCheck: true, MoveDir: true}
	names := make([]string, len(pause.items))
	for i, item := range pause.items {
		names[i] = item.GetName()
	}
	if err = c.fillRecord(&info, clean(name), clean(newName), names...); err != nil {
		return err
	}
	pause.dirRecord, err = (&Item{c: c})._record(info, len(pause.items) > 0, "")
	return err
}

// dropRecord removes the record of RecordMove, if it is still there.
func (pause *Pause) dropRecord() {
	if pause != nil {
		pause.c.removeRecord(pause.record)
		pause.record = ""
	}
}

func (c *Cache) removeRecord(record string) {
	if record == "" {
		return
	}
	if err := os.Remove(record); err != nil && !os.IsNotExist(err) {
		fs.Errorf(c.fremote, "vfs cache: failed to remove the record of a rename: %v", err)
	}
}

// fillRecord makes info one of a move and notes which files it is of. Something
// that does not know the record may use the cache before the next start: an older
// rclone, or a mount of a directory of the remote. names are the files in a
// directory.
func (c *Cache) fillRecord(info *Info, from, to string, names ...string) (err error) {
	if info.MoveData, err = dataID(c.toOSPath(from)); err != nil {
		return fmt.Errorf("vfs cache: failed to record a move: %w", err)
	}
	if info.MoveOver, err = dataID(c.toOSPath(to)); err != nil {
		return fmt.Errorf("vfs cache: failed to record a move: %w", err)
	}
	info.MoveCache = c.number()
	info.MoveFrom, info.MoveTo, info.MoveSaved = from, to, make(map[string]savedState)
	for _, name := range append(names, from, to) {
		var saved Info
		if exists, _ := saved.read(c.toOSPathMeta(name)); exists {
			info.MoveSaved[name] = savedState{saved.ModTime, saved.Dirty}
		}
	}
	return nil
}

// sameFile reports whether nothing changed the file since the record in info was
// written. What the rclone that wrote it saved after that is no change.
func (c *Cache) sameFile(info Info, name string) bool {
	var saved Info
	if exists, err := saved.read(c.toOSPathMeta(name)); !exists || err != nil {
		return true
	}
	before, known := info.MoveSaved[name]
	return known && before.ModTime.Equal(saved.ModTime) && before.Dirty == saved.Dirty || saved.Run == info.Run
}

func (c *Cache) ignoreRecord(record string, info Info) error {
	fs.Logf(info.MoveTo, "vfs cache: not finishing an interrupted rename from %q, as the files were changed since", info.MoveFrom)
	return os.Remove(record)
}

// noData is the dataID of no file.
const noData = "none"

// number identifies the cache directory, "" if that is not known.
func (c *Cache) number() string {
	id, err := dataID(c.root)
	if err != nil {
		return ""
	}
	number, _, _ := strings.Cut(id, " ")
	return number
}

// wasCopied reports whether the cache was copied since the record in info was
// written, so that all files have new numbers.
func (c *Cache) wasCopied(info Info) bool {
	number := c.number()
	return number != "" && info.MoveCache != "" && number != info.MoveCache
}

// sameData reports whether two dataIDs are of the same file. In a copy of the
// cache its size and time tell that.
func sameData(a, b string, copied bool) bool {
	numberA, statA, _ := strings.Cut(a, " ")
	numberB, statB, _ := strings.Cut(b, " ")
	if copied {
		return statA == statB && (statA != "" || a == b)
	}
	return numberA == numberB
}

// recordSaved writes the record of a move of a saved item, over the one at
// record if that is set. It returns "" if there is no such item.
func (c *Cache) recordSaved(from, to, record string) (string, error) {
	var info Info
	if _, err := os.Stat(c.toOSPath(from)); err != nil {
		return "", nil
	}
	if exists, err := info.read(c.toOSPathMeta(from)); !exists || err != nil {
		return "", nil
	}
	if err := c.fillRecord(&info, from, to); err != nil {
		return "", err
	}
	info.UploadGeneration, info.UploadAdmission = "", nil // those are for the old name
	return (&Item{c: c})._record(info, true, record)
}

// moveSaved renames a saved item. After an interruption it can be called again.
func (c *Cache) moveSaved(ctx context.Context, from, to string) error {
	var info Info
	if _, err := info.read(c.toOSPathMeta(from)); err == nil && len(info.UploadAdmission) != 0 {
		record, err := c.recordSaved(from, to, "") // without it, as it is for the old name
		if err != nil {
			return err
		} else if record != "" {
			return c.finishMove(ctx, record)
		}
	}
	if _, err := c.createItemDir(to); err != nil {
		return err
	}
	if err := rename(c.toOSPath(from), c.toOSPath(to)); err != nil {
		return err
	}
	return os.Rename(c.toOSPathMeta(from), c.toOSPathMeta(to))
}

// finishDirMove goes on with the rename of a directory from RecordDirMove, if
// it has moved on the remote. Otherwise its files stay where they are.
func (c *Cache) finishDirMove(record string, info Info) error {
	ctx := context.WithoutCancel(c.ctx)
	_, err := c.fremote.List(ctx, info.MoveFrom)
	if moved := errors.Is(err, fs.ErrorDirNotFound); moved {
		if _, err = c.fremote.List(ctx, info.MoveTo); err == nil {
			var names []string
			err = c.walk(c.toOSPathMeta(info.MoveFrom), func(osPath string, fi os.FileInfo, name string) error {
				from, to := path.Join(info.MoveFrom, name), path.Join(info.MoveTo, name)
				if !fi.IsDir() && c.sameFile(info, from) && c.sameFile(info, to) {
					names = append(names, name)
				}
				return nil
			})
			if os.IsNotExist(err) {
				err = nil
			}
			for _, name := range names {
				var there Info
				if exists, readErr := there.read(c.toOSPathMeta(path.Join(info.MoveTo, name))); exists && (readErr != nil || there.Dirty) {
					err = errors.Join(err, fmt.Errorf("%q has changes of its own that are not uploaded", path.Join(info.MoveTo, name)))
					continue
				}
				err = errors.Join(err, c.moveSaved(ctx, path.Join(info.MoveFrom, name), path.Join(info.MoveTo, name)))
			}
		}
	}
	if err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
		fs.Errorf(info.MoveTo, "vfs cache: rclone ended while the directory %q was renamed to this. Files in it which are not uploaded may still be there: %v", info.MoveFrom, err)
	}
	return os.Remove(record)
}

// errMoveUnknown says that the remote did not tell whether a file moved. Until it
// does, the record stays and nobody can use the two files: changes of the replaced
// one could go over the other.
var errMoveUnknown = errors.New("rclone ended while the file was renamed and the remote does not tell whether that happened")

// moveCheckTimeout limits how long all records of moved files together can hold up
// the start.
var moveCheckTimeout = 10 * time.Second

func moveUnknown(err error) error {
	return fmt.Errorf("%w: %w", errMoveUnknown, err)
}

// isUnsettled reports whether name is one of a record for which finishMove
// returned errMoveUnknown.
func (c *Cache) isUnsettled(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c._isUnsettled(name)
}

// call with mu held
func (c *Cache) _isUnsettled(name string) bool {
	for _, names := range c.unsettled {
		if slices.Contains(names, name) {
			return true
		}
	}
	return false
}

// settleMoves tries to finish the moves with errMoveUnknown until all are done.
func (c *Cache) settleMoves(ctx context.Context) {
	for wait := time.Second; ; wait = min(2*wait, time.Minute) {
		c.mu.Lock()
		unsettled := maps.Clone(c.unsettled)
		c.mu.Unlock()
		if len(unsettled) == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		for record, names := range unsettled {
			err := c.finishMove(ctx, record)
			if errors.Is(err, errMoveUnknown) {
				fs.Debugf(c.fremote, "vfs cache: %v", err)
				continue
			} else if err != nil {
				fs.Errorf(c.fremote, "vfs cache: failed to finish an interrupted rename: %v", err)
			}
			c.mu.Lock()
			delete(c.unsettled, record)
			forget := c.forgetFn
			c.mu.Unlock()
			for _, name := range names {
				if forget != nil {
					forget(name)
				}
				if ctx.Err() != nil || c.isUnsettled(name) {
					continue // the next start or the end of the other move loads it
				}
				item, _ := c.get(name)
				if err := item.reload(ctx); err != nil {
					fs.Errorf(name, "vfs cache: failed to reload item: %v", err)
				}
			}
		}
	}
}

// checkRemoteMove looks whether the move of a record from RecordMove happened on
// the remote. If so it finishes it in the cache, or makes the record one that
// finishMove goes on with. Otherwise it removes the record.
func (c *Cache) checkRemoteMove(ctx context.Context, record string, info Info) (goOn bool, err error) {
	from, to := info.MoveFrom, info.MoveTo
	if !c.sameFile(info, to) {
		return false, c.ignoreRecord(record, info)
	}
	switch moved, err := c.hasMoved(ctx, info); {
	case errors.Is(err, errMoveUnknown):
		return false, err
	case err != nil:
		var old Info
		_, _ = old.read(c.toOSPathMeta(to))
		if !old.Dirty {
			break
		}
		// They may belong to a file that is gone, so they can not be sent.
		kept, keepErr := c.keepData(to)
		if keepErr != nil {
			return false, keepErr
		}
		fs.Errorf(to, "vfs cache: rclone ended while %q was renamed to this and it can not be finished: %v. Kept the changes that were not uploaded as %q", from, err, filepath.Base(kept))
	case moved:
		if fromID, err := dataID(c.toOSPath(from)); err != nil {
			return false, err
		} else if !sameData(fromID, info.MoveData, c.wasCopied(info)) && info.MoveData != noData || !c.sameFile(info, from) {
			if info.Dirty { // what moved is an old version of something that is gone
				return false, c.ignoreRecord(record, info)
			}
			return false, fmt.Errorf("%q was changed after it was renamed on the remote", from)
		}
		if saved, err := c.recordSaved(from, to, record); saved != "" || err != nil {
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
// on the remote. It moves the file if nothing has that name any more.
func (c *Cache) hasMoved(ctx context.Context, info Info) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, moveUnknown(err) // the pacer would wait before the request fails
	}
	src, err := c.fremote.NewObject(ctx, info.MoveFrom)
	if err == nil {
		// The file with the new name is deleted before the move. Go on if that
		// happened, or the name would be gone.
		dst, err := c.fremote.NewObject(ctx, info.MoveTo)
		if err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
			return false, moveUnknown(err)
		}
		if !sameVersion(info.Fingerprint, fs.Fingerprint(ctx, src, c.opt.FastFingerprint)) {
			if err == nil && !info.Dirty && sameVersion(info.Fingerprint, fs.Fingerprint(ctx, dst, c.opt.FastFingerprint)) {
				return false, errors.New("the remote has another file under the old name")
			}
			return false, nil
		} else if err == nil {
			return false, nil
		}
		if _, err = operations.Move(ctx, c.fremote, nil, info.MoveTo, src); err == nil {
			return true, nil
		}
		if _, lookupErr := c.fremote.NewObject(ctx, info.MoveFrom); lookupErr != nil {
			return false, moveUnknown(err)
		}
		fs.Errorf(info.MoveFrom, "vfs cache: rclone ended while this was renamed to %q, and that failed again: %v", info.MoveTo, err)
		return false, nil
	} else if !errors.Is(err, fs.ErrorObjectNotFound) {
		return false, moveUnknown(err)
	}
	o, err := c.fremote.NewObject(ctx, info.MoveTo)
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return false, nil
	} else if err != nil {
		return false, moveUnknown(err)
	}
	if version := fs.Fingerprint(ctx, o, c.opt.FastFingerprint); !sameVersion(info.Fingerprint, version) {
		var saved Info
		if exists, _ := saved.read(c.toOSPathMeta(info.MoveTo)); exists && saved.Fingerprint != "" && sameVersion(saved.Fingerprint, version) {
			return false, nil // it is still the file that was to be replaced
		}
		return false, fmt.Errorf("the remote has version %q of it and not %q", version, info.Fingerprint)
	}
	return true, nil
}
