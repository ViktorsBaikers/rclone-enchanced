package vfscache

import (
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/shirou/gopsutil/v4/host"
)

// bootID identifies this run of the machine. If it is unknown, it is another
// one in each process.
var bootID = sync.OnceValue(func() string {
	if id, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil && len(id) > 0 {
		return strings.TrimSpace(string(id))
	}
	if started, err := host.BootTime(); err == nil && started != 0 {
		return strconv.FormatUint(started, 10)
	}
	return uuid.NewString()
})

// splitFingerprint returns the parts of an fs.Fingerprint. Those which the
// remote does not have are empty.
func splitFingerprint(fingerprint string) (size, modTime, hash string) {
	size, modTime, _ = strings.Cut(fingerprint, ",")
	modTime, hash, _ = strings.Cut(modTime, ",")
	return size, modTime, hash
}

// sameVersion reports whether the fingerprints are of the same content.
func sameVersion(a, b string) bool {
	sizeA, modTimeA, hashA := splitFingerprint(a)
	sizeB, modTimeB, hashB := splitFingerprint(b)
	if hashA != "" && hashB != "" {
		return sizeA == sizeB && hashA == hashB
	}
	return sizeA == sizeB && modTimeA == modTimeB
}

// SameVersion reports whether a and b have the same content, as far as their
// remotes can tell without extra requests.
func SameVersion(ctx context.Context, a, b fs.Object) bool {
	return sameVersion(fs.Fingerprint(ctx, a, true), fs.Fingerprint(ctx, b, true))
}

// source is the object an item downloads from. The missing parts of a changed
// item must come from the version it was changed from, or the upload would be a
// mix of two versions.
type source struct {
	fs.Object
	item *Item
	size int64 // of the version a changed item needs, or -1
}

// _source returns the source for new downloaders.
//
// Call with the lock held.
func (item *Item) _source() source {
	size, ok := item._sourceEnd()
	if !ok {
		size = -1
	}
	return source{item.o, item, size}
}

// Size returns the size of the version which the item needs. The present object
// can be shorter, and what is behind its end would be taken for downloaded.
func (s source) Size() int64 {
	if s.size >= 0 {
		return s.size
	}
	return s.Object.Size()
}

// UnWrap returns the object, for what a wrapped remote can tell of it.
func (s source) UnWrap() fs.Object { return s.Object }

// Open opens the object after a check of its version.
func (s source) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	s.item.mu.Lock()
	fingerprint, clean := s.item.info.Fingerprint, !s.item.info.Dirty
	check := !clean && !s.item.unlinked && !s.item.guardActive && fingerprint != ""
	if o := s.item.o; clean && o != nil && o != s.Object && SameVersion(ctx, o, s.Object) {
		s.Object = o // it was stored again and can have another ID
	}
	lost := clean && s.item._isLost(s.Object)
	s.item.mu.Unlock()
	if lost {
		return nil, errLost
	}
	if check {
		o, err := s.item.c.fremote.NewObject(ctx, s.Remote())
		gone := errors.Is(err, fs.ErrorObjectNotFound)
		if ider, ok := s.Object.(fs.IDer); gone && ok && ider.ID() != "" {
			gone, err = !sameVersion(fingerprint, fs.Fingerprint(ctx, s.Object, true)), nil // the ID may find it
		} else if err == nil {
			gone = !sameVersion(fingerprint, fs.Fingerprint(ctx, o, s.item.c.opt.FastFingerprint))
		}
		if gone {
			return nil, fserrors.FatalError(errors.New("the remote no longer has the version of the file that was changed here"))
		} else if err != nil {
			return nil, err
		}
	}
	in, err := s.Object.Open(ctx, options...)
	if clean && errors.Is(err, fs.ErrorObjectNotFound) {
		s.item.mu.Lock()
		s.item.lost, s.item.lostUntil = s.Object, time.Now().Add(lostTime)
		s.item.mu.Unlock()
		return nil, errLost
	}
	return in, err
}

// lostTime is how long a version which the remote did not have is not asked for.
const lostTime = 10 * time.Second

// _isLost reports whether the remote did not have o a moment ago.
//
// Call with the lock held.
func (item *Item) _isLost(o fs.Object) bool {
	return o != nil && item.lost == o && time.Now().Before(item.lostUntil)
}

// errLost is an fs.ErrorContentLost: a program that reads the file gets an I/O
// error, and it is logged once.
var errLost = lostError{}

type lostError struct{}

func (lostError) Error() string {
	return "the file was replaced or deleted on the remote: what was not cached of this version can not be read any more"
}

func (lostError) Unwrap() error { return fs.ErrorContentLost }

// _sourceSize returns the size of the version which the missing parts come
// from, where o is the present object.
//
// Call with the lock held.
func (item *Item) _sourceSize(o fs.Object) int64 {
	if end, ok := item._sourceEnd(); ok {
		return end
	}
	return o.Size()
}

// _remoteName returns the name of the version that the item was changed from, which
// has the parts that are missing here.
//
// Call with the lock held.
func (item *Item) _remoteName() string {
	return cmp.Or(item.info.MovedTo, item.name)
}

// _sourceEnd returns how much of the start of a changed file can be from the
// version it was changed from, if that is known.
//
// Call with the lock held.
func (item *Item) _sourceEnd() (end int64, ok bool) {
	if !item.info.Dirty || item.guardActive {
		return 0, false
	}
	original, _, _ := splitFingerprint(item.info.Fingerprint)
	size, err := strconv.ParseInt(original, 10, 64)
	ok = err == nil && size >= 0
	if cut := item.info.SourceEnd; cut != nil && (!ok || *cut < size) {
		return *cut, true
	}
	return size, ok
}

// _setObject sets the object after its name or, if moved is false, its
// modification time changed. The fingerprint changes too, but not to the one of
// other content.
//
// Call with the lock held.
func (item *Item) _setObject(o fs.Object, moved bool) {
	previous := item.o
	item.o = o
	if o == nil {
		return
	}
	fingerprint := fs.Fingerprint(item.c.ctx, o, item.c.opt.FastFingerprint)
	if item.info.Fingerprint != "" {
		size, modTime, hash := splitFingerprint(item.info.Fingerprint)
		newSize, newModTime, newHash := splitFingerprint(fingerprint)
		if size != newSize || hash != "" && newHash != "" && hash != newHash {
			if previous != nil && !item.info.Dirty {
				item.o = previous // the handles go on with the version they have
			}
			return
		}
		if moved && !item.info.Dirty && (hash == "" || newHash == "") && modTime != newModTime {
			return // it can be another version of the same size
		}
	} else if !item.info.Dirty {
		return // nothing is known of the data
	} else if !item.guardActive {
		item.info.SourceEnd = new(int64) // a file made here
	}
	item.info.Fingerprint = fingerprint
}

// _distrust makes the first change of an item fetch the unchanged parts again
// if they are from an earlier run of the machine, as a power cut may have cost
// them data. The version may go from the remote before that is done, so it
// remembers which parts it had.
//
// Call with the lock held.
func (item *Item) _distrust() {
	if item.info.Boot != bootID() && !item.guardActive && item._replacesRemote() && len(item.info.Rs) > 0 {
		item.info.Distrusted, item.info.Rs = item.info.Rs, nil
	}
	item.info.Boot = bootID()
}

// _dropHoles makes a file without unsent changes forget the parts which never
// reached the disk before a crash of the machine: they are holes in the file and
// would read as zeros. It looks once in each run of the machine, before
// anything is added to the file.
//
// Call with the lock held.
func (item *Item) _dropHoles() {
	if item.info.Dirty || item.o == nil || item.info.Boot == bootID() || item.info.Checked == bootID() {
		return
	}
	found, err := withoutHoles(item.fd, item.info.Rs)
	if err != nil {
		fs.Debugf(item.name, "vfs cache: failed to look for holes in the cached data: %v", err)
		return
	}
	item.info.Checked = bootID()
	if lost := item.info.Rs.Size() - found.Size(); lost > 0 {
		fs.Logf(item.name, "vfs cache: %v of the cached data are not on the disk, as after a power cut: fetching them again", fs.SizeSuffix(lost))
		item.info.Rs = found
	}
}

// _trustAgain goes back to the parts from _distrust if the remote does not have
// their version any more. It reports whether it did.
//
// Call with the lock held. It may unlock.
func (item *Item) _trustAgain(ctx context.Context) bool {
	if len(item.info.Distrusted) == 0 {
		return false
	}
	name, fingerprint, renames := item._remoteName(), item.info.Fingerprint, item.renames
	var o fs.Object
	var err error
	unlockMutexForCall(&item.mu, func() { o, err = item.c.fremote.NewObject(ctx, name) })
	if item.renames != renames || len(item.info.Distrusted) == 0 {
		return false
	}
	if err == nil && sameVersion(fingerprint, fs.Fingerprint(ctx, o, item.c.opt.FastFingerprint)) || err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
		return false
	}
	fs.Errorf(name, "vfs cache: the remote no longer has the version that was changed here, using the cached copy of the unchanged parts, which are from before a restart of the machine")
	for _, r := range item.info.Distrusted {
		r.Clip(item.info.Size)
		if !r.IsEmpty() {
			item.info.Rs.Insert(r)
		}
	}
	item.info.Distrusted = nil
	if err := item._save(); err != nil {
		fs.Errorf(name, "vfs cache: %v", err)
	}
	return true
}
