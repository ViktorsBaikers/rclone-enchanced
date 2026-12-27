package vfscache

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/file"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/lib/transform"
	"github.com/rclone/rclone/vfs/vfscache/downloaders"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/shirou/gopsutil/v4/host"
)

// NB the order of the locks is at the top of cache.go. Care is needed if Item
// calls Cache.
//
// A lot of the Cache methods do not require locking, these include
//
// - Cache.toOSPath
// - Cache.toOSPathMeta
// - Cache.createItemDir
// - Cache.objectFingerprint
// - Cache.AddVirtual

// NB Item and downloader are tightly linked so it is necessary to
// have a total lock ordering between them. downloader.mu must always
// be taken before Item.mu. downloader may call into Item but Item may
// **not** call downloader methods with Item.mu held

// NB Item and writeback are tightly linked so it is necessary to
// have a total lock ordering between them. writeback.mu must always
// be taken before Item.mu. writeback may call into Item but Item may
// **not** call writeback methods with Item.mu held

// LL Item reset is invoked by cache cleaner for synchronous recovery
// from ENOSPC errors. The reset operation removes the cache file and
// closes/reopens the downloaders.  Although most parts of reset and
// other item operations are done with the item mutex held, the mutex
// is released during fd.WriteAt and downloaders calls. We use preAccess
// and postAccess calls to serialize reset and other item operations.

// Item is stored in the item map
//
// The Info field is written to the backing store to store status
type Item struct {
	// read only
	c                 *Cache                   // cache this is part of
	mu                sync.Mutex               // protect the variables
	mutation          sync.Mutex               // serialize marker-through-clear local mutation across handles
	cond              sync.Cond                // synchronize with cache cleaner
	name              string                   // name in the VFS
	opens             int                      // number of times file is open
	downloaders       *downloaders.Downloaders // a record of the downloaders in action - may be nil
	o                 fs.Object                // object we are caching - may be nil
	fd                *os.File                 // handle we are using to read and write to the file
	info              Info                     // info about the file to persist to backing store
	writeBackID       writeback.Handle         // id of any writebacks in progress
	pendingAccesses   int                      // number of threads - cache reset not allowed if not zero
	modified          bool                     // set if the file has been modified since the last Open
	beingReset        bool                     // cache cleaner is resetting the cache file, access not allowed
	graceTimer        *time.Timer              // timer for delayed close after grace period
	closing           chan struct{}            // non-nil while a grace-period close is tearing the handle down, closed when done
	fetching          sync.WaitGroup           // uploads which fetch missing parts, none starts after the cancel of the cache
	shrinking         bool                     // Truncate has begun, the file still has its old end
	admissionChanging bool                     // old writer is being canceled before new intent
	admissionErr      error                    // retain uncertain metadata instead of deleting data
	admissionUnsaved  bool                     // retry only failed journal saves before admission
	admissionFrozen   bool                     // a further write must not reuse admitted content
	incompleteLogged  bool                     // the missing remote source of a partial item was reported
	metaUnreadable    bool                     // unguarded metadata could not be read and is not yet resolved
	writeWasDirty     bool
	storeCancel       context.CancelFunc
	storeDone         chan struct{}
	guardActive       bool // the remote requires guarded writes
	guardJournal      *fs.GuardedWriteJournal
	guardHeld         string       // sticky non-runnable reason
	mutationUncertain bool         // a local mutation marker outlived its data sync
	renames           int          // number of renames, which replace the downloaders
	unlinked          bool         // the name was removed or taken by another item
	aside             string       // where the data of the open file is while something is in the way of its name, see _setAside
	left              bool         // another file has got the name, see Leave
	stale             error        // unlinked while it is open, and why a write would be lost
	lost              fs.Object    // the remote does not have this version of the file any more
	lostUntil         time.Time    // when to ask for it again, as it can come back from the trash
	mayReplace        bool         // dirty and renamed, sent before or from an earlier run, so it can replace a remote file unknown here
	completing        bool         // opened by the upload to fetch missing ranges
	pause             *Pause       // this has set admissionChanging
	handles           int          // file handles that hold the item, opened or not
	owner             any          // the file of the first of these handles
	waited            bool         // changed in an earlier run and not since, see _compareWithRemote
	compared          time.Time    // when it was compared with the remote last
	unlike            string       // version on the remote which has other contents than the file, see _storedAs
	hashed            string       // hash of the contents at hashedAt, see _storedAs
	hashedAt          int64        // item.changes at that time
	uploads           int          // number of finished uploads
	saves             int          // number of saves of the metadata
	savedRead         int64        // how much of the file was present at the last of them
	changes           int64        // number of changes of the data
	synced            int64        // of these, the number which is on the disk
	syncErr           error        // the last failure to sync the data, for the next fsync of a program
	syncFailed        bool         // a sync of the data failed, and the next one says nothing about what was lost then
	savedInfo         *Info        // what the metadata of a changed file on the disk is
	savedSynced       bool         // whether a power cut leaves savedInfo there
	loadedInfo        *Info        // what it was at the start, until the first save
	rangeSaves        int          // immediate saves of written ranges since the file was opened
	saveTimer         *time.Timer  // pending save of written ranges
	writing           ranges.Range // where a write is under way, which a download must not touch
	changed           ranges.Range // what the change that is under way wrote, for _saveRanges
	disk              sync.RWMutex // read locked by saveRead and downloads while they write without mu, see _waitDisk
	savingRead        bool         // saveRead is at work
	cuts              int64        // number of times the size of the file was set
	heldSize          string       // of the file when it was found cut off, until that is over
	saidHeld          bool         // said that a write did not end that
	filled            int64        // zeros of such a file that a program has replaced since
	wrote             bool         // a program has written to the file since it was cut to nothing
}

// Info is persisted to backing store
type Info struct {
	ModTime          time.Time       // last time file was modified
	ATime            time.Time       // last time file was accessed
	Size             int64           // size of the file
	Rs               ranges.Ranges   // which parts of the file are present
	Fingerprint      string          // fingerprint of remote object
	Dirty            bool            // set if the backing file has been modified
	SourceEnd        *int64          `json:",omitempty"` // from here on a changed file has nothing of its remote version, nil if it was never cut
	Changed          time.Time       `json:",omitzero"`  // last time the data was changed here, whatever ModTime was set to
	Unclosed         bool            `json:",omitempty"` // changed by a program that had not closed it yet
	CutOff           bool            `json:",omitempty"` // a stop cut it off, see _checkCutOff
	CutAt            int64           `json:",omitempty"` // size of the file then, without zeros added since, or -1 if parts were missing, see _rewritten. Without CutOff it is an edit in place, see _isCutOff
	Lost             bool            `json:",omitempty"` // the missing parts can have been written, and the machine has lost them
	Legacy           bool            `json:",omitempty"` // changed by rclone 1.76.1 only
	Boot             string          `json:",omitempty"` // run of the machine in which the data was written, or of the oldest part
	Checked          string          `json:",omitempty"` // run of the machine in which _dropHoles looked at the data
	Run              string          `json:",omitempty"` // run of the cache which saved this, not set in an Item
	Synced           time.Time       `json:",omitzero"`  // when this was saved, if the data was on the disk then, not set in an Item
	Distrusted       ranges.Ranges   `json:",omitempty"` // which parts were present before _distrust
	UploadGeneration string          `json:",omitempty"`
	UploadAdmission  json.RawMessage `json:",omitempty"` // validate only through the optional store
	UploadGuard      json.RawMessage `json:",omitempty"` // versioned guarded write journal
	MutationMarker   string          `json:",omitempty"` // generation of in-flight local mutation
	GuardHold        string          `json:",omitempty"` // sticky non-runnable reason
	Conflict         bool            `json:",omitempty"` // the remote refused the changes, as it has another file with this name
	MovedTo          string          `json:",omitempty"` // name of the remote file with the parts that are missing here, if a rename took only that along
	MoveFrom         string          `json:",omitempty"` // in a record of a move only: names of the file
	MoveTo           string          `json:",omitempty"`
	MoveDir          bool            `json:",omitempty"` // the record is of a directory
	MoveCheck        bool            `json:",omitempty"` // the record is from before the file moved on the remote
	MoveData         string          `json:",omitempty"` // dataID of the file at MoveFrom
	MoveOver         string          `json:",omitempty"` // dataID of the file at MoveTo, if it has not moved there yet
	MoveCache        string          `json:",omitempty"` // number of the cache directory, which a copy of the cache changes
	// what the metadata was when the record was written, by name
	MoveSaved map[string]savedState `json:",omitempty"`
}

// savedState is what changes in the metadata with the contents of a file, or
// when they are uploaded.
type savedState struct {
	ModTime time.Time
	Dirty   bool
}

// ResetResult reports the actual action taken in the Reset function and reason
type ResetResult int

// Constants used to report actual action taken in the Reset function and reason
const (
	SkippedDirty         ResetResult = iota // Dirty item cannot be reset
	SkippedPendingAccess                    // Reset pending access can lead to deadlock
	SkippedEmpty                            // Reset empty item does not save space
	SkippedGrace                            // Item is in grace period, treat as in-use
	RemovedNotInUse                         // Item not used. Remove instead of reset
	ResetFailed                             // Reset failed with an error
	ResetComplete                           // Reset completed successfully
)

func (rr ResetResult) String() string {
	return [...]string{"Dirty item skipped", "In-access item skipped", "Empty item skipped",
		"Grace period item skipped", "Not-in-use item removed", "Item reset failed", "Item reset completed"}[rr]
}

// clean the item after its cache file has been deleted
func (info *Info) clean() {
	*info = Info{Boot: bootID()}
	info.ModTime = time.Now()
	info.ATime = info.ModTime
}

var (
	errCutOff           = errors.New("vfs cache: rclone or the machine stopped before this file was written in full")
	errHeldCutOff error = &writeback.HeldError{Reason: errCutOff.Error()}
	errUnlinked         = errors.New("vfs cache: file was removed or replaced before this handle used it")
	errStale            = errors.New("vfs cache: file was replaced on the remote while it was open")
	errLeftBehind       = errors.New("vfs cache: file was renamed while it was open, but its cached data could not follow: open it again to change it")
)

// fsync is replaced in tests.
var fsync = (*os.File).Sync

// writeDownload writes what was downloaded. It is replaced in tests.
var writeDownload = (*os.File).WriteAt

// StoreFn is called back with an object after it has been uploaded
type StoreFn func(fs.Object)

// newItem returns an item for the cache
func newItem(c *Cache, name string) (item *Item) {
	now := time.Now()
	item = &Item{
		c:    c,
		name: name,
		info: Info{
			ModTime: now,
			ATime:   now,
		},
	}
	item.cond = sync.Cond{L: &item.mu}
	// check the cache file exists
	osPath := c.toOSPath(name)
	fi, statErr := os.Stat(osPath)

	// Try to load the metadata
	exists, err := item.load()
	item.mayReplace = exists && item.info.Dirty
	rebooted, synced := item.info.Boot != bootID(), item.info.Synced
	item.info.Synced = time.Time{}
	fromOlder := item.info.Legacy && item.info.Boot == "" // for the first time
	if !exists || item.info.Dirty {
		item.info.Boot = bootID() // the data of a changed file was synced before the metadata
	}
	if !exists {
		item._removeFile("metadata doesn't exist")
	} else if err != nil {
		// Uncertain metadata may contain the only selected remote admission.
		item.info.Dirty = true
		item.admissionErr = err
	}
	if exists {
		item.changes++ // of an earlier run
	}
	guarded := c.guarded()
	item.waited = item.mayReplace && !guarded
	if statErr != nil && exists {
		missing := os.IsNotExist(statErr) && !guarded
		if item.info.Dirty && missing {
			item._dataMissing()
			err = nil
		} else if item.info.Dirty || len(item.info.UploadAdmission) != 0 && !missing {
			item.info.Dirty = true
			item.admissionErr = fmt.Errorf("vfs cache: retaining unavailable dirty source: %w", statErr)
		} else if os.IsNotExist(statErr) {
			item._removeMeta("clean cache file doesn't exist")
		} else {
			item.remove(fmt.Sprintf("failed to stat clean cache file: %v", statErr))
		}
	}

	// The close sets the time of the data file to ModTime.
	later := statErr == nil && fi.ModTime().After(item.info.ModTime) && fi.ModTime().After(cmp.Or(item.info.Changed, item.info.ATime))
	if !guarded && item.info.Dirty && item.info.Fingerprint == "" {
		// It never had a remote version, so all that is in the file was written
		// here, whatever a kill kept from the metadata.
		item.info.SourceEnd = new(int64)
	}

	// Get size estimate (which is best we can do until Open() called)
	if statErr == nil {
		if !guarded && err == nil && item.info.Dirty && fi.Size() < item.info.Size {
			err = &shortDataError{size: fi.Size(), recorded: item.info.Size}
		}
		if item.info.CutAt != 0 && fi.Size() > item.info.Size {
			item.info.Unclosed = true // a kill came before CutAt was saved
		}
		item.info.Size = fi.Size()
		recorded := item.info.Rs
		item.info.Rs = item.info.Rs.Intersection(ranges.Range{Pos: 0, Size: fi.Size()})
		if end, ok := item._sourceEnd(); ok && err == nil {
			if item.info.Legacy {
				started, err := host.BootTime()
				rebooted = err != nil || fi.ModTime().Before(time.Unix(int64(started), 0))
			}
			unsynced := rebooted && (synced.IsZero() || changeTime(fi).After(synced))
			if end == 0 || item.info.Legacy || item.info.CutOff {
				item._checkCutOff(osPath, fi, recorded, later, rebooted, unsynced)
			}
			if item.info.CutOff {
				// What is missing stays so.
			} else if end < item.info.Size {
				// Not all of it need be in the metadata, but it was all written here.
				item._written(end, item.info.Size-end)
			} else if end > item.info.Size {
				// A kill came between the cut and saving where it was.
				size := item.info.Size
				item.info.SourceEnd = &size
				if size == 0 { // a program was writing it anew
					item._checkCutOff(osPath, fi, recorded, later, rebooted, unsynced)
				}
			}
		}
	}
	if exists && err != nil {
		if guarded {
			fs.Errorf(name, "vfs cache: retaining unreadable metadata: %v", err)
		} else {
			item._unreadableMeta(err)
		}
	}
	// Unguarded legacy dirty metadata (no upload generation) uploads as upstream would.
	if !guarded && item.admissionErr == nil && item.info.Dirty && item.info.UploadGeneration == "" && len(item.info.UploadAdmission) == 0 {
		item._newUploadGeneration()
	}
	if guarded {
		item.guardActive = true
		item._loadGuard()
	} else if item.mayReplace && err == nil {
		// What was added here follows from what is on the disk.
		if item.info.Changed.IsZero() {
			item.info.Changed = item.info.ATime // older versions saved it with each change
		}
		info := item.info
		info.Rs = slices.Clone(info.Rs)
		item.loadedInfo = &info
		// These two do not follow from the disk at the next start, so they are saved.
		if later {
			item.info.Changed = fi.ModTime() // of the last write before a kill
		}
		if end, _ := item._sourceEnd(); item._isCutOff() {
			item.loadedInfo = nil // the close changes the time of the data
			if !item.info.CutOff {
				item.info.CutAt = item.info.Size
				item._logCutOff()
			}
		} else if later && (rebooted || item.info.Legacy) {
			fs.Logf(name, "vfs cache: rclone stopped before this file was closed, so it can be incomplete (%v)", fs.SizeSuffix(fi.Size()))
			item.loadedInfo = nil // saved in full, so it is said only once
		} else if fromOlder && end > 0 && item.info.SourceEnd == nil {
			fs.Logf(name, "vfs cache: rclone 1.76.1 changed this file (%v): if a program was editing it in place when rclone stopped, it has only a part of the changes, so compare it after the upload", fs.SizeSuffix(fi.Size()))
			item.loadedInfo = nil
		}
		if item.info.Changed.After(now) {
			item.info.Changed = now // the clock was wrong, or is
		}
	}
	return item
}

// _checkCutOff looks for a file that rclone or the machine stopped in the middle
// of writing, as far as the disk tells. An upload would only do harm, so it is not
// sent until a program has written it again. later says that its data is younger
// than its metadata, rebooted that the machine has started since, and unsynced that
// nothing says that the data was on the disk then. recorded are the parts in the
// metadata, also those behind the end of the file. A program can have left out the
// missing parts, but without a sync nothing tells that from a power cut: a start
// changes the times of all files here.
//
// Call with the lock held.
func (item *Item) _checkCutOff(osPath string, fi os.FileInfo, recorded ranges.Ranges, later, rebooted, unsynced bool) {
	info := &item.info
	end, _ := item._sourceEnd() // if it is not 0, the remote has the rest
	unclosed := info.Unclosed && end == 0
	beyond, gap := false, false
	if info.Legacy {
		// rclone 1.76.1 saves the parts only at the close. At each start it opens and
		// closes the file, which sets the size and the time to those of the file and
		// the metadata, but keeps the parts.
		unclosed = end == 0 && (later || len(recorded) == 0 && !fi.ModTime().Equal(info.ModTime))
		gap = info.Size > end && !recorded.Present(ranges.Range{Pos: end, Size: info.Size - end})
		beyond = len(recorded) > 0 && recorded[len(recorded)-1].End() > info.Size
	}
	if !unclosed && !beyond && !gap && !info.CutOff && !unsynced {
		return
	}
	fd, err := os.Open(osPath)
	if err == nil {
		defer fs.CheckClose(fd, &err)
		var found ranges.Ranges
		found, err = withoutHoles(fd, ranges.Ranges{{Pos: 0, Size: info.Size}})
		missing := false
		for _, r := range info.Rs {
			missing = missing || unsynced && !found.Present(r)
		}
		if unsynced && !knowsHoles(fd) {
			item.c.noHoles.Do(func() {
				fs.Logf(nil, "vfs cache: the file system of the cache does not tell which data a power cut has cost, so files that are not uploaded yet are uploaded without this check")
			})
		} else if missing {
			unclosed = true
		}
		// It also records too much if a file was made longer, which leaves a hole at the end.
		gap = gap || beyond && (info.Size == 0 || found.Present(ranges.Range{Pos: info.Size - 1, Size: 1}))
		if gap && end > 0 {
			info.Unclosed = true // the remote has the start of it
		}
		unclosed = unclosed || gap && end == 0
		if err == nil && (unclosed || info.CutOff) {
			if info.CutAt == 0 || info.Unclosed { // else it was closed since then
				info.CutAt = info.Size
				if !found.Present(ranges.Range{Pos: 0, Size: info.Size}) {
					info.CutAt = -1
				}
			}
			info.CutOff, info.Rs = true, found
			info.Lost = info.Lost || info.Legacy || rebooted
			item._logCutOff()
		}
	}
	if err != nil {
		fs.Errorf(item.name, "vfs cache: failed to look for missing parts: %v", err)
	}
}

// _isCutOff reports whether a stop cut off the last writing of the file, which holds
// its upload until a program has written it again. An edit in place that was cut off
// has no missing parts, as the remote has them, but would leave a mix there.
//
// Call with the lock held.
func (item *Item) _isCutOff() bool {
	return item.info.CutOff || (item.info.CutAt != 0 || item.info.Unclosed && !item.modified) && !item.guardActive
}

// cutOffReason returns why the file is held if it was cut off, or "".
func (item *Item) cutOffReason() string {
	item.mu.Lock()
	defer item.mu.Unlock()
	if !item._isCutOff() {
		return ""
	}
	return errCutOff.Error()
}

// minFilled is more than the zeros that files have as room for tags, and than a tag
// at the end.
const minFilled = 1 << 20

// _rewritten reports whether a program has written a file that was cut off again: the
// parts that were missing are there, or it is longer than it was by minFilled. A cut
// to nothing takes CutAt back. Some programs write zeros first where the data will be,
// so what is missing can be zeros too. Other writes, as of a tag, do not make it
// complete, and nothing but that cut does for an edit in place, which can be a mix of
// two files however long it gets.
//
// Call with the lock held.
func (item *Item) _rewritten() bool {
	size, cutAt := item.info.Size, item.info.CutAt
	if !item.info.CutOff || !item._present() {
		return false
	}
	return cutAt <= 0 && size > cutAt || size-cutAt >= minFilled || item.filled >= minFilled
}

// _leftZeros is called when the file gets longer by the zeros from pos to end. In a
// file with CutOff they are missing parts, as it was not written in full before.
//
// Call with the lock held.
func (item *Item) _leftZeros(pos, end int64) {
	if !item.info.CutOff || item.info.CutAt == 0 && item.wrote { // or a program left them out in a new copy
		item._written(pos, end-pos)
	}
}

// fillsZeros reports whether b replaces nothing but zeros in the file.
func (item *Item) fillsZeros(b []byte, off int64) bool {
	old := make([]byte, len(b))
	n, _ := item.fd.ReadAt(old, off)
	zeros := make([]byte, len(b))
	return n == len(b) && bytes.Equal(old, zeros) && !bytes.Equal(b, zeros)
}

// _cutOffAdvice says how the file gets to the remote. A copy in the mount fails where
// parts are missing.
//
// Call with the lock held.
func (item *Item) _cutOffAdvice() string {
	advice := "copy it again, or if you know that it is complete, "
	if item.info.CutOff && !item._present() {
		return advice + fmt.Sprintf("copy %q to a place outside of the mount, and that copy over this file", item.c.toOSPath(item.name))
	}
	return advice + "copy it to another name and move that over it"
}

// _logWritten says what the writes to a file that was cut off have led to.
//
// Call with the lock held.
func (item *Item) _logWritten() {
	size := fs.SizeSuffix(item.info.Size)
	if item.heldSize == "" {
		return
	} else if !item._isCutOff() {
		fs.Logf(item.name, "vfs cache: this file was held as not complete (%v), but a program has gone on with it or written it again, so it is uploaded (%v)", item.heldSize, size)
		item.heldSize = ""
	} else if !item.saidHeld {
		fs.Logf(item.name, "vfs cache: this file is held as not complete (%v), and what a program has written now does not show that it is complete, so it is still not uploaded (%v): %s", item.heldSize, size, item._cutOffAdvice())
		item.saidHeld = true
	}
}

// _logCutOff says why the file is not uploaded.
//
// Call with the lock held.
func (item *Item) _logCutOff() {
	size, missing := item.info.Size, ""
	item.heldSize, item.saidHeld, item.filled = fs.SizeSuffix(size).String(), false, 0
	for _, part := range item.info.Rs.FindAll(ranges.Range{Pos: 0, Size: size}) {
		if len(missing) > 200 {
			missing += " and more"
			break
		} else if !part.Present && item.info.CutOff {
			missing += fmt.Sprintf(", bytes %d to %d are missing", part.R.Pos, part.R.End()-1)
		}
	}
	deleted := "; if the remote has a file with this name, deleting this one here also deletes that one"
	if item.info.Fingerprint != "" {
		missing += ", the remote keeps the version before it"
		deleted = "; deleting it here also deletes the version on the remote"
	}
	if !item.info.CutOff {
		deleted += "; a program was changing it in place, so its size does not show whether it is complete"
	}
	fs.Errorf(item.name, "vfs cache: rclone or the machine stopped before this file was written in full, so it is not uploaded (%v%s): %s%s", fs.SizeSuffix(size), missing, item._cutOffAdvice(), deleted)
}

// _dataMissing drops an unguarded dirty item whose data file is gone: there is
// nothing left to upload, and keeping the item would block its name for ever.
//
// Call with the lock held.
func (item *Item) _dataMissing() {
	fs.Errorf(item.name, "vfs cache: cached data file is missing, changes which were not uploaded are lost")
	item.info.clean()
	item.admissionErr = nil
	item._removeMeta("cached data file is missing")
}

// inUse returns true if the item is open or dirty
func (item *Item) inUse() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.opens != 0 || item.info.Dirty
}

// getDiskSize returns the size on disk (approximately) of the item
//
// We return the sizes of the chunks we have fetched, however there is
// likely to be some overhead which we are not taking into account.
func (item *Item) getDiskSize() int64 {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.info.Rs.Size()
}

// load reads an item from the disk or returns nil if not found
func (item *Item) load() (exists bool, err error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	created := item.info.ATime
	exists, err = item.info.read(item.c.toOSPathMeta(item.name)) // No locking in Cache
	if end, ok := item._sourceEnd(); ok && err == nil && item.info.Run == "" && item.info.Size < end && !item.c.guarded() {
		// rclone 1.76.1 cuts the file and then saves its size, but not that it was cut.
		size := item.info.Size
		item.info.SourceEnd = &size
	}
	if exists && item.info.Run == "" && item.info.Boot == "" && item.info.Changed.IsZero() && !item.info.ATime.Equal(created) { // it always saves that
		item.info.Legacy = item.info.Dirty
	}
	item.info.Run = ""
	return exists, err
}

// cutOffMark is a part without contents in front of the file.
var cutOffMark = ranges.Range{Pos: -1}

// addMarks marks a file that is not written in full, so that this is still known
// after another version was used in between. Those versions drop CutOff and Unclosed,
// but rclone 1.76.1 keeps the part until the file is cut to nothing, and the ones
// that know MutationMarker keep that until the file is written.
func (info *Info) addMarks() {
	if (info.CutOff || info.Unclosed || info.CutAt != 0) && len(info.UploadGuard) == 0 {
		info.Rs = append(ranges.Ranges{cutOffMark}, info.Rs...)
		info.MutationMarker = mutationMarkerPending
	}
}

// readMarks takes the marks off.
func (info *Info) readMarks() {
	marked := info.MutationMarker == mutationMarkerPending && len(info.UploadGuard) == 0
	if marked {
		info.MutationMarker = ""
	}
	if len(info.Rs) > 0 && info.Rs[0] == cutOffMark {
		marked, info.Rs = true, info.Rs[1:]
	}
	info.Unclosed = info.Unclosed || marked && info.Dirty && !info.CutOff && info.CutAt == 0
}

func (info *Info) read(osPathMeta string) (exists bool, err error) {
	in, err := file.Open(osPathMeta)
	if err != nil {
		if notExist(err) {
			return false, err
		}
		return true, fmt.Errorf("vfs cache item: failed to read metadata: %w", err)
	}
	defer fs.CheckClose(in, &err)
	decoder := json.NewDecoder(in)
	err = decoder.Decode(info)
	info.MoveFrom, info.MoveTo, info.MoveData, info.MoveSaved = "", "", "", nil
	info.MoveOver, info.MoveCache = "", ""
	if err != nil {
		return true, fmt.Errorf("vfs cache item: corrupt metadata: %w", err)
	}
	info.readMarks()
	// Those from _append. After a power cut the data of the ranges can be missing.
	for info.Boot == bootID() {
		var a appended
		if decoder.Decode(&a) != nil { // the end, or a write that was cut short
			break
		}
		info.Rs.Insert(a.Range)
		info.Unclosed = !a.Closed
	}
	return true, nil
}

// save writes an item to the disk
//
// call with the lock held
func (item *Item) _save() (err error) {
	return item._saveSynced(item._mustSync())
}

// _saveUnchanged is _save for when a file is opened or closed. If a program has
// not written to it, the metadata on the disk is still right, so a full disk does
// not matter. The next change saves first.
//
// call with the lock held
func (item *Item) _saveUnchanged() error {
	if item._isUnchanged() {
		// The start opens all queued files, so their syncs are left to the background.
		item.admissionUnsaved = true
		item.c.syncSoon(item)
		return nil
	}
	err := item._save()
	if item.info.Dirty && !item.modified && fserrors.IsErrNoSpace(err) {
		fs.Logf(item.name, "vfs cache: using the file without saving its metadata: %v", err)
		return nil
	}
	return err
}

// _replacesRemote reports whether an upload of the item can replace a file on
// the remote. A new file can not.
//
// call with the lock held
func (item *Item) _replacesRemote() bool {
	return item.o != nil || item.info.Fingerprint != "" || item.mayReplace
}

// _mustSync reports whether the metadata has to survive a power cut. Losing
// clean metadata costs a download, not data, and losing a new file costs what
// it costs on a local disk without a sync.
//
// call with the lock held
func (item *Item) _mustSync() bool {
	if item.guardActive || item.info.Dirty && item._replacesRemote() {
		return true
	}
	state, _ := item._admissionStateLocked()
	return state.RequestKey != ""
}

// _syncData writes the data of a file which is to replace a remote file to the
// disk with the mutex released, so that _save has little left to do.
//
// call with the lock held
func (item *Item) _syncData() (err error) {
	if item.unlinked || !item._replacesRemote() {
		return nil
	}
	return item._fsync(true)
}

// _unsynced reports whether the data can have changed since it was last written
// to the disk.
//
// call with the lock held
func (item *Item) _unsynced() bool {
	return item.changes != item.synced
}

// _fsync writes the data to the disk if it has changed, with the mutex released
// meanwhile if release is set.
//
// call with the lock held
func (item *Item) _fsync(release bool) (err error) {
	for item._unsynced() && !item.unlinked {
		changes, fd := item.changes, item.fd
		if fd == nil {
			fd, err = file.OpenFile(item.c.toOSPath(item.name), os.O_RDWR, 0) // Windows only syncs writable files
			if os.IsNotExist(err) {
				return nil
			} else if err != nil {
				return fmt.Errorf("vfs cache item: failed to open data to sync it: %w", err)
			}
			defer fs.CheckClose(fd, &err)
		}
		if release {
			unlockMutexForCall(&item.mu, func() { err = fsync(fd) })
		} else {
			err = fsync(fd)
		}
		if err == nil {
			item.synced = max(item.synced, changes)
			return nil
		} else if !errors.Is(err, os.ErrClosed) { // which is a close meanwhile
			item.syncFailed = true
			item.syncErr = fmt.Errorf("vfs cache item: failed to sync data: %w", err)
			return item.syncErr
		}
	}
	return nil
}

// _saveSynced is _save. With sync it returns when the metadata is on the disk.
//
// call with the lock held
func (item *Item) _saveSynced(sync bool) (err error) {
	if item.unlinked || item.aside != "" {
		return nil // the metadata path may belong to another item or can not be there
	}
	item._stopSaveTimer()
	defer func() { item.admissionUnsaved = err != nil }()
	if item.admissionErr != nil {
		return item.admissionErr
	}
	if sync && item.info.Dirty {
		// After a power cut the metadata must not name data as complete
		// which never reached the disk: it would replace the remote file.
		if err = item._fsync(false); err != nil {
			return err
		}
	}
	if !sync && item.info.Dirty && item.opens == 0 && (item._unsynced() || !item._isSaved(true)) {
		item.c.syncSoon(item)
	}
	if item._isSaved(sync) {
		return nil
	}
	item._waitDisk()
	tmp, err := item._writeInfo(item.info, sync)
	if err != nil {
		return err
	}
	if err = os.Rename(tmp, item.c.toOSPathMeta(item.name)); err != nil {
		return errors.Join(fmt.Errorf("vfs cache item: failed to replace metadata: %w", err), os.Remove(tmp))
	}
	item.saves++
	item._noteSaved(sync)
	return nil
}

// _writeInfo writes info to a temporary file.
//
// call with the lock held
func (item *Item) _writeInfo(info Info, sync bool) (tmp string, err error) {
	return item._infoWriter(info, sync)()
}

// _infoWriter returns _writeInfo for a call without the lock.
//
// call with the lock held
func (item *Item) _infoWriter(info Info, sync bool) func() (string, error) {
	info.Run = item.c.run
	info.addMarks()
	if !item._unsynced() && !item.syncFailed {
		info.Synced = time.Now()
	}
	// An open file without contents has none to lose, and each start can
	// hold up all who create files until the file system has committed.
	start := item.fd == nil || info.Size > 0 || item._replacesRemote()
	c := item.c
	return func() (tmp string, err error) {
		err = c.withReserve(func() error {
			tmp, err = c.writeInfo(info, sync, start)
			return err
		})
		return tmp, err
	}
}

// writeInfo writes info to a temporary file. Without sync, start makes the disk
// begin with it.
func (c *Cache) writeInfo(info Info, sync, start bool) (tmp string, err error) {
	if err = createDir(c.metaTmp); err != nil {
		return "", fmt.Errorf("vfs cache item: failed to create metadata temporary directory: %w", err)
	}
	out, err := os.CreateTemp(c.metaTmp, ".admission-*")
	if err != nil {
		return "", fmt.Errorf("vfs cache item: failed to write metadata: %w", err)
	}
	defer func() {
		if err != nil {
			_ = out.Close()
			_ = os.Remove(out.Name())
		}
	}()
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "\t")
	if err = encoder.Encode(info); err != nil {
		return "", fmt.Errorf("vfs cache item: failed to encode metadata: %w", err)
	}
	if sync {
		if err = fsync(out); err != nil {
			return "", fmt.Errorf("vfs cache item: failed to sync metadata: %w", err)
		}
	} else if start {
		startWrite(out)
	}
	if err = out.Close(); err != nil {
		return "", fmt.Errorf("vfs cache item: failed to close metadata: %w", err)
	}
	return out.Name(), nil
}

// _noteSaved remembers the metadata that is on the disk now.
//
// call with the lock held
func (item *Item) _noteSaved(synced bool) {
	item.savedInfo, item.loadedInfo = nil, nil
	item.savedRead = item.info.Rs.Size()
	if item.info.Dirty {
		info := item.info
		info.Rs = slices.Clone(info.Rs)
		item.savedInfo, item.savedSynced = &info, synced
	}
}

// _isSaved reports whether the metadata of a changed file is on the disk
// already, and synced if that is asked for, so that opening and reading it
// costs neither saves nor syncs. The access time does not count, since the file
// does not expire.
//
// call with the lock held
func (item *Item) _isSaved(synced bool) bool {
	return item.savedInfo != nil && (item.savedSynced || !synced) && item._equalsInfo(item.savedInfo)
}

// _isNew reports whether there is nothing of the file yet, neither here nor on
// the remote. Its first save can wait for its first change.
//
// call with the lock held
func (item *Item) _isNew() bool {
	return !item.info.Dirty && item.info.Size == 0 && len(item.info.Rs) == 0 && !item._replacesRemote() && !item._mustSync()
}

// _isUnchanged reports whether a file with changes from an earlier run is still
// as it was at the start.
//
// call with the lock held
func (item *Item) _isUnchanged() bool {
	return item.loadedInfo != nil && item.info.Dirty && !item.modified && item._equalsInfo(item.loadedInfo)
}

// _equalsInfo compares the metadata without the access time and the run of the
// machine.
//
// call with the lock held
func (item *Item) _equalsInfo(saved *Info) bool {
	info := item.info
	info.ATime, info.Boot = saved.ATime, saved.Boot
	return reflect.DeepEqual(info, *saved)
}

const (
	saveInterval = time.Second // between saves of written ranges
	saveBurst    = 8           // saves of written ranges at once before that, for small edits
)

// _saveRanges saves the metadata after a write of a dirty item, at once or
// within saveInterval. Until then the range of the write follows the metadata,
// or a start after a kill would put the remote version over it.
//
// Call with the lock held.
func (item *Item) _saveRanges() error {
	if item.rangeSaves < saveBurst {
		item.rangeSaves++
		return item._save()
	}
	if item.saveTimer == nil {
		item.saveTimer = time.AfterFunc(saveInterval, item.saveDelayed)
	}
	if end, ok := item._sourceEnd(); ok && item.changed.Pos >= end {
		return nil // newItem knows
	}
	if item._append(appended{Range: item.changed}) != nil {
		return item._save()
	}
	return nil
}

// appended is what follows the metadata on the disk: the range of a write, or
// that a program has closed the file.
type appended struct {
	ranges.Range
	Closed bool `json:",omitempty"`
}

// Flush notes that a program has closed the file, before the program knows. The
// handle ends later, and a file which is complete must not count as cut off if
// rclone is killed in between. The next write takes it back.
func (item *Item) Flush() {
	item.mu.Lock()
	defer item.mu.Unlock()
	for item.admissionChanging {
		item.cond.Wait()
	}
	if !item.info.Unclosed || !item.info.Dirty || !item.modified || item.guardActive {
		return
	}
	if cutOff, cutAt, lost := item.info.CutOff, item.info.CutAt, item.info.Lost; (cutOff || cutAt != 0) && item._rewritten() {
		item.info.Unclosed, item.info.CutOff, item.info.CutAt, item.info.Lost = false, false, 0, false
		if item._save() != nil {
			item.info.Unclosed, item.info.CutOff, item.info.CutAt, item.info.Lost = true, cutOff, cutAt, lost
		}
	} else if item._append(appended{Closed: true}) == nil {
		item.info.Unclosed = false
	}
}

// _append adds to the metadata on the disk without a sync, which is enough for a
// kill.
//
// Call with the lock held.
func (item *Item) _append(a appended) (err error) {
	if item.unlinked {
		return nil
	}
	body, err := json.Marshal(a)
	if err != nil {
		return err
	}
	out, err := file.OpenFile(item.c.toOSPathMeta(item.name), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	defer fs.CheckClose(out, &err)
	_, err = out.Write(append(body, '\n'))
	return err
}

func (item *Item) saveDelayed() {
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.saveTimer == nil || item.c.ctx.Err() != nil {
		return
	}
	err := item._syncData()
	if err == nil && item.saveTimer != nil { // or it was saved meanwhile
		err = item._save()
	}
	if err != nil {
		fs.Errorf(item.name, "vfs cache: failed to save written ranges: %v", err)
	}
}

// Call with the lock held.
func (item *Item) _stopSaveTimer() {
	if item.saveTimer != nil {
		item.saveTimer.Stop()
		item.saveTimer = nil
	}
}

// _saveDirty saves the metadata so that it survives a power cut, before the
// first byte of a clean item changes.
//
// Call with the lock held.
func (item *Item) _saveDirty() error {
	if err := item._save(); err != nil || item.unlinked || !item._mustSync() {
		return err
	}
	if err := syncDir(filepath.Dir(item.c.toOSPathMeta(item.name))); err != nil {
		return fmt.Errorf("vfs cache item: failed to sync metadata directory: %w", err)
	}
	return nil
}

// truncate the item to the given size, creating it if necessary
//
// this does not mark the object as dirty
//
// call with the lock held
func (item *Item) _truncate(size int64) (err error) {
	if size < 0 {
		// FIXME ignore unknown length files
		return nil
	}

	// Use open handle if available
	fd := item.fd
	if fd == nil {
		// If the metadata says we have some blocks cached then the
		// file should exist, so open without O_CREATE
		oFlags := os.O_WRONLY
		if item.info.Rs.Size() == 0 {
			oFlags |= os.O_CREATE
		}
		osPath := item.c.toOSPath(item.name) // No locking in Cache
		fd, err = file.OpenFile(osPath, oFlags, 0600)
		if err != nil && os.IsNotExist(err) {
			// If the metadata has info but the file doesn't
			// not exist then it has been externally removed
			fs.Errorf(item.name, "vfs cache: detected external removal of cache file")
			item.info.Rs = nil      // show we have no blocks cached
			item.info.Dirty = false // file can't be dirty if it doesn't exist
			item._removeMeta("cache file externally deleted")
			fd, err = file.OpenFile(osPath, os.O_CREATE|os.O_WRONLY, 0600)
		}
		if err != nil {
			return fmt.Errorf("vfs cache: truncate: failed to open cache file: %w", err)
		}

		defer fs.CheckClose(fd, &err)

		err = file.SetSparse(fd)
		if err != nil {
			fs.Errorf(item.name, "vfs cache: truncate: failed to set as a sparse file: %v", err)
		}
	}

	// Check to see what the current size is, and don't truncate
	// if it is already the correct size.
	//
	// Apparently Windows Defender likes to check executables each
	// time they are modified, and truncating a file to its
	// existing size is enough to trigger the Windows Defender
	// scan. This was causing a big slowdown for operations which
	// opened and closed the file a lot, such as looking at
	// properties on an executable.
	fi, err := fd.Stat()
	if err == nil && fi.Size() == size {
		fs.Debugf(item.name, "vfs cache: truncate to size=%d (not needed as size correct)", size)
	} else {
		fs.Debugf(item.name, "vfs cache: truncate to size=%d", size)

		item._waitDisk()
		item.changes++
		item.cuts++
		err = fd.Truncate(size)
		if err != nil {
			return fmt.Errorf("vfs cache: truncate: %w", err)
		}
	}

	item.info.Size = size

	return nil
}

// Truncate the item to the current size, creating if necessary
//
// This does not mark the object as dirty.
//
// call with the lock held
func (item *Item) _truncateToCurrentSize() (err error) {
	size, err := item._getSize()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("truncate to current size: %w", err)
	}
	if size < 0 {
		// FIXME ignore unknown length files
		return nil
	}
	err = item._truncate(size)
	if err != nil {
		return err
	}
	return nil
}

// Truncate the item to the given size, creating it if necessary
//
// If the new size is shorter than the existing size then the object
// will be shortened and marked as dirty.
//
// If the new size is longer than the old size then the object will be
// extended and the extended data will be filled with zeros. The
// object will be marked as dirty in this case also.
func (item *Item) Truncate(size int64) (err error) {
	item.preAccess()
	defer item.postAccess()
	item.mutation.Lock()
	defer item.mutation.Unlock()
	item.mu.Lock()
	defer item.mu.Unlock()

	if item.fd == nil {
		return errors.New("vfs cache item truncate: internal error: didn't Open file")
	}
	if size < 0 {
		return nil
	}

	// Read old size
	oldSize, err := item._getSize()
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("truncate failed to read size: %w", err)
		}
		oldSize = 0
	}

	// A file which is shorter than its metadata says looks damaged at the next
	// start, so the metadata gets the new size first. The ranges follow later,
	// as the end stays cached until the file is cut.
	shrink, unclosed := size < oldSize && !item.guardActive, item.info.Unclosed
	missing := item.info.CutAt < 0 && !item._present()
	if shrink {
		item.info.Size, item.info.Unclosed = size, true
		item.shrinking = true
		defer func() { item.shrinking = false }()
	}
	begin := false
	if size != oldSize || item.o == nil {
		// A nonzero truncate preserves part of the original content, so the
		// complete original plaintext must be verified before it changes.
		begin, err = item._beginMutation(item.c.ctx, size != 0)
		if err == nil && shrink && (!begin || item.writeWasDirty) {
			err = item._save() // it was dirty already, so that did not save
		}
		if err != nil {
			item.info.Size, item.info.Unclosed = oldSize, unclosed
			if begin {
				err = errors.Join(err, item._finishWrite(begin, false))
			}
			return err
		}
	} else {
		return nil
	}
	err = item._truncate(size)
	if err != nil {
		item.info.Size, item.info.Unclosed = oldSize, unclosed
		return errors.Join(err, item._finishWrite(begin, false))
	}

	changed := true
	if size == 0 {
		item.info.CutOff = item.info.CutOff || item.info.CutAt != 0
		item.info.CutAt, item.info.Lost, item.wrote = 0, false, false
	}
	if end, ok := item._sourceEnd(); !item.guardActive && (!ok || size < end) {
		item.info.SourceEnd = &size
	}
	if size > oldSize {
		// Truncate extends the file in which case all new bytes are
		// read as zeros. In this case we must show we have written to
		// the new parts of the file.
		item._leftZeros(oldSize, size)
		item.changed = ranges.Range{Pos: oldSize, Size: size - oldSize}
	} else if size < oldSize {
		// Truncate shrinks the file so clip the downloaded ranges
		item.info.Rs = item.info.Rs.Intersection(ranges.Range{Pos: 0, Size: size})
		if missing && size > 0 && item._present() {
			item.info.CutAt = size // what was missing is cut off, not written
		}
	} else {
		changed = item.o == nil
	}
	err = item._finishWrite(begin, changed)
	if err == nil && shrink && !begin {
		err = item._save() // the next write may make it longer again
	}
	return err
}

// _stat gets the current stat of the backing file
//
// Call with mutex held
func (item *Item) _stat() (fi os.FileInfo, err error) {
	if item.fd != nil {
		return item.fd.Stat()
	}
	if item.unlinked {
		return nil, os.ErrNotExist // the path belongs to another item
	}
	osPath := item.c.toOSPath(item.name) // No locking in Cache
	return os.Stat(osPath)
}

// _getSize gets the current size of the item and updates item.info.Size
//
// Call with mutex held
func (item *Item) _getSize() (size int64, err error) {
	if item.shrinking || !item.writing.IsEmpty() {
		// The file still has to be cut, or WriteAt makes it longer right now
		// and compares with this size after it.
		return item.info.Size, nil
	}
	fi, err := item._stat()
	if err != nil {
		if os.IsNotExist(err) && item.o != nil {
			size = item.o.Size()
			err = nil
		}
	} else {
		size = fi.Size()
	}
	if err == nil {
		item.info.Size = size
	}
	return size, err
}

// GetName gets the vfs name of the item
func (item *Item) GetName() (name string) {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.name
}

// Unlinked reports whether the name was removed or taken by another item.
func (item *Item) Unlinked() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.unlinked
}

// GetSize gets the current size of the item
func (item *Item) GetSize() (size int64, err error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._getSize()
}

// _dataPath returns the path of the backing file.
//
// call with mutex held
func (item *Item) _dataPath() string {
	if item.aside != "" {
		return item.aside
	}
	return item.c.toOSPath(item.name) // No locking in Cache
}

// _exists returns whether the backing file for the item exists or not
//
// call with mutex held
func (item *Item) _exists() bool {
	if item.unlinked {
		return false // the path belongs to another item
	}
	fi, err := os.Stat(item._dataPath())
	return err == nil && !fi.IsDir() // which is only in the way
}

// Exists returns whether the backing file for the item exists or not
func (item *Item) Exists() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._exists()
}

// _dirty marks the item as changed and needing writeback. It returns an error
// only for a new file, which is not there then.
//
// call with lock held
func (item *Item) _dirty() error {
	isNew := item._isNew()
	item.info.ModTime = time.Now()
	item.info.ATime, item.info.Changed = item.info.ModTime, item.info.ModTime
	save := !item.info.Dirty
	begin, err := item._beginWrite()
	if err != nil {
		fs.Errorf(item.name, "vfs cache: failed to persist dirty marker: %v", err)
	} else if begin {
		if err := item._finishWrite(begin, true); err != nil && isNew {
			item.modified, item.info.Dirty = false, false
			return err
		} else if err != nil {
			fs.Errorf(item.name, "vfs cache: failed to save upload generation: %v", err)
		}
		save = false // the generation save was already attempted
	}
	item.info.Dirty = true
	if save {
		if err := item._save(); err != nil {
			fs.Errorf(item.name, "vfs cache: failed to save item info: %v", err)
		}
	}
	return nil
}

// Dirty marks the item as changed and needing writeback. It returns an error if
// a new file could not be created.
func (item *Item) Dirty() error {
	item.preAccess()
	defer item.postAccess()
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._dirty()
}

// IsDirty returns true if the item data is dirty
func (item *Item) IsDirty() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.info.Dirty
}

// Create the cache file and store the metadata on disk
// Called with item.mu locked
func (item *Item) _createFile(osPath string) (err error) {
	if item.fd != nil {
		return errors.New("vfs cache item: internal error: didn't Close file")
	}
	item.modified = false
	item.rangeSaves = 0
	// t0 := time.Now()
	// Use O_CREATE so the cache file is recreated if it has been removed
	// underneath us (e.g. _checkObject dropped a stale entry, or an external
	// deletion), rather than failing the open with a hard IO error.
	fd, err := file.OpenFile(osPath, os.O_RDWR|os.O_CREATE, 0600)
	// fs.Debugf(item.name, "OpenFile took %v", time.Since(t0))
	if err != nil {
		return fmt.Errorf("vfs cache item: open failed: %w", err)
	}
	err = file.SetSparse(fd)
	if err != nil {
		fs.Errorf(item.name, "vfs cache: failed to set as a sparse file: %v", err)
	}
	item.fd = fd

	if item._isNew() {
		return nil
	}
	err = item._saveUnchanged()
	if err != nil {
		closeErr := item.fd.Close()
		if closeErr != nil {
			fs.Errorf(item.name, "vfs cache: item.fd.Close: closeErr: %v", err)
		}
		item.fd = nil
		return fmt.Errorf("vfs cache item: _save failed: %w", err)
	}
	return err
}

// Open the local file from the object passed in.  Wraps open()
// to provide recovery from out of space error.
func (item *Item) Open(o fs.Object) (err error) {
	return item.openUnlessUploaded(o, -1)
}

// openUnlessUploaded is Open, but returns errUploaded if there were not that
// many uploads yet, as o may be from before the last one, or if other handles
// have another version than o open. -1 is for any number and any version.
func (item *Item) openUnlessUploaded(o fs.Object, uploads int) (err error) {
	for range fs.GetConfig(item.c.ctx).LowLevelRetries {
		item.preAccess()
		err = item.open(o, uploads)
		item.postAccess()
		if err == nil || err == errUploaded {
			break
		}
		name := item.GetName()
		fs.Errorf(name, "vfs cache: failed to open item: %v", err)
		if !fserrors.IsErrNoSpace(err) && err.Error() != "no space left on device" {
			fs.Errorf(name, "Non-out-of-space error encountered during open")
			break
		}
		item.c.KickCleaner()
	}
	return err
}

// Open the local file from the object passed in (which may be nil)
// which implies we are about to create the file
func (item *Item) open(o fs.Object, uploads int) (err error) {
	// defer log.Trace(o, "item=%p", item)("err=%v", &err)
	item.mu.Lock()
	defer item.mu.Unlock()

	// Wait for any in-progress grace-period close to finish so we start
	// from a fully closed item rather than racing the fd teardown.
	for item.closing != nil {
		closing := item.closing
		item.mu.Unlock()
		<-closing
		item.mu.Lock()
	}

	if uploads >= 0 && item.uploads != uploads {
		return errUploaded
	}
	if uploads >= 0 && item._hasOther(o) {
		return errUploaded // another handle was faster, see detachOther
	}
	if item.unlinked {
		return item._openUnlinked(o)
	}
	if errors.Is(item.admissionErr, errMoveUnknown) {
		return item.admissionErr
	}

	item.info.ATime = time.Now()

	osPath, err := item.c.createItemDir(item.name) // No locking in Cache
	if err != nil {
		return fmt.Errorf("vfs cache item: createItemDir failed: %w", err)
	}
	if err = item._putBack(); errors.Is(err, os.ErrNotExist) && item.opens == 0 && item.graceTimer != nil {
		item.aside = "" // the data is lost and nobody uses it, so it is fetched again below
	} else if err != nil {
		return err
	}

	version := item.info.Fingerprint
	err = item._checkObject(o)
	if err != nil {
		return fmt.Errorf("vfs cache item: check object failed: %w", err)
	}

	item.opens++
	if item.opens != 1 {
		return nil
	}
	if item.fd != nil && item.graceTimer == nil {
		return nil // the last close is not that far yet and leaves it open now
	}

	// Check if recovering from grace period (fd and downloaders still alive)
	if item.graceTimer != nil {
		item.graceTimer.Stop()
		item.graceTimer = nil
		// If the cache file still exists, reuse fd and downloaders.
		// _checkObject (called above) may have removed the cache
		// file if the remote fingerprint changed (e.g. modtime
		// changed during a rename/move). In that case we must
		// close the stale fd and fall through to _createFile.
		// The downloaders of another version would ask for an object that is gone.
		if item._exists() && (item.info.Dirty || version == "" || version == item.info.Fingerprint) {
			return nil
		}
		fs.Debugf(item.name, "vfs cache: cache file vanished during grace period, recreating")
		// The backing file is gone, so any ranges are invalid.
		item.info.Rs = nil
		// It also can't be dirty if the data no longer exists.
		item.info.Dirty = false
		if item.fd != nil {
			_ = item.fd.Close()
			item.fd = nil
		}
		if item.downloaders != nil {
			dls := item.downloaders
			item.downloaders = nil
			closing := make(chan struct{})
			item.closing = closing // another open waits, or it goes on without a file
			defer func() {
				item.closing = nil
				close(closing)
			}()
			unlockMutexForCall(&item.mu, func() { _ = dls.Close(nil) })
			if item.unlinked { // removed meanwhile, so the path is not ours
				item.opens--
				return item._openUnlinked(o)
			}
			if osPath, err = item.c.createItemDir(item.name); err != nil { // renamed meanwhile
				item.opens--
				return fmt.Errorf("vfs cache item: createItemDir failed: %w", err)
			}
		}
		// _checkObject sized the old fd, so size the new file here
		// or GetSize reads 0 and ReadAt returns unfetched zeros.
		if o != nil {
			err = item._truncate(o.Size())
		} else {
			err = item._truncateToCurrentSize()
		}
		if err != nil {
			item.opens--
			return fmt.Errorf("vfs cache item: recreate cache file failed: %w", err)
		}
	}

	err = item._createFile(osPath)
	if err != nil {
		if !item.info.Dirty && len(item.info.UploadAdmission) == 0 {
			item._remove("item.open failed on _createFile, remove clean cache data/metadata files")
		}
		item.fd = nil
		item.opens--
		return fmt.Errorf("vfs cache item: create cache file failed: %w", err)
	}
	item._dropHoles()

	// Unlock the Item.mu so we can call some methods which take Cache.mu
	item.mu.Unlock()

	// Ensure this item is in the cache. It is possible a cache
	// expiry has run and removed the item if it had no opens so
	// we put it back here. If there was an item with opens
	// already then return an error. This shouldn't happen because
	// there should only be one vfs.File with a pointer to this
	// item in at a time.
	err = item.c.put(item) // LOCKING in Cache method

	// Relock the Item.mu for the return
	item.mu.Lock()

	// Create the downloaders
	if item.o != nil && item.downloaders == nil && item.fd != nil {
		item.downloaders = downloaders.New(item.c.ctx, item, item.c.opt, item.name, item._source())
	}

	return err
}

// Calls f with mu unlocked, re-locking mu if a panic is raised
//
// mu must be locked when calling this function
func unlockMutexForCall(mu *sync.Mutex, f func()) {
	mu.Unlock()
	defer mu.Lock()
	f()
}

type nameTakenError struct{}

func (nameTakenError) Error() string        { return "the remote has another file with this name" }
func (nameTakenError) UploadConflict() bool { return true }

// Store stores the local cache file to the remote object, returning
// the new remote object. objOld is the old object if known.
//
// Call with lock held
func (item *Item) _store(ctx context.Context, storeFn StoreFn) error {
	for { // or it goes to the old name of the directory
		pause := item.c.pausedDir(item.name)
		if item.admissionChanging {
			pause = item.pause // on its way to the new name
		}
		if pause == nil || pause.dir == "" {
			break // whoever has the item without a directory may wait for the caller
		}
		unlockMutexForCall(&item.mu, func() {
			select {
			case <-pause.ended:
			case <-ctx.Done(): // the item has its new name, or the file changes
			case <-time.After(100 * time.Millisecond):
			}
		})
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	err := item._storeOnce(ctx, storeFn)
	if errors.Is(err, errAdmissionRenewed) {
		err = item._storeOnce(ctx, storeFn)
	}
	return err
}

func (item *Item) _storeOnce(ctx context.Context, storeFn StoreFn) (err error) {
	// defer log.Trace(item.name, "item=%p", item)("err=%v", &err)

	if item.unlinked || !item.info.Dirty {
		return nil // the changes went with the name, or another upload that waited too has sent them
	}
	generation := item.info.UploadGeneration
	var epoch uint64
	current := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if item.admissionChanging || item.info.UploadGeneration != generation {
			return errors.New("vfs cache: upload generation changed during writeback")
		}
		return nil
	}
	if err := current(); err != nil {
		return err
	}
	found, err := item._compareWithRemote(ctx)
	if err == nil {
		err = current()
	}
	if err != nil {
		return err
	}
	if err := item._completeFromRemote(ctx); err != nil {
		return err
	} else if err := current(); err != nil { // a rename that began meanwhile found no upload to stop
		return err
	}
	if item.storeCancel != nil {
		return errors.New("vfs cache: writeback already active")
	} else if !item.info.Dirty {
		return nil
	}
	if item.guardActive {
		if !item.mutationUncertain && item.guardHeld != "" && item.info.GuardHold == "" {
			// A memory-only hold waits for its background reconciliation.
			return &writeback.HeldError{Reason: item.guardHeld}
		}
		if item.mutationUncertain || item.guardHeld != "" {
			return item._holdLocked(item.guardHeld)
		}
		if item.guardJournal == nil || item.guardJournal.Generation != generation {
			return item._holdLocked("vfs cache: guarded journal is unavailable")
		}
		if item.info.MutationMarker != "" {
			return item._holdLocked("vfs cache: local mutation is unresolved")
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	item.storeCancel, item.storeDone = cancel, done
	defer func() {
		cancel()
		item.storeCancel, item.storeDone = nil, nil
		close(done)
	}()
	ctx = fs.WithUploadAdmissionStore(ctx, &itemAdmissionStore{item: item, generation: generation})
	if item.opens > 0 {
		// A download for a reader has changed the time of the data. The last close
		// sets it back, and the next attempt would not fit the upload that has begun.
		item._setModTime(item.info.ModTime)
	}
	// Transfer the temp file to the remote
	cacheObj, err := item.c.fcache.NewObject(ctx, item.name)
	if errors.Is(err, fs.ErrorObjectNotFound) && !item.guardActive {
		item._dataMissing()
		return nil
	}
	if err != nil {
		return fmt.Errorf("vfs cache: failed to find cache file: %w", err)
	}

	if cacheObj == nil {
		return errors.New("vfs cache: dirty source is unavailable")
	}
	if item.guardActive {
		// Prove the exact local plaintext and persist it before any send.
		journal := *item.guardJournal
		size := item.info.Size
		guard := item.c.fremote.(fs.GuardedWriteFs)
		// The installation fence is captured before the completing request.
		epoch = guardedNamespaceEpoch(item.c.fremote)
		state, ok := item._admissionStateLocked()
		// Only a new-file generation with no admitted request may adopt the
		// current incarnation: the server checks an empty slot live, but a
		// restore can repeat a frozen version's generation. A session stays
		// bound to the incarnation it was created under.
		refresh, _ := item.c.fremote.(fs.GuardedIncarnationFs)
		if !ok || state.RequestKey != "" || state.UploadID != "" || journal.AdmissionKey != "" || journal.SessionID != "" ||
			journal.Intent.Baseline.Kind != fs.GuardedBaselineAbsent || journal.Intent.Baseline.FileID != "" {
			refresh = nil
		}
		item.mu.Unlock()
		hash, proofErr := item.guardedLocalProof(ctx, guard, cacheObj, journal.Intent, size)
		incarnation := journal.Intent.RecoveryIncarnation
		if proofErr == nil && refresh != nil {
			incarnation, proofErr = refresh.GuardedRecoveryIncarnation(ctx)
		}
		item.mu.Lock()
		if proofErr != nil {
			if errors.Is(proofErr, fs.ErrGuardedConflict) || errors.Is(proofErr, fs.ErrGuardedHold) ||
				errors.Is(proofErr, fs.ErrGuardedProofUnavailable) {
				return item._holdLocked(guardedHoldReason(proofErr))
			}
			return proofErr
		}
		if err := current(); err != nil {
			return err
		}
		if state, ok := item._admissionStateLocked(); ok {
			journal.AdmissionKey, journal.SessionID = state.RequestKey, state.UploadID
		}
		journal.Intent.RecoveryIncarnation = incarnation
		journal.PlainSize = size
		journal.PlainHash = &hash
		item.guardJournal = &journal
		_ = item._saveGuardLocked()
		if saveErr := item._save(); saveErr != nil {
			return item._holdLocked("vfs cache: guarded proof save failed")
		}
		// The journal pins the name, so --name-transform must not change it.
		var ci *fs.ConfigInfo
		ctx, ci = fs.AddConfig(fs.WithGuardedWriteIntent(ctx, journal.Intent))
		ci.NameTransform = nil
	}
	name := item.name
	var stored fs.Object
	if state, _ := item._admissionStateLocked(); item.info.Conflict {
		// A rename has dropped the request which the remote refused, or the other
		// file is still there, unless it is what an upload of this one has stored.
		var there fs.Object
		unlockMutexForCall(&item.mu, func() { there, err = item.c.fremote.NewObject(ctx, name) })
		if err == nil && (state.RequestKey == "" || there.Size() != cacheObj.Size() ||
			there.ModTime(ctx).Sub(cacheObj.ModTime(ctx)).Abs() > item.c.fremote.Precision()) {
			if stored, err = item._storedAs(ctx, cacheObj, there); err != nil {
				return err
			} else if err := current(); err != nil {
				return err
			} else if stored == nil {
				return nameTakenError{}
			}
		} else if err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
			return fmt.Errorf("vfs cache: failed to look for another file with this name: %w", err)
		} else if err = current(); err != nil {
			return err
		}
	}
	o := item.o
	if o != nil && !item.guardActive && !transform.Transforming(ctx) &&
		operations.ToNormal(o.Remote(), true, false) != operations.ToNormal(name, true, false) {
		// Whoever opened the file got it before a directory above was renamed, and
		// the upload would create the old one again.
		if o = found; o == nil {
			unlockMutexForCall(&item.mu, func() { found, err = item.c.fremote.NewObject(ctx, name) })
			if err != nil && !errors.Is(err, fs.ErrorObjectNotFound) {
				return fmt.Errorf("vfs cache: failed to look for the file by its new name: %w", err)
			} else if err = current(); err != nil {
				return err
			}
		}
	}
	if o == nil {
		o = found
	}
	item.mayReplace = true // also if this fails or is canceled, the file can be on the remote
	unlockMutexForCall(&item.mu, func() {
		if stored == nil {
			o, err = operations.Copy(ctx, item.c.fremote, o, name, cacheObj)
			return
		}
		fs.Logf(name, "vfs cache: the remote has this file already, so it is not sent again")
		o = stored
		if modTime := cacheObj.ModTime(ctx); o.ModTime(ctx).Sub(modTime).Abs() > item.c.fremote.Precision() {
			if err = o.SetModTime(ctx, modTime); errors.Is(err, fs.ErrorCantSetModTime) || errors.Is(err, fs.ErrorCantSetModTimeWithoutDelete) {
				err = nil
			}
		}
	})
	if writeback.IsConflict(err) && item.c.ctx.Err() == nil && !item.guardActive && !item.info.Conflict && item.info.UploadGeneration == generation {
		item.info.Conflict = true
		if saveErr := item._save(); saveErr != nil {
			fs.Errorf(name, "vfs cache: failed to save an upload conflict: %v", saveErr)
		}
	}
	if _, aware := item.c.fremote.(fs.UploadAdmissionChecker); aware && ctx.Err() != nil && item.c.ctx.Err() == nil && !item.guardActive && !item.unlinked {
		// Such a remote returns an object with an ID only if it has stored the
		// file. The rename that canceled the upload has to move that one.
		if stored, ok := o.(fs.IDer); ok && stored.ID() != "" {
			item._noteStored(o, storeFn)
		}
	}
	if err := current(); err != nil {
		return err
	}
	if errors.Is(err, fs.ErrUploadAdmissionOutdated) && !item.guardActive {
		return cmp.Or(item._renewAdmission(ctx), errAdmissionRenewed)
	}
	if err != nil {
		if errors.Is(err, fs.ErrorCantUploadEmptyFiles) {
			fs.Errorf(name, "Writeback failed: %v", err)
			return nil
		}
		// The attempt identity must be durable before any outcome can hold it.
		item._syncGuardAttemptLocked()
		if item.guardActive && errors.Is(err, dircache.ErrNamespaceChanged) && !errors.Is(err, fs.ErrGuardedConflict) {
			return errGuardNamespaceMoved
		}
		if item.guardActive && (errors.Is(err, fs.ErrGuardedConflict) || errors.Is(err, fs.ErrGuardedHold) ||
			errors.Is(err, fs.ErrGuardedProofUnavailable)) {
			return item._holdLocked(guardedHoldReason(err))
		}
		return fmt.Errorf("vfs cache: failed to transfer file from cache to remote: %w", err)
	}
	item.o = o
	item._updateFingerprint()
	if item.guardActive {
		if err := item._recordGuardedReceipt(o, generation); err != nil {
			return err
		}
		// A receipt may only become a clean alias at the authoritative
		// destination; a moved fence re-proves the frozen intent first.
		intent, resultID := item.guardJournal.Intent, item.guardJournal.Receipt.ResultID
		if err := item._fenceGuardLocked(ctx, intent, resultID, &epoch); err != nil {
			return err
		}
		resolver, ok := item.c.fremote.(fs.GuardedAliasResolver)
		if !ok {
			return item._holdLocked("vfs cache: guarded alias cannot be resolved")
		}
		item.mu.Unlock()
		alias, aliasErr := resolver.ResolveGuardedAlias(ctx, intent)
		if aliasErr == nil {
			if aliasErr = item.c.AdoptAlias(item, alias); aliasErr != nil {
				aliasErr = errors.Join(aliasErr, fs.ErrGuardedConflict)
			}
		}
		item.mu.Lock()
		if aliasErr != nil {
			// Only a definitive answer holds; a transient lookup is retried.
			if !guardedDefinitive(aliasErr) {
				return aliasErr
			}
			return item._holdLocked(guardedMismatchReason(aliasErr, "vfs cache: guarded result could not be placed"))
		}
		if err := item._fenceGuardLocked(ctx, intent, resultID, &epoch); err != nil {
			return err
		}
	}

	// Persist success before StoreFn, but keep the item ineligible for removal
	// until the VFS callback returns.
	item.info.Dirty, item.info.Distrusted, item.info.Conflict, item.info.MovedTo = false, nil, false, ""
	err = item._save()
	diskFull := fserrors.IsErrNoSpace(err) && !item.guardActive
	if diskFull {
		// The file is on the remote, so the cache can do without it.
		item._removeMeta("uploaded with a full disk")
		err = nil
	}
	item.info.Dirty = true
	item.admissionUnsaved = true // a write from now on must save the flag first
	if err != nil {
		if item.guardActive {
			return item._holdLocked("vfs cache: completed receipt save failed")
		}
		return fmt.Errorf("vfs cache: failed to write clean metadata: %w", err)
	}
	if err := current(); err != nil {
		return err
	}
	// Write the object back to the VFS layer before we mark it as
	// clean, otherwise it will become eligible for removal which
	// can cause a deadlock
	if item.o != nil {
		fs.Debugf(item.name, "vfs cache: writeback object to VFS layer")
		// Write the object back to the VFS layer last with mutex unlocked
		o, size := item.o, item.info.Size
		item._noteStored(o, storeFn)
		if err := current(); err != nil {
			return err
		}
		// Until the VFS layer has it, a file can be opened with the replaced one.
		item.o, item.info.Size = o, size
	}

	// Show item is clean and is eligible for cache removal
	item.info.Dirty, item.waited, item.syncErr = false, false, nil
	item.uploads++
	item.admissionUnsaved = false
	item.incompleteLogged = false
	// Clean metadata was committed before exposing the result.
	if diskFull && item.opens == 0 {
		item.info.clean()
		item._removeFile("uploaded with a full disk")
	}

	return nil
}

// _noteStored tells the VFS layer the object of a file which was stored.
//
// Call with the lock held. It unlocks.
func (item *Item) _noteStored(o fs.Object, storeFn StoreFn) {
	name := item.name
	unlockMutexForCall(&item.mu, func() {
		if storeFn != nil {
			storeFn(o)
		}
		item.c.noteUploaded(name, o)
	})
}

// Store stores the local cache file to the remote object, returning
// the new remote object. objOld is the old object if known.
func (item *Item) store(ctx context.Context, storeFn StoreFn) (err error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._store(ctx, storeFn)
}

// Close the cache file
func (item *Item) Close(storeFn StoreFn) (err error) {
	// defer log.Trace(item.o, "Item.Close")("err=%v", &err)
	item.preAccess()
	defer item.postAccess()
	syncWriteBack := item.c.opt.WriteBack <= 0
	item.mu.Lock()
	defer item.mu.Unlock()

	item.info.ATime = time.Now()
	item.opens--

	if item.opens < 0 {
		return os.ErrClosed
	} else if item.opens > 0 {
		return nil
	}

	if item.unlinked && item.handles > 0 {
		return nil // other handles may still want the data, see ReleaseHandle
	}

	// opens == 0: check for grace period (only for non-dirty files,
	// dirty files need immediate close so writeback can proceed)
	gracePeriod := time.Duration(item.c.opt.HandleCaching)
	if gracePeriod > 0 && !item.info.Dirty {
		if item.downloaders != nil {
			go item.downloaders.Pause(time.Now()) // it needs locks which come before item.mu
		}
		item.graceTimer = time.AfterFunc(gracePeriod, item.closeAfterGrace)
		return nil
	}

	return item._actualClose(storeFn, syncWriteBack)
}

// closeAfterGrace is called by the grace timer to perform the actual close.
//
// Grace period only applies to non-dirty files, so storeFn (only
// needed for writeback) and syncWriteBack are not relevant.
func (item *Item) closeAfterGrace() {
	item.mu.Lock()
	defer item.mu.Unlock()
	defer vfscommon.RecoverPanic(item.name, nil)

	// Someone re-opened, another timer took over, or a reset
	// already cancelled the grace timer and cleaned up.
	if item.opens > 0 || item.graceTimer == nil {
		return
	}
	item.graceTimer = nil
	if item.unlinked && item.handles > 0 {
		return
	}
	err := item._actualClose(nil, false)
	if err != nil {
		fs.Errorf(item.name, "vfs cache: close after grace period failed: %v", err)
	}
}

// saveRead saves which parts of an open file are cached if that has changed
// since the last save, so that a kill does not cost them. It does not sync: a
// power cut costs at most another download, see _dropHoles. A busy disk can take
// seconds for it, so readers do not wait for that. A file with changes has its
// own saves.
func (item *Item) saveRead() {
	item.mu.Lock()
	defer item.mu.Unlock()
	for item.savingRead {
		item.cond.Wait()
	}
	if item.fd == nil || item.info.Rs.Size() == item.savedRead || item.info.Dirty || item._mustSync() ||
		item.unlinked || item.aside != "" || item.admissionChanging || item.admissionErr != nil {
		return
	}
	info, osPathMeta := item.info, item.c.toOSPathMeta(item.name)
	info.Rs = slices.Clone(info.Rs)
	item.savedInfo, item.loadedInfo, item.savedRead = nil, nil, info.Rs.Size()
	item.savingRead = true
	write := item._infoWriter(info, false)
	item.disk.RLock()
	var err error
	defer func() {
		item.savingRead = false
		item.cond.Broadcast()
	}()
	unlockMutexForCall(&item.mu, func() {
		defer item.disk.RUnlock()
		var tmp string
		if tmp, err = write(); err == nil {
			if err = os.Rename(tmp, osPathMeta); err != nil {
				err = errors.Join(err, os.Remove(tmp))
			}
		}
	})
	if err != nil {
		item.savedRead = -1
		fs.Errorf(item.name, "vfs cache: failed to save which parts are cached: %v", err)
		return
	}
	item.saves++
}

// _waitDisk waits for the writes to the disk which run without the lock. None
// can begin before the caller releases the lock. Everything has to call it
// before it changes the name, the size or the metadata, or writes data, which
// these writes would undo.
//
// Call with the lock held.
func (item *Item) _waitDisk() {
	item.disk.Lock()
	item.disk.Unlock() //nolint:staticcheck // only to wait
}

// inGrace reports whether nobody uses the item, but its file is not closed yet.
func (item *Item) inGrace() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.opens == 0 && (item.graceTimer != nil || item.closing != nil)
}

// endGrace closes an item in its grace period now, and waits for uploads which
// fetch missing parts. Later they would write their metadata over that of the
// next cache in the same directory. The cache has to be canceled.
func (item *Item) endGrace() {
	item.closeAfterGrace() // it takes the lock, so every upload that did not see the cancel is counted
	item.fetching.Wait()
	item.mu.Lock() // a close and an upload save with the lock held
	defer item.mu.Unlock()
	for item.closing != nil {
		closing := item.closing
		unlockMutexForCall(&item.mu, func() { <-closing })
	}
}

// _actualClose performs the actual close operations on the item.
//
// Call with item.mu held. May temporarily unlock item.mu.
func (item *Item) _actualClose(storeFn StoreFn, syncWriteBack bool) (err error) {
	opened := item.fd != nil
	// Update the size on close
	_, _ = item._getSize()

	// If the file is dirty ensure any segments not transferred
	// are brought in first.
	//
	// FIXME It would be nice to do this asynchronously however it
	// would require keeping the downloaders alive after the item
	// has been closed
	if item.info.Dirty && item.o != nil && !item._isCutOff() && !item.unlinked && !item.mutationUncertain && item.guardHeld == "" && !item.completing {
		if ensureErr := item._ensure(0, item.info.Size); ensureErr != nil {
			// The changes are kept and queued. The upload gets the rest.
			fs.Errorf(item.name, "vfs cache: failed to download missing parts of cache file, retrying before upload: %v", ensureErr)
		}
	}

	for item.closing != nil { // by the close of a handle which was opened meanwhile
		closing := item.closing
		unlockMutexForCall(&item.mu, func() { <-closing })
	}
	if item.opens > 0 || opened && item.fd == nil {
		return nil // opened again meanwhile, so a later close does the rest, or that has done it
	}

	// Accumulate and log errors
	checkErr := func(e error) {
		if e != nil {
			fs.Errorf(item.o, "vfs cache: item close failed: %v", e)
			if err == nil {
				err = e
			}
		}
	}

	// item.mu is dropped below while the fd is still open. Publish that a
	// close is in progress so a concurrent open waits rather than tripping
	// over the half-closed handle. Release the waiters however this ends: if
	// a panic in the backend is recovered, leaving item.closing open would
	// block every later open of this file forever.
	item.closing = make(chan struct{})
	closed := func() {
		if item.closing != nil {
			close(item.closing)
			item.closing = nil
		}
	}
	defer closed()

	// Close the downloaders. A reader which is still waiting may have made
	// new ones after a rename.
	for item.downloaders != nil {
		dls := item.downloaders
		item.downloaders = nil
		// FIXME need to unlock to kill downloader - should we
		// re-arrange locking so this isn't necessary?  maybe
		// downloader should use the item mutex for locking? or put a
		// finer lock on Rs?
		//
		// downloader.Write calls ensure which needs the lock
		// close downloader with mutex unlocked
		item.mu.Unlock()
		checkErr(dls.Close(nil))
		item.mu.Lock()
	}

	// close the file handle
	if item.fd == nil {
		checkErr(errors.New("vfs cache item: internal error: didn't Open file"))
	} else {
		if item.info.Dirty && !item._isUnchanged() {
			checkErr(item._syncData())
		}
		blocked := item._putBack()
		checkErr(item.fd.Close())
		item.fd = nil
		if blocked != nil {
			item._remove("something is in the way of its name")
			return err
		}
	}
	if item.modified {
		item.info.Unclosed = false
		if item._rewritten() {
			item.info.CutOff, item.info.CutAt, item.info.Lost = false, 0, false
		}
		item._logWritten()
	}
	closed()

	if item.unlinked {
		// The data went with the handle, so nothing is saved or uploaded
		item.info.clean()
		item.modified = false
		return err
	}

	// save the metadata once more since it may be dirty
	// after the downloader
	checkErr(item._saveUnchanged())

	// if the item hasn't been changed but has been completed then
	// set the modtime from the object otherwise set it from the info
	if item._exists() {
		if !item.info.Dirty && item.o != nil {
			item._setModTime(item.o.ModTime(item.c.ctx))
		} else {
			item._setModTime(item.info.ModTime)
		}
	}

	// upload the file to backing store if changed
	if item.info.Dirty && !item.completing {
		delay := item.c.opt.WriteBack
		if !item.modified {
			delay = fs.Duration(max(time.Until(item._writeBackExpiry()), 0).Round(time.Second))
		}
		fs.Infof(item.name, "vfs cache: queuing for upload in %v", delay)
		var storeErr error
		if syncWriteBack {
			// do synchronous writeback
			storeErr = item._store(item.c.ctx, storeFn)
			checkErr(storeErr)
		}
		if !syncWriteBack || storeErr != nil && !item.unlinked && item.opens == 0 { // or nobody would send it before the next close
			// asynchronous writeback
			item.c.writeback.SetID(&item.writeBackID)
			id, name, size, modified := item.writeBackID, item.name, item.info.Size, item.modified
			item.mu.Unlock()
			item.c.writeback.Add(id, name, size, modified, func(ctx context.Context) error {
				return item.store(ctx, storeFn)
			})
			item.mu.Lock()
		}
	}

	// mark as not modified now we have uploaded or queued for upload
	item.modified = false

	return err
}

// _writeBackExpiry returns when the last change of the data is old enough to be
// uploaded, which is in the past if rclone did not run then.
//
// Call with the lock held.
func (item *Item) _writeBackExpiry() time.Time {
	delay := time.Duration(item.c.opt.WriteBack)
	return time.Now().Add(min(delay-time.Since(item.info.Changed), delay))
}

// queueFromChange makes the delay of an item, which was put into the queue at the
// start, count from the last change of the file. Counted from the start, a file
// would never be uploaded if rclone is restarted more often than that.
func (item *Item) queueFromChange(id writeback.Handle) {
	item.mu.Lock()
	expiry := item._writeBackExpiry()
	item.mu.Unlock()
	_ = item.c.writeback.SetExpiry(id, expiry, 0) // it is not found if it was uploaded already
}

// reload is called with valid items recovered from a cache reload.
//
// If they are dirty then it makes sure they get uploaded.
//
// it is called before the cache has started so opens will be 0 and
// metaDirty will be false.
func (item *Item) reload(ctx context.Context) error {
	item.mu.Lock()
	dirty := item.info.Dirty
	guarded := dirty && item.guardActive
	item.mu.Unlock()
	if !dirty {
		return nil
	}
	if guarded {
		// Restart reconciliation owns eligibility for a guarded generation.
		// Nothing may be queued or sent before the journal is resolved.
		return nil
	}
	item.mu.Lock()
	unreadable, unlinked, name := item.metaUnreadable, item.unlinked, item.name
	item.mu.Unlock()
	if unlinked {
		return nil
	}
	if unreadable {
		return item.recoverUnreadableMeta(ctx)
	}
	store := item.admissionStore()
	ctx = fs.WithUploadAdmissionStore(ctx, store)
	cacheObj, err := item.c.fcache.NewObject(ctx, name)
	if err != nil {
		return fmt.Errorf("reload: dirty source is unavailable: %w", err)
	}
	if cacheObj == nil {
		return errors.New("reload: dirty source is unavailable")
	}
	ctx = fs.WithUploadAdmissionIntent(ctx, fs.UploadAdmissionIntent{
		Source: cacheObj, Destination: item.c.fremote, DestinationRemote: name,
	})
	fullRecovery, begun := false, false
	if _, aware := item.c.fremote.(fs.UploadAdmissionChecker); aware {
		state, err := store.LoadUploadAdmission(ctx)
		if err != nil {
			return errors.Join(fmt.Errorf("reload: upload journal is unavailable: %w", err), item.addVirtual())
		}
		item.mu.Lock()
		begun = state.RequestKey != ""
		fullRecovery = begun && len(state.Request) != 0 && state.IntentFingerprint != "" &&
			cacheObj.Size() == item.info.Size && item._present()
		item.mu.Unlock()
	}
	var obj fs.Object
	var lookupErr error
	if !fullRecovery {
		sourceRemote := cacheObj.Remote()
		lookupCtx := fs.WithUploadAdmissionDiscovery(ctx, cacheObj.Fs(), &sourceRemote)
		obj, lookupErr = item.c.fremote.NewObject(lookupCtx, name)
		if errors.Is(lookupErr, fs.ErrUploadAdmissionOutdated) {
			item.mu.Lock()
			err := item._renewAdmission(ctx)
			item.mu.Unlock()
			if err == nil {
				return item.reload(ctx)
			}
			lookupErr = &fs.UploadAdmissionError{Err: err}
		}
		if lookupErr != nil && (fs.IsUploadAdmissionError(lookupErr) || !errors.Is(lookupErr, fs.ErrorObjectNotFound)) {
			if proceed, err := item.lookupFailed(ctx, lookupErr); !proceed {
				return err
			}
			lookupErr = nil
		}
	}
	item.mu.Lock()
	renamed := item.name != name
	if !renamed && !begun && obj != nil {
		item._checkNewer(obj, false)
	}
	if obj != nil || errors.Is(lookupErr, fs.ErrorObjectNotFound) {
		item.compared = time.Now()
	}
	item.mu.Unlock()
	if renamed {
		return errors.New("reload: file was renamed meanwhile") // so that is not its object
	}
	// Full local recovery queues a transfer; only its session/body proof may acknowledge success.
	// open the file with the object (or nil)
	err = item.Open(obj)
	if err != nil {
		return err
	}
	if errors.Is(lookupErr, fs.ErrorObjectNotFound) {
		item.mu.Lock()
		if !item._isCutOff() && item.info.MovedTo == "" && !item._presentFrom(nil) && !(item._trustAgain(ctx) && item._presentFrom(nil)) {
			item._logIncomplete(ErrIncompleteSource) // the upload can be a day away
		}
		item.mu.Unlock()
	}
	// close the file to execute the writeback if needed
	err = item.Close(nil)
	if err != nil {
		return errors.Join(err, item.addVirtual()) // without write-back this was the upload
	}
	item.mu.Lock()
	id := item.writeBackID
	item.mu.Unlock()
	item.queueFromChange(id)
	err = item.addVirtual()
	if err != nil && ctx.Value(reloadRetryKey{}) == nil {
		go item.addVirtualLater(item.c.ctx) // not in syncWG: a listing can hang until the VFS has ended
	}
	return err
}

// _checkNewer holds the upload of a file which waited while rclone did not run if
// someone else has stored o since, which is a later version. sent says that an
// upload of this file has begun, so that o is not one which the file replaced.
//
// Call with the lock held.
func (item *Item) _checkNewer(o fs.Object, sent bool) {
	f, ctx := item.c.fremote, item.c.ctx
	if item.info.Legacy && item.info.Size == 0 && o.Size() > 0 {
		// After a hard stop rclone 1.76.1 leaves the same as of a file which was emptied.
		item.info.CutOff = true
		item._logCutOff()
		return
	}
	last := item.info.ModTime
	if !item.info.Legacy && item.info.Changed.After(last) || item.info.Legacy && item.info.Fingerprint == "" {
		last = item.info.Changed
	}
	// Without a fingerprint a rename can have put the file over this version, and
	// only what is known of the time of the last start tells more.
	replaced := item.info.Fingerprint == "" && (item.info.Legacy || sent) ||
		item.info.Fingerprint != "" && !sameVersion(item.info.Fingerprint, fs.Fingerprint(ctx, o, item.c.opt.FastFingerprint))
	if replaced && o.ModTime(ctx).After(last.Add(f.Precision())) {
		item.info.Conflict = true
	}
	if item.info.Conflict && !item._canCompare(o) {
		item._logNameTaken(o)
	}
}

// _canCompare reports whether the contents of the file have to be compared with o
// to tell whether o is what an upload of it has stored before a kill.
//
// Call with the lock held.
func (item *Item) _canCompare(o fs.Object) bool {
	return item.c.hashType != hash.None && item._present() && item.info.Size == o.Size()
}

// _storedAs returns what the remote has now instead of o if that has the contents of
// cacheObj, the data of the file, or nil. Without the hash of both there is no proof.
//
// Call with the lock held. It unlocks.
func (item *Item) _storedAs(ctx context.Context, cacheObj, o fs.Object) (stored fs.Object, err error) {
	if !item._canCompare(o) || cacheObj.Size() != o.Size() {
		return nil, nil
	}
	version := fmt.Sprintf("%d %s", item.changes, fs.Fingerprint(ctx, o, true))
	if item.unlike == version {
		return nil, nil // a held upload looks every 5 minutes, and the file can be large
	}
	name, changes := item.name, item.changes
	var remote, local string
	if item.hashedAt == changes {
		local = item.hashed
	}
	unlockMutexForCall(&item.mu, func() {
		if remote, err = o.Hash(ctx, item.c.hashType); errors.Is(err, hash.ErrUnsupported) {
			err = nil
		}
		if err == nil && remote != "" && local == "" {
			local, err = cacheObj.Hash(ctx, item.c.hashType)
		}
		if err != nil || remote == "" || local != remote {
			return
		}
		// To hash a large file takes minutes, in which the remote can change.
		if stored, err = item.c.fremote.NewObject(ctx, name); err != nil {
			return
		}
		if remote, err = stored.Hash(ctx, item.c.hashType); err == nil && local != remote {
			err = errors.New("it was replaced meanwhile")
		}
	})
	item.hashed, item.hashedAt = local, changes
	if err != nil {
		return nil, fmt.Errorf("vfs cache: failed to compare with the file of this name on the remote: %w", err)
	}
	if stored == nil {
		item.unlike = version
		item._logNameTaken(o)
	}
	return stored, nil
}

// Call with the lock held.
func (item *Item) _logNameTaken(o fs.Object) {
	ctx := item.c.ctx
	fs.Errorf(item.name, "vfs cache: the remote has another file with this name (%v, of %v), so this one (%v, of %v) is kept in the cache and not uploaded: rename it or delete the other one on the remote, and it is uploaded within 5 minutes",
		fs.SizeSuffix(o.Size()), o.ModTime(ctx).Format(time.DateTime), fs.SizeSuffix(item.info.Size), item.info.ModTime.Format(time.DateTime))
}

// compareAge is how long a comparison with the remote is good enough for an upload.
// The start needs it for files which are due at once.
const compareAge = 10 * time.Second

// _compareWithRemote is _checkNewer right before the upload, as the start can be a
// day ago, or could not reach the remote. An upload waits until this can be told. It
// returns the version on the remote, if there is one and it had to look.
//
// Call with the lock held. It may unlock.
func (item *Item) _compareWithRemote(ctx context.Context) (o fs.Object, err error) {
	if state, _ := item._admissionStateLocked(); !item.waited || item.info.Conflict || item._isCutOff() || state.RequestKey != "" ||
		time.Since(item.compared) < compareAge {
		return nil, nil
	}
	name := item.name
	unlockMutexForCall(&item.mu, func() { o, err = item.c.fremote.NewObject(ctx, name) })
	if errors.Is(err, fs.ErrorObjectNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("vfs cache: failed to compare with the remote version: %w", err)
	} else if !item.waited || item.name != name {
		return nil, errors.New("vfs cache: file was changed or renamed meanwhile")
	}
	item._checkNewer(o, false)
	if item.info.CutOff {
		return nil, item._save()
	} else if item.info.Conflict {
		if err = item._save(); err == nil && !item._canCompare(o) {
			err = nameTakenError{}
		}
		return nil, err
	}
	return o, nil
}

// addVirtual puts the file into the directory listings, unless it was removed.
func (item *Item) addVirtual() error {
	item.mu.Lock()
	unlinked := item.unlinked
	item.mu.Unlock()
	if unlinked {
		return nil
	}
	size, err := item.GetSize()
	if err != nil {
		return fmt.Errorf("reload: failed to read size: %w", err)
	}
	err = item.c.AddVirtual(item.GetName(), size, false)
	if err != nil {
		return fmt.Errorf("reload: failed to add virtual dir entry: %w", err)
	}
	return nil
}

// addVirtualLater lists an item once its folder can be looked up. The remote can be
// away at the start, and the upload, which would list it, a day later.
func (item *Item) addVirtualLater(ctx context.Context) {
	for wait := time.Second; ; wait = min(2*wait, time.Minute) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if !item.IsDirty() || item.addVirtual() == nil {
			return
		}
	}
}

// check the fingerprint of an object and update the item or delete
// the cached file accordingly
//
// If we have local modifications then they take precedence
// over a change in the remote
//
// It ensures the file is the correct size for the object.
//
// call with lock held
func (item *Item) _checkObject(o fs.Object) error {
	if item.shrinking {
		return nil // a local change, whose size is already in info
	}
	if o == nil {
		if item.info.Fingerprint != "" {
			// no remote object && local object
			// remove local object unless dirty
			if !item.info.Dirty {
				item._remove("stale (remote deleted)")
			} else {
				fs.Debugf(item.name, "vfs cache: remote object has gone but local object modified - keeping it")
			}
			//} else {
			// no remote object && no local object
			// OK
		}
	} else {
		if err := item._dropUnproven(o); err != nil {
			return err
		}
		remoteFingerprint := fs.Fingerprint(item.c.ctx, o, item.c.opt.FastFingerprint)
		fs.Debugf(item.name, "vfs cache: checking remote fingerprint %q against cached fingerprint %q", remoteFingerprint, item.info.Fingerprint)
		if item.info.Fingerprint != "" {
			// remote object && local object
			if remoteFingerprint != item.info.Fingerprint {
				if !item.info.Dirty {
					fs.Debugf(item.name, "vfs cache: removing cached entry as stale (remote fingerprint %q != cached fingerprint %q)", remoteFingerprint, item.info.Fingerprint)
					item._remove("stale (remote is different)")
					item.info.Fingerprint = remoteFingerprint
				} else {
					fs.Debugf(item.name, "vfs cache: remote object has changed but local object modified - keeping it (remote fingerprint %q != cached fingerprint %q)", remoteFingerprint, item.info.Fingerprint)
				}
			}
		} else {
			// remote object && no local object
			// Set fingerprint
			if item.info.Dirty && !item.guardActive {
				item.info.SourceEnd = new(int64) // a file made here
			}
			if state, _ := item._admissionStateLocked(); !item.info.Dirty || item.guardActive || state.RequestKey == "" {
				item.info.Fingerprint = remoteFingerprint
			} // else o can be newer than the upload that has begun, which _renewAdmission has to find out
		}
		if item.guardActive && item.info.Dirty {
			// A dirty guarded generation owns its backing bytes and identity.
			// A resync or a shorter external replacement never truncates or
			// rebinds it.
			return nil
		}
		if item.writing.IsEmpty() {
			item.info.Size = o.Size()
		}
	}
	item.o = o
	if o != nil && item.info.MovedTo != "" && o.Remote() != item.info.MovedTo {
		item.o = nil // another file has the old name now, and the missing parts are not from that
	}

	var err error
	if o != nil && o.Size() >= 0 && !item.info.Dirty && item.opens == 0 {
		err = item._truncate(o.Size()) // the data file can have another size
	} else if item.fd != nil {
		_, err = item._getSize() // to truncate would cut off what a WriteAt adds right now
	} else {
		err = item._truncateToCurrentSize()
	}
	if err != nil {
		return fmt.Errorf("vfs cache item: open truncate failed: %w", err)
	}

	return nil
}

// _dropUnproven makes an item without unsent changes forget its data unless that
// is known to be of a version of the remote file. rclone 1.76.1 can leave an empty
// data file without a fingerprint for a file which it uploaded.
//
// Call with the lock held.
func (item *Item) _dropUnproven(o fs.Object) error {
	if item.info.Dirty || item.opens != 0 {
		return nil
	}
	fi, err := item._stat()
	if err != nil || item.info.Fingerprint != "" && (o.Size() < 0 || fi.Size() == o.Size()) {
		return nil
	}
	fs.Infof(item.name, "vfs cache: not using %d bytes of cached data which may not be those of the remote file", fi.Size())
	item._removeMeta("the data is not proven") // first, or a kill could leave it for the new size
	item.info.clean()
	return item._truncate(0) // in place, as it is still open in the grace period
}

// WrittenBack checks to see if the item has been written back or not
func (item *Item) WrittenBack() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.info.Fingerprint != ""
}

// notExist reports whether err means that there is no such file. There is also
// none if the filesystem of the cache does not take its name.
func notExist(err error) bool {
	return os.IsNotExist(err) || errors.Is(err, syscall.ENAMETOOLONG)
}

// remove the cached file
//
// call with lock held
func (item *Item) _removeFile(reason string) {
	if item.unlinked {
		return // the path belongs to another item
	}
	err := os.Remove(item._dataPath())
	item.aside = ""
	if err != nil {
		if !notExist(err) {
			fs.Errorf(item.name, "vfs cache: failed to remove cache file as %s: %v", reason, err)
		}
	} else {
		fs.Infof(item.name, "vfs cache: removed cache file as %s", reason)
	}
}

// remove the metadata
//
// call with lock held
func (item *Item) _removeMeta(reason string) {
	item._stopSaveTimer()
	item._waitDisk()
	item.savedInfo, item.loadedInfo = nil, nil
	if item.unlinked {
		return // the path belongs to another item
	}
	osPathMeta := item.c.toOSPathMeta(item.name) // No locking in Cache
	err := os.Remove(osPathMeta)
	if err != nil {
		if !notExist(err) {
			fs.Errorf(item.name, "vfs cache: failed to remove metadata from cache as %s: %v", reason, err)
		}
	} else {
		fs.Debugf(item.name, "vfs cache: removed metadata from cache as %s", reason)
	}
}

// remove the cached file and empty the metadata
//
// This returns true if the file was in the transfer queue so may not
// have completely uploaded yet.
//
// call with lock held
func (item *Item) _remove(reason string) (wasWriting bool) {
	// Cancel writeback, if any. A clean item has none, and without the lock a
	// program could write to it, and its changes would go.
	if item.info.Dirty {
		item.mu.Unlock()
		wasWriting = item.c.writeback.Remove(item.writeBackID)
		item.mu.Lock()
	}
	item.info.clean()
	item._removeFile(reason)
	item._removeMeta(reason)
	return wasWriting
}

// remove the cached file and empty the metadata
//
// This returns true if the file was in the transfer queue so may not
// have completely uploaded yet.
//
// Open handles go on with the unlinked data file until they are closed.
func (item *Item) remove(reason string) (wasWriting bool) {
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.fd == nil {
		return item._remove(reason)
	}
	item._removeFile(reason)
	item._removeMeta(reason)
	return item._unlink()
}

// stopStore cancels a running upload and waits for its end. The caller has set
// admissionChanging, so that none starts. The queue knows the item as name.
func (item *Item) stopStore(name string) {
	item.mu.Lock()
	id := item.writeBackID
	item.mu.Unlock()
	// Cancel a queued upload through the queue first, so the queue sees its
	// own cancellation rather than one returned by the backend.
	item.c.writeback.Rename(id, name)
	item.mu.Lock()
	done := item.storeDone
	if item.storeCancel != nil {
		item.storeCancel()
	}
	item.mu.Unlock()
	if done != nil {
		<-done
	}
}

// _resume lets uploads and writes go on if they wait for pause.
//
// call with lock held
func (item *Item) _resume(pause *Pause) {
	if pause != nil && item.pause == pause {
		item.pause, item.admissionChanging = nil, false
		item.cond.Broadcast()
	}
}

// _unlink detaches an item from its name, which was removed or taken by
// another item. It returns true if the file was in the transfer queue.
//
// call with lock held
func (item *Item) _unlink() (wasWriting bool) {
	item.unlinked = true
	item._stopSaveTimer()
	if item.fd == nil {
		item.info.clean()
	}
	downloaders := item.downloaders
	item.downloaders = nil
	item.renames++ // so that waiting readers go on with new downloaders
	unlockMutexForCall(&item.mu, func() {
		if downloaders != nil {
			_ = downloaders.Close(nil)
		}
		wasWriting = item.c.writeback.Remove(item.writeBackID)
	})
	return wasWriting
}

// RemoveNotInUse is called to remove cache file that has not been accessed recently
// It may also be called for removing empty cache files too when the quota is already reached.
func (item *Item) RemoveNotInUse(maxAge time.Duration, emptyOnly bool) (removed bool, spaceFreed int64) {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._removeNotInUse(maxAge, emptyOnly)
}

// _removeNotInUse is RemoveNotInUse with the lock held.
func (item *Item) _removeNotInUse(maxAge time.Duration, emptyOnly bool) (removed bool, spaceFreed int64) {
	spaceFreed = 0
	removed = false

	if item.opens != 0 || item.info.Dirty || item.graceTimer != nil || item.closing != nil || item.admissionChanging {
		return
	}

	removeIt := false
	if maxAge == 0 {
		removeIt = true // quota-driven removal
	}
	if maxAge != 0 {
		cutoff := time.Now().Add(-maxAge)
		// If not locked and access time too long ago - delete the file
		accessTime := item.info.ATime
		if accessTime.Sub(cutoff) <= 0 {
			removeIt = true
		}
	}
	if removeIt {
		spaceUsed := item.info.Rs.Size()
		if !emptyOnly || spaceUsed == 0 {
			spaceFreed = spaceUsed
			removed = true
			if item._remove("Removing old cache file not in use") {
				fs.Errorf(item.name, "item removed when it was writing/uploaded")
			}
		}
	}
	return
}

// Reset is called by the cache purge functions only to reset (empty the contents) cache files that
// are not dirty.  It is used when cache space runs out and we see some ENOSPC error.
func (item *Item) Reset() (rr ResetResult, spaceFreed int64, err error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._reset()
}

// _reset is Reset with the lock held. It is released meanwhile.
func (item *Item) _reset() (rr ResetResult, spaceFreed int64, err error) {
	if item.unlinked || item.admissionChanging {
		return SkippedEmpty, 0, nil // the path belongs to another item or is about to
	}

	// The item is not being used now.  Just remove it instead of resetting it.
	// Items in their grace period or being closed are treated as in-use;
	// the cache cleaner will pick them up on the next pass.
	if item.opens == 0 && !item.info.Dirty && item.graceTimer == nil && item.closing == nil {
		spaceFreed = item.info.Rs.Size()
		if item._remove("Removing old cache file not in use") {
			fs.Errorf(item.name, "item removed when it was writing/uploaded")
		}
		return RemovedNotInUse, spaceFreed, nil
	}

	// do not reset dirty file
	if item.info.Dirty {
		return SkippedDirty, 0, nil
	}

	// Items in their grace period or being closed are treated as in-use;
	// the cache cleaner will pick them up on the next pass.
	if item.graceTimer != nil || item.closing != nil {
		return SkippedGrace, 0, nil
	}

	/* A wait on pendingAccessCnt to become 0 can lead to deadlock when an item.Open bumps
	   up the pendingAccesses count, calls item.open, which calls cache.put. The cache.put
	   operation needs the cache mutex, which is held here.  We skip this file now. The
	   caller (the cache cleaner thread) may retry resetting this item if the cache size does
	   not reduce below quota. */
	if item.pendingAccesses > 0 {
		return SkippedPendingAccess, 0, nil
	}

	/* Do not need to reset an empty cache file unless it was being reset and the reset failed.
	   Some thread(s) may be waiting on the reset's successful completion in that case. */
	if item.info.Rs.Size() == 0 && !item.beingReset {
		return SkippedEmpty, 0, nil
	}

	// After a rename of a folder above, the object is only looked up when it is
	// needed. Without it the open file would become an empty one.
	if item.o == nil {
		return SkippedPendingAccess, 0, nil
	}

	osPath, err := item.c.createItemDir(item.name) // a rename can have removed it
	if err == nil {
		err = item._putBack()
	}
	if err != nil {
		if item.beingReset && !fserrors.IsErrNoSpace(err) {
			item.beingReset = false
			item.cond.Broadcast()
		}
		return ResetFailed, 0, err
	}

	item.beingReset = true

	/* Error handling from this point on (setting item.fd and item.beingReset):
	   Since Reset is called by the cache cleaner thread, there is no direct way to return
	   the error to the io threads.  Set item.fd to nil upon internal errors, so that the
	   io threads will return internal errors seeing a nil fd. In the case when the error
	   is ENOSPC, keep the item in isBeingReset state and that will keep the item.ReadAt
	   waiting at its beginning. The cache purge loop will try to redo the reset after cache
	   space is made available again. This recovery design should allow most io threads to
	   eventually go through, unless large files are written/overwritten concurrently and
	   the total size of these files exceed the cache storage limit. */

	// Close the downloaders
	// Accumulate and log errors
	checkErr := func(e error) {
		if e != nil {
			fs.Errorf(item.o, "vfs cache: item reset failed: %v", e)
			if err == nil {
				err = e
			}
		}
	}

	if downloaders := item.downloaders; downloaders != nil {
		item.downloaders = nil
		// FIXME need to unlock to kill downloader - should we
		// re-arrange locking so this isn't necessary?  maybe
		// downloader should use the item mutex for locking? or put a
		// finer lock on Rs?
		//
		// downloader.Write calls ensure which needs the lock
		// close downloader with mutex unlocked
		item.mu.Unlock()
		checkErr(downloaders.Close(nil))
		item.mu.Lock()
	}

	// close the file handle
	// fd can be nil if we tried Reset and failed before because of ENOSPC during reset
	if item.fd != nil {
		checkErr(item.fd.Close())
		if err != nil {
			// Could not close the cache file
			item.beingReset = false
			item.cond.Broadcast()
			return ResetFailed, 0, err
		}
		item.fd = nil
	}

	spaceFreed = item.info.Rs.Size()
	fingerprint := item.info.Fingerprint

	// This should not be possible.  We get here only if cache data is not dirty.
	if item._remove("cache out of space, item is clean") {
		fs.Errorf(item.o, "vfs cache item removed when it was writing/uploaded")
	}

	checkErr(item._checkObject(item.o))
	if sameVersion(fingerprint, item.info.Fingerprint) {
		item.info.Fingerprint = fingerprint // it lacks the hash if the file has just moved on the remote
	}
	if err != nil {
		item.beingReset = false
		item.cond.Broadcast()
		return ResetFailed, spaceFreed, err
	}

	checkErr(item._createFile(osPath))
	if err != nil {
		item._remove("cache reset failed on _createFile, removed cache data file")
		item.fd = nil // This allows a new Reset redo to have a clean state to deal with
		if !fserrors.IsErrNoSpace(err) {
			item.beingReset = false
			item.cond.Broadcast()
		}
		return ResetFailed, spaceFreed, err
	}

	// Create the downloaders
	item.downloaders = downloaders.New(item.c.ctx, item, item.c.opt, item.name, item._source())

	/* The item will stay in the beingReset state if we get an error that prevents us from
	reaching this point.  The cache purge loop will redo the failed Reset. */
	item.beingReset = false
	item.cond.Broadcast()

	return ResetComplete, spaceFreed, err
}

// ProtectCache either waits for an ongoing cache reset to finish or increases pendingReads
// to protect against cache reset on this item while the thread potentially uses the cache file
// Cache cleaner waits until pendingReads is zero before resetting cache.
func (item *Item) preAccess() {
	item.mu.Lock()
	defer item.mu.Unlock()

	if item.beingReset {
		for {
			item.cond.Wait()
			if !item.beingReset {
				break
			}
		}
	}
	item.pendingAccesses++
}

// postAccess reduces the pendingReads count enabling cache reset upon ENOSPC
func (item *Item) postAccess() {
	item.mu.Lock()
	defer item.mu.Unlock()

	item.pendingAccesses--
	item.cond.Broadcast()
}

// _present returns true if the whole file has been downloaded
//
// call with the lock held
func (item *Item) _present() bool {
	return item.info.Rs.Present(ranges.Range{Pos: 0, Size: item.info.Size})
}

// present returns true if the whole file has been downloaded
func (item *Item) present() bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item._present()
}

// HasRange returns true if the current ranges entirely include range
func (item *Item) HasRange(r ranges.Range) bool {
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.info.Rs.Present(r)
}

// FindMissing adjusts r returning a new ranges.Range which only
// contains the range which needs to be downloaded. This could be
// empty - check with IsEmpty. It also adjust this to make sure it is
// not larger than the file.
func (item *Item) FindMissing(r ranges.Range) (outr ranges.Range) {
	item.mu.Lock()
	defer item.mu.Unlock()
	outr = item.info.Rs.FindMissing(r)
	// Clip returned block to size of file
	outr.Clip(item.info.Size)
	return outr
}

// RunStart returns the start of the cached bytes which reach up to pos without
// a hole, or pos if there are none.
func (item *Item) RunStart(pos int64) int64 {
	item.mu.Lock()
	defer item.mu.Unlock()
	rs := item.info.Rs
	i := sort.Search(len(rs), func(i int) bool { return rs[i].Pos > pos })
	if i > 0 && rs[i-1].End() >= pos {
		return rs[i-1].Pos
	}
	return pos
}

// ensure the range from offset, size is present in the backing file
//
// A rename closes the downloaders under a waiting reader, which then asks the
// new ones.
//
// call with the item lock held
func (item *Item) _ensure(offset, size int64) (err error) {
	for {
		renames := item.renames
		err = item._ensureOnce(offset, size)
		if !errors.Is(err, downloaders.ErrClosed) || item.renames == renames {
			if err != nil && item._trustAgain(item.c.ctx) {
				continue
			}
			return err
		}
		for item.admissionChanging {
			item.cond.Wait()
		}
		if item.fd == nil {
			return err
		}
	}
}

// _ensureOnce is _ensure for one set of downloaders. It returns
// downloaders.ErrClosed if they were closed before the range arrived.
//
// call with the item lock held
func (item *Item) _ensureOnce(offset, size int64) (err error) {
	// defer log.Trace(item.name, "offset=%d, size=%d", offset, size)("err=%v", &err)
	if offset+size > item.info.Size {
		size = item.info.Size - offset
	}
	if r := (ranges.Range{Pos: offset, Size: size}); item.info.CutOff {
		if size > 0 && item.info.Lost && !item.info.Rs.Present(r) {
			return errCutOff
		}
		return nil // the remote never had any of it, and what no program wrote are zeros
	}
	// Check to see if we are about to request data beyond of the size of
	// the remote object. This can happen if the the cached range metadata
	// is out of sync with the cache file after an unclean shutdown.
	if item.o != nil {
		if remoteSize := item._sourceSize(item.o); remoteSize >= 0 && offset+size > remoteSize {
			beyond := ranges.Range{Pos: remoteSize, Size: offset + size - remoteSize}
			if !item.info.Rs.Present(beyond) {
				fs.Errorf(item.name, "vfs cache: cached file (%d) is unexpectedly larger than the remote object (%d). The cached file is likely corrupted after an unclean shutdown; recovering the %d bytes available from the remote", offset+size, remoteSize, remoteSize)
			}
			size = remoteSize - offset
		}
	}
	if size <= 0 {
		return nil
	}
	r := ranges.Range{Pos: offset, Size: size}
	present := item.info.Rs.Present(r)
	if !present && item.guardActive && (item.guardHeld != "" || item.mutationUncertain) {
		// A held item must never fill a missing range from an external
		// replacement, and an interrupted mutation left no proven range.
		return &writeback.HeldError{Reason: "unproven range on a held item"}
	}
	/* This statement simulates a cache space error for test purpose */
	/* if present != true && item.info.Rs.Size() > 32*1024*1024 {
		return errors.New("no space left on device")
	} */
	if !present && item._isLost(item.o) && !item.info.Dirty {
		return errLost
	}
	fs.Debugf(nil, "vfs cache: looking for range=%+v in %+v - present %v", r, item.info.Rs, present)
	if item.downloaders == nil {
		if present {
			// This is a file we are writing so no downloaders needed
			return nil
		}
		if item.unlinked {
			if err = item._checkUnlinkedSource(); err != nil {
				return err
			}
		}
		// Downloaders can be nil here if the file has been
		// renamed, so need to make some more downloaders
		// OK to call downloaders constructor with item.mu held

		// item.o can also be nil under some circumstances
		// See: https://github.com/rclone/rclone/issues/6190
		// See: https://github.com/rclone/rclone/issues/6235
		if item.o == nil {
			var o fs.Object
			name, renames := item._remoteName(), item.renames
			unlockMutexForCall(&item.mu, func() {
				o, err = item.c.fremote.NewObject(item.c.ctx, name)
			})
			if item.renames != renames {
				return downloaders.ErrClosed
			}
			if err != nil {
				return err
			}
			if item.o == nil {
				item.o = o
			}
		}
		// Another reader may have made them during the lookup
		if item.downloaders == nil {
			item.downloaders = downloaders.New(item.c.ctx, item, item.c.opt, item.name, item._source())
		}
	}
	dls := item.downloaders
	item.mu.Unlock()
	defer item.mu.Lock()
	if present {
		// Start the downloader for the future if required
		return dls.EnsureDownloader(r)
	}
	return dls.Download(r)
}

// _written marks the (offset, size) as present in the backing file
//
// This is called by the downloader downloading file segments and the
// vfs layer writing to the file.
//
// This doesn't mark the item as Dirty - that the responsibility
// of the caller as we don't know here whether we are adding reads or
// writes to the cache file.
//
// call with lock held
func (item *Item) _written(offset, size int64) {
	// defer log.Trace(item.name, "offset=%d, size=%d", offset, size)("")
	item.info.Rs.Insert(ranges.Range{Pos: offset, Size: size})
}

// update the fingerprint of the object if any
//
// call with lock held
func (item *Item) _updateFingerprint() {
	if item.o == nil {
		return
	}
	oldFingerprint := item.info.Fingerprint
	item.info.Fingerprint = fs.Fingerprint(item.c.ctx, item.o, item.c.opt.FastFingerprint)
	if oldFingerprint != item.info.Fingerprint {
		fs.Debugf(item.o, "vfs cache: fingerprint now %q", item.info.Fingerprint)
	}
}

// setModTime of the cache file
//
// call with lock held
func (item *Item) _setModTime(modTime time.Time) {
	if item.unlinked {
		return // the path belongs to another item
	}
	fs.Debugf(item.name, "vfs cache: setting modification time to %v", modTime)
	err := os.Chtimes(item._dataPath(), modTime, modTime)
	if err != nil {
		fs.Errorf(item.name, "vfs cache: failed to set modification time of cached file: %v", err)
	}
}

// setModTime of the cache file and in the Item
func (item *Item) setModTime(modTime time.Time, o fs.Object) {
	// defer log.Trace(item.name, "modTime=%v", modTime)("")
	item.mu.Lock()
	if o == nil || item.info.Dirty || !sameVersion(item.info.Fingerprint, fs.Fingerprint(item.c.ctx, o, item.c.opt.FastFingerprint)) {
		o = item.o
	}
	item._setObject(o, false)
	state, ok := item._admissionStateLocked()
	if (item.storeCancel != nil || ok && state.RequestKey != "") && item.info.Dirty && !item.guardActive {
		// The upload that has begun has the old time, and on a remote which
		// admits uploads every further attempt would be refused as one of
		// another file.
		item._newUploadGeneration()
		if item.storeCancel != nil {
			item.storeCancel()
		}
	}
	item.info.ModTime = modTime
	err := item._save() // before the file, so that a kill leaves no old upload with the new time
	if err != nil {
		fs.Errorf(item.name, "vfs cache: setModTime: failed to save item info: %v", err)
	}
	item._setModTime(modTime)
	item.mu.Unlock()
}

// GetModTime of the cache file
func (item *Item) GetModTime() (modTime time.Time, err error) {
	// defer log.Trace(item.name, "modTime=%v", modTime)("")
	item.mu.Lock()
	defer item.mu.Unlock()
	fi, err := item._stat()
	if err == nil {
		modTime = fi.ModTime()
	}
	return modTime, nil
}

// ReadAt bytes from the file at off
func (item *Item) ReadAt(b []byte, off int64) (n int, err error) {
	n = 0
	var expBackOff int
	for retries := range fs.GetConfig(item.c.ctx).LowLevelRetries {
		item.preAccess()
		n, err = item.readAt(b, off)
		item.postAccess()
		if err == nil || err == io.EOF || errors.Is(err, fs.ErrorContentLost) { // the downloaders log that
			break
		}
		fs.Errorf(item.GetName(), "vfs cache: failed to _ensure cache %v", err)
		if !fserrors.IsErrNoSpace(err) && err.Error() != "no space left on device" {
			fs.Debugf(item.GetName(), "vfs cache: failed to _ensure cache %v is not out of space", err)
			break
		}
		item.c.KickCleaner()
		expBackOff = 2 << uint(retries)
		time.Sleep(time.Duration(expBackOff) * time.Millisecond) // Exponential back-off the retries
	}

	if fserrors.IsErrNoSpace(err) {
		fs.Errorf(item.GetName(), "vfs cache: failed to _ensure cache after retries %v", err)
	}

	return n, err
}

// ReadAt bytes from the file at off
func (item *Item) readAt(b []byte, off int64) (n int, err error) {
	item.mu.Lock()
	if item.fd == nil {
		item.mu.Unlock()
		return 0, errors.New("vfs cache item ReadAt: internal error: didn't Open file")
	}
	if off < 0 {
		item.mu.Unlock()
		return 0, io.EOF
	}
	defer item.mu.Unlock()

	for {
		size := item.info.Size
		err = item._ensure(off, int64(len(b)))
		if err != nil {
			return 0, err
		}
		if item.info.Size > size && off+int64(len(b)) > size {
			continue // the range was looked up for a shorter file
		}
		if item.info.Dirty || item.o == nil || item.o.Size() == item.info.Size {
			break
		}
		if !item.admissionChanging {
			// Check to see if object has shrunk - if so don't read too much.
			if item.unlinked || item.o.Size() < 0 {
				break
			}
			fs.Debugf(item.o, "Size has changed from %d to %d", item.info.Size, item.o.Size())
			err = item._truncate(item.o.Size())
			if err != nil {
				return 0, err
			}
			continue // it can also have grown
		}
		// A Truncate which has begun is no change of the object, and the range
		// was looked up for the new size.
		item.cond.Wait()
		if item.fd == nil {
			return 0, errors.New("vfs cache item ReadAt: file closed while waiting")
		}
	}

	item.info.ATime = time.Now()
	// Truncate makes the item shorter before it cuts the file, whose end can
	// be a hole.
	want := len(b)
	if rest := max(item.info.Size-off, 0); rest < int64(want) {
		b = b[:rest]
	}
	n, err = item.fd.ReadAt(b, off)
	if err == nil && n < want {
		err = io.EOF
	}
	return n, err
}

// WriteAt bytes to the file at off
func (item *Item) WriteAt(b []byte, off int64) (n int, err error) {
	n, _, err = item.writeAt(b, off, false)
	return n, err
}

// Append writes bytes to the end of the file, which off returns. It is looked
// up with other writes kept out, as those could be making the file longer.
func (item *Item) Append(b []byte) (n int, off int64, err error) {
	return item.writeAt(b, 0, true)
}

// writeAt is WriteAt, or Append if atEnd is set.
func (item *Item) writeAt(b []byte, off int64, atEnd bool) (n int, start int64, err error) {
	item.preAccess()
	defer item.postAccess()
	item.mutation.Lock()
	defer item.mutation.Unlock()
	item.mu.Lock()
	if item.fd == nil {
		item.mu.Unlock()
		return 0, off, errors.New("vfs cache item WriteAt: internal error: didn't Open file")
	}
	begin := false
	if len(b) != 0 {
		begin, err = item._beginMutation(item.c.ctx, true)
		if err != nil {
			item.mu.Unlock()
			return 0, off, err
		}
	}
	if atEnd {
		_, _ = item._getSize()
		off = item.info.Size
	}
	item._waitDisk()
	item.writing = ranges.Range{Pos: off, Size: int64(len(b))}
	cutOff := item.info.CutOff
	item.mu.Unlock()
	// Do the writing with Item.mu unlocked
	fills := cutOff && item.fillsZeros(b, off)
	zeros := cutOff && bytes.Count(b, []byte{0}) == len(b)
	n, err = item.fd.WriteAt(b, off)
	if err == nil && n != len(b) {
		err = fmt.Errorf("short write: tried to write %d but only %d written", len(b), n)
	}
	item.mu.Lock()
	item.changes++
	if n > 0 {
		if fills {
			item.filled += int64(n)
		}
		start, end := min(off, item.info.Size), off+int64(n)
		item.changed = ranges.Range{Pos: start, Size: end - start}
		item._written(off, int64(n))
		// Writing off the end of the file so need to make some
		// zeroes.  we do this by showing that we have written to the
		// new parts of the file.
		item.wrote = true
		if off > item.info.Size {
			item._leftZeros(item.info.Size, off)
		}
		if cutAt := item.info.CutAt; zeros && cutAt > 0 {
			item.info.CutAt += max(0, end-max(off, item.info.Size, cutAt))
		}
		// Update size
		if end > item.info.Size {
			item.info.Size = end
		}
	}
	item.writing = ranges.Range{}
	item.cond.Broadcast()
	if begin || n > 0 || item.info.MutationMarker != "" {
		err = errors.Join(err, item._finishWrite(begin, n > 0))
	}
	item.mu.Unlock()
	return n, off, err
}

// WriteAtNoOverwrite writes b to the file, but will not overwrite
// already present ranges.
//
// This is used by the downloader to write bytes to the file.
//
// Bytes past the end of the item are not written; they are counted
// as processed and skipped.
//
// It returns n the total bytes processed and skipped the number of
// bytes which were processed but not actually written to the file.
func (item *Item) WriteAtNoOverwrite(b []byte, off int64) (n int, skipped int, err error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	for len(b) > 0 && err == nil {
		r := ranges.Range{Pos: off, Size: int64(len(b))}
		if !item.writing.Intersection(r).IsEmpty() {
			item.cond.Wait() // the new data may be in the file, but is not in the ranges yet
			continue
		}

		// Don't write past the end of the item. If the file was shrunk
		// with Truncate while the remote object is still longer, the
		// downloader would otherwise grow the cache file back to the
		// size of the remote object.
		//
		// Without a file an open waits for the downloaders of another
		// version, whose data nobody wants any more.
		r.Clip(item.info.Size)
		if r.IsEmpty() || item.fd == nil {
			return n + len(b), skipped + len(b), nil
		}

		// Write the range out ignoring already written chunks
		found, _, present := item.info.Rs.Find(r)
		nn := int(found.Size)
		if present {
			skipped += nn
		} else {
			size, fd, cuts := nn, item.fd, item.cuts
			item.disk.RLock()
			unlockMutexForCall(&item.mu, func() {
				defer item.disk.RUnlock()
				nn, err = writeDownload(fd, b[:size], off) // a busy disk can take seconds, and readers go on
			})
			if err == nil && nn != size {
				err = fmt.Errorf("downloader: short write: tried to write %d but only %d written", size, nn)
			}
			if item.fd != fd || item.cuts != cuts {
				if err != nil {
					return n, skipped, err
				}
				continue // the file has lost it again
			}
			item._written(off, int64(nn))
			item.changes++
		}
		off += int64(nn)
		b = b[nn:]
		n += nn
	}
	return n, skipped, err
}

// Sync commits the current contents of the file to stable storage. Typically,
// this means flushing the file system's in-memory copy of recently written
// data to disk.
func (item *Item) Sync() (err error) {
	item.preAccess()
	defer item.postAccess()
	item.mu.Lock()
	defer item.mu.Unlock()
	dirs, unclosed := make(map[string]struct{}), item.info.Unclosed
	item.info.Unclosed = unclosed && !item.modified // until the next write, as programs sync what is complete
	err = item._sync(dirs)
	item.info.Unclosed = err != nil && unclosed || item.info.Unclosed
	if err == nil && item.info.Dirty {
		err = item.syncErr // of the background, as the system reports it once
	}
	item.syncErr = nil
	if err != nil {
		return err
	}
	for dir := range dirs {
		err = errors.Join(err, syncDir(dir))
	}
	if err != nil {
		return fmt.Errorf("vfs cache item sync: failed to sync directory: %w", err)
	}
	return nil
}

// syncNew syncs the item if it still has changes, and adds the directories to
// sync after it to dirs.
func (item *Item) syncNew(dirs map[string]struct{}) (name string, err error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.admissionChanging {
		item.c.syncSoon(item) // that can last, and the others do not wait
		return item.name, nil
	}
	if item.info.Dirty {
		err = item._sync(dirs)
	}
	if !item.info.Dirty {
		err = nil // it was uploaded meanwhile
	}
	return item.name, err
}

// _sync is Sync, but adds the directories to sync to dirs. A clean file is on
// the remote and one without a name is lost with its last handle, so there is
// nothing to do for them.
//
// call with the lock held
func (item *Item) _sync(dirs map[string]struct{}) (err error) {
	for item.admissionChanging {
		item.cond.Wait() // a rename or the start of a change
	}
	if item.unlinked {
		return nil
	}
	if !item.info.Dirty {
		if item.fd == nil {
			return errors.New("vfs cache item sync: internal error: didn't Open file")
		}
		return nil
	}
	if err = item._fsync(true); err != nil {
		return err
	}
	if err = item._saveSynced(true); err != nil {
		return fmt.Errorf("vfs cache item sync: failed to sync metadata: %w", err)
	}
	if !item.unlinked {
		dirs[filepath.Dir(item.c.toOSPath(item.name))] = struct{}{}
		dirs[filepath.Dir(item.c.toOSPathMeta(item.name))] = struct{}{}
	}
	return nil
}

// renameCommit runs swap, which gives the files their new names, so that nobody
// sees the names of the items and those of the files in the VFS disagree.
type renameCommit func(swap func() error) error

// rename the item
// capture is used only if the item is still the pending new file it was
// captured for; otherwise the renamed generation keeps the attempted path.
//
// The new name changes from the old file to this one in one step, on the disk
// and in memory. Handles of the replaced item go on with its data.
func (item *Item) rename(name string, newName string, newObj fs.Object, capture *RenameCapture, overwrites bool, pause *Pause, commit renameCommit) (err error) {
	item.preAccess()
	defer item.postAccess()
	item.mu.Lock()
	item._resume(pause)
	for item.admissionChanging {
		item.cond.Wait()
	}
	if item.unlinked || item.name != name {
		item.mu.Unlock()
		return errUnlinked
	}
	if name == newName {
		item._setObject(newObj, true)
		item.mu.Unlock()
		return commit(func() error { return nil })
	}
	item.admissionChanging, item.pause = true, pause
	item.renames++
	for item.closing != nil {
		closing := item.closing
		unlockMutexForCall(&item.mu, func() { <-closing })
	}
	downloaders := item.downloaders
	item.downloaders = nil
	id := item.writeBackID
	if downloaders != nil {
		closing := make(chan struct{})
		item.closing = closing // an open waits, or what they still write counts as data of its version
		unlockMutexForCall(&item.mu, func() { _ = downloaders.Close(nil) })
		item.closing = nil
		close(closing)
	}
	item.mu.Unlock()
	item.stopStore(name)
	replaces := item.c.has(newName)

	item.mu.Lock()
	var captured *fs.GuardedWriteIntent
	if capture != nil && newObj == nil && capture.generation == item.info.UploadGeneration && item._renameCapturableLocked() {
		captured = &capture.intent
	}
	oldInfo, oldObject, oldJournal := item.info, item.o, item.guardJournal
	oldAdmissionErr, oldFrozen, oldMayReplace := item.admissionErr, item.admissionFrozen, item.mayReplace
	if item.info.Unclosed && item.modified && !item.guardActive {
		item.info.Unclosed = false // until the next write, as programs rename what is complete
		err = item._saveSynced(false)
	}
	mayTake := overwrites
	if newObj != nil || item.info.MovedTo == newName {
		item.info.MovedTo = ""
	}
	overwrites = overwrites || newObj == nil && item._replacesRemote() // moved with its folder
	item._setObject(newObj, true)
	if item.info.Dirty {
		item._newUploadGeneration()
		item.mayReplace = item.mayReplace || overwrites
		if captured != nil {
			item.guardJournal = &fs.GuardedWriteJournal{
				Version: fs.GuardedWriteJournalVersion, Intent: *captured, Generation: item.info.UploadGeneration,
			}
			err = item._saveGuardLocked()
		}
	}
	sync := replaces || item._mustSync()
	if err == nil && sync && item.info.Dirty {
		err = item._fsync(true)
	}
	item.mu.Unlock()

	var replaced *Item
	if err == nil {
		replaced, err = item.move(name, newName, sync, mayTake, pause, commit)
	}

	item.mu.Lock()
	if err != nil {
		item.info.MovedTo = oldInfo.MovedTo
		if newObj == nil {
			item.o = oldObject
		}
		if item.info.Dirty && !item.guardActive {
			// What is not cached can only be read from the file that has moved.
			if newObj != nil {
				item.info.MovedTo = newObj.Remote()
			} else if !mayTake { // with the folder above
				item.o, item.info.MovedTo = nil, cmp.Or(oldInfo.MovedTo, newName)
			}
		}
		item.guardJournal, item.info.Fingerprint = oldJournal, oldInfo.Fingerprint
		item.info.UploadGeneration, item.info.UploadAdmission, item.info.UploadGuard = oldInfo.UploadGeneration, oldInfo.UploadAdmission, oldInfo.UploadGuard
		item.info.Unclosed = oldInfo.Unclosed
		item.admissionErr, item.admissionFrozen, item.mayReplace = oldAdmissionErr, oldFrozen, oldMayReplace
	}
	if err != nil && item.info.MovedTo != oldInfo.MovedTo {
		if saveErr := item._save(); saveErr != nil {
			fs.Errorf(name, "vfs cache: failed to save where the remote file is after a failed rename: %v", saveErr)
		}
	}
	item.waited = item.waited && err != nil // a program chose the new name
	if err == nil || pause == nil {
		item.admissionChanging, item.pause = false, nil
	} else if !slices.Contains(pause.items, item) {
		pause.items = append(pause.items, item)
	}
	item.cond.Broadcast()
	item.mu.Unlock()
	if err == nil {
		item.c.writeback.Rename(id, newName)
	}
	if replaced != nil {
		replaced.mu.Lock()
		replaced._unlink()
		replaced.mu.Unlock()
	}
	return err
}

// move gives the files of the item their new name. It returns the item that had
// this name before, if any.
//
// The data and the metadata are two files, so a record of the move is written
// first. From then on a start after a crash finishes the move. No other move of
// one of the names runs meanwhile and nobody creates a file under the old name,
// or the record could be taken for one of another file. overwrites is as for
// Cache.rename.
func (item *Item) move(name, newName string, sync, overwrites bool, pause *Pause, commit renameCommit) (replaced *Item, err error) {
	c := item.c
	c.beginMove(name, newName)
	defer c.endMove(name, newName)
	record, saves := "", 0
	recordMove := func() (err error) {
		item.mu.Lock()
		defer item.mu.Unlock()
		record, saves = "", item.saves
		if item._hasData() {
			if record, err = item._recordMove(name, newName, sync, pause); err != nil && item._setAside(err) {
				err = nil
			}
		}
		return err
	}
	if err = recordMove(); err != nil {
		return nil, err
	}
	err = commit(func() (err error) {
		for {
			replaced, err = item.swap(name, newName, record, overwrites, pause)
			if err == errSetAside {
				err = os.Remove(record)
				record = ""
			} else if err == errDataAppeared {
				err = recordMove()
			} else {
				return err
			}
			if err != nil {
				return err
			}
		}
	})
	if err != nil {
		if record != "" {
			err = errors.Join(err, os.Remove(record))
		}
		return nil, err
	}
	if record != "" {
		item.mu.Lock()
		item._finishMove(name, record, sync, saves)
		item.mu.Unlock()
	}
	return replaced, nil
}

// _recordMove writes the metadata which the item gets under newName next to
// the metadata tree.
//
// call with the lock held
func (item *Item) _recordMove(name, newName string, sync bool, pause *Pause) (record string, err error) {
	if _, err = item.c.createItemDir(newName); err != nil {
		return "", err
	}
	info := item.info
	if err = item.c.fillRecord(&info, name, newName); err != nil {
		return "", err
	}
	if pause != nil {
		record = pause.record // take its place
	}
	if record, err = item._record(info, sync, record); err == nil && pause != nil {
		pause.record = ""
	}
	return record, err
}

// _record writes a record of a move, over the one at record if that is set.
//
// call with the lock held
func (item *Item) _record(info Info, sync bool, record string) (string, error) {
	tmp, err := item._writeInfo(info, sync)
	if err != nil {
		return "", err
	}
	if record == "" {
		prefix := movePrefix
		if info.MoveDir {
			prefix = dirMovePrefix
		}
		record = filepath.Join(item.c.metaTmp, prefix+filepath.Base(tmp))
	}
	if err = os.Rename(tmp, record); err != nil {
		return "", errors.Join(fmt.Errorf("vfs cache item: failed to record a move: %w", err), os.Remove(tmp))
	}
	if sync {
		if err = syncDir(item.c.metaTmp); err != nil {
			return "", errors.Join(fmt.Errorf("vfs cache item: failed to sync metadata directory: %w", err), os.Remove(record))
		}
	}
	return record, nil
}

// errDataAppeared says that the item was opened after the look for its data.
var errDataAppeared = errors.New("vfs cache item: opened during a move")

// errSetAside says that the item can have the new name, but not its data.
var errSetAside = errors.New("vfs cache item: data was set aside")

// _hasData reports whether the item has data that moves with its name.
//
// call with the lock held
func (item *Item) _hasData() bool {
	return item.aside == "" && (item.fd != nil || item._exists())
}

// _setAside takes the data of a file without changes away from its name, if
// programs have it open and it can not follow a rename because of cause. The
// remote file has its new name already, so the item has to get that too, or what
// the programs write would be lost or get the old name. _putBack ends it.
//
// call with the lock held
func (item *Item) _setAside(cause error) bool {
	if item.unlinked || item.info.Dirty || item.opens == 0 && item.handles == 0 {
		return false
	}
	fs.Errorf(item.name, "vfs cache: the data of the open file can not follow a rename yet: %v", cause)
	if item.fd == nil {
		item._remove("it can not follow a rename")
		return !item._exists()
	}
	aside := filepath.Join(item.c.metaTmp, ".aside-"+uuid.NewString()) // the next start removes it
	err := createDir(item.c.metaTmp)
	if err == nil {
		err = os.Rename(item.c.toOSPath(item.name), aside)
	}
	if err != nil {
		fs.Errorf(item.name, "vfs cache: failed to set the data aside: %v", err)
		return false
	}
	item._removeMeta("its data was set aside")
	item.aside = aside
	return true
}

// _putBack gives the data its name after _setAside, before anything changes it
// or looks for it there.
//
// call with the lock held
func (item *Item) _putBack() error {
	if item.aside == "" || item.unlinked {
		return nil
	}
	osPath, err := item.c.createItemDir(item.name)
	if err == nil {
		aside := item.aside
		item.aside = ""
		// The metadata goes first: a start after a kill drops it if there is no
		// data, but keeps data without metadata as possibly unsent.
		if err = item._save(); err == nil {
			err = os.Rename(aside, osPath) // rename takes missing data for none
		}
		if err != nil {
			item._removeMeta("its data can not follow")
			item.aside = aside
		} else {
			err = syncDir(filepath.Dir(osPath))
		}
	}
	if err != nil {
		return fmt.Errorf("vfs cache item: the data can not have its name after a rename: %w", err)
	}
	return nil
}

// swap moves the data of the item, if there is a record, to newName and gives
// it that name. It returns the item which had the name before, if any. If there
// is data without a record it returns errDataAppeared. overwrites is as for
// Cache.rename.
func (item *Item) swap(name, newName, record string, overwrites bool, pause *Pause) (replaced *Item, err error) {
	c := item.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if replaced = c.item[newName]; replaced != nil {
		replaced.mu.Lock()
		defer replaced.mu.Unlock()
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.unlinked {
		return nil, errUnlinked
	}
	if record == "" && item._hasData() {
		return nil, errDataAppeared // or it would stay behind under the old name
	}
	if replaced != nil && !overwrites && replaced.info.Dirty {
		return nil, fmt.Errorf("vfs cache item: %q has changes of its own that are not uploaded", newName)
	}
	if record != "" {
		held := false
		if replaced != nil {
			if held, err = replaced._holdData(); err != nil {
				return nil, err
			}
		}
		osPath, osNewPath := c.toOSPath(name), c.toOSPath(newName)
		err = rename(osPath, osNewPath)
		if err != nil && replaced != nil && replaced.fd != nil {
			// Windows does not replace an open file, but moves it.
			aside := filepath.Join(c.metaTmp, ".replaced-"+filepath.Base(record))
			if asideErr := os.Rename(osNewPath, aside); asideErr == nil {
				if err = rename(osPath, osNewPath); err == nil {
					_ = os.Remove(aside) // or the next start does
				} else {
					err = errors.Join(err, os.Rename(aside, osNewPath))
				}
			}
		}
		if err != nil {
			if held {
				_ = replaced.fd.Close()
				replaced.fd = nil
			}
			if item._setAside(err) {
				return nil, errSetAside
			}
			return nil, err
		}
	} else {
		if replaced != nil {
			c._detach(replaced, "replaced by another file")
		}
		pause.dropRecord()
	}
	if replaced != nil {
		replaced._stopSaveTimer()
		replaced._waitDisk()
		if replaced.aside != "" {
			replaced._removeFile("replaced by another file")
		}
		replaced.unlinked = true
	}
	item._waitDisk()
	delete(c.item, name)
	c.item[newName] = item
	c.moving[name] = true
	item.name = newName
	return replaced, nil
}

// _finishMove puts the metadata in place after the data has moved from name.
// The move can not fail any more.
//
// call with the lock held
func (item *Item) _finishMove(name, record string, sync bool, saves int) {
	check := func(what string, err error) bool {
		if err == nil || os.IsNotExist(err) {
			return true
		}
		fs.Errorf(item.name, "vfs cache: failed to %s after a rename from %q: %v", what, name, err)
		return false
	}
	if sync {
		dir := filepath.Dir(item.c.toOSPath(item.name))
		unlockMutexForCall(&item.mu, func() { check("sync directory", syncDir(dir)) })
	}
	check("remove metadata", os.Remove(item.c.toOSPathMeta(name)))
	if item.unlinked {
		check("remove record", os.Remove(record))
		return
	}
	var err error
	if item.saves != saves { // a write that was running saved more ranges
		info := item.info
		if err = item.c.fillRecord(&info, name, item.name); err == nil {
			info.MoveData, info.MoveOver = info.MoveOver, "" // it has moved
		}
		var tmp string
		if err == nil {
			tmp, err = item._writeInfo(info, sync)
		}
		if err == nil {
			err = os.Rename(tmp, record)
		}
	}
	item.savedInfo, item.loadedInfo = nil, nil
	if err == nil {
		err = os.Rename(record, item.c.toOSPathMeta(item.name))
	}
	if !check("replace metadata", err) {
		// Metadata of the replaced file must not meet this data.
		item._removeMeta("rename")
		item.admissionUnsaved = true
		check("remove record", os.Remove(record))
	} else if !sync {
		if item.info.Dirty {
			item.c.syncSoon(item)
		}
	} else {
		dir := filepath.Dir(item.c.toOSPathMeta(item.name))
		unlockMutexForCall(&item.mu, func() { check("sync metadata directory", syncDir(dir)) })
	}
}

// _holdData opens the data for file handles which have not used it yet, before
// the item loses its name. It returns whether it did. An open which waits for
// the downloaders of another version has no data yet, and they must not get a
// file to write to.
//
// call with the lock held
func (item *Item) _holdData() (held bool, err error) {
	if item.unlinked || item.handles == 0 || item.fd != nil || item.closing != nil {
		return false, nil
	}
	fd, err := file.OpenFile(item.c.toOSPath(item.name), os.O_RDWR, 0)
	if os.IsNotExist(err) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("vfs cache: failed to keep the data for open handles: %w", err)
	}
	item.fd = fd
	return true, nil
}

// _openUnlinked opens an item which has lost its name. The handles that hold
// it read the file as it was then, and their writes are lost.
//
// call with the lock held
func (item *Item) _openUnlinked(o fs.Object) (err error) {
	if item.opens == 0 && item.graceTimer != nil {
		item.graceTimer.Stop()
		item.graceTimer = nil
	}
	if item.fd == nil {
		if o == nil {
			return errUnlinked
		}
		// Nothing was cached, so all of it comes from the remote.
		if err = createDir(item.c.metaTmp); err != nil {
			return err
		}
		fd, err := os.CreateTemp(item.c.metaTmp, ".unlinked-*")
		if err != nil {
			return fmt.Errorf("vfs cache item: failed to create file for a replaced file: %w", err)
		}
		_ = os.Remove(fd.Name()) // or the next start does
		item.fd, item.o, item.info.Rs = fd, o, nil
		item._updateFingerprint()
		if err = item._truncate(o.Size()); err != nil {
			item.fd = nil
			return errors.Join(err, fd.Close())
		}
		item.info.Size = max(0, o.Size())
	} else if item.o == nil {
		item.o = o
	}
	item.opens++
	return nil
}

// _checkUnlinkedSource reports whether the missing parts of an item which has
// lost its name can still be read from the remote, where another file may have
// taken the name too.
//
// call with the lock held
func (item *Item) _checkUnlinkedSource() (err error) {
	if item.o == nil {
		return errUnlinked
	}
	if o, ok := item.o.(fs.IDer); ok && o.ID() != "" {
		return nil // it is read by its ID
	}
	remote, fingerprint, current := item.o.Remote(), item.info.Fingerprint, fs.Object(nil)
	unlockMutexForCall(&item.mu, func() {
		current, err = item.c.fremote.NewObject(item.c.ctx, remote)
	})
	if err == nil && fs.Fingerprint(item.c.ctx, current, item.c.opt.FastFingerprint) != fingerprint {
		err = fs.ErrorObjectNotFound
	}
	if err != nil {
		return fmt.Errorf("%w: %w", errUnlinked, err)
	}
	return nil
}
