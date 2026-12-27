// Package vfscache deals with caching of files locally for the VFS layer
package vfscache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/fs"
	fscache "github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/lib/diskusage"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/file"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/lib/systemd"
	"github.com/rclone/rclone/vfs/vfscache/writeback"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// The order of the locks, for all of vfs and vfscache:
//
//	Dir.mu, File.mu, Cache.mu, Item.mu
//	downloaders.mu, Item.mu
//	writeback.mu, Item.mu
//
// Only who holds Cache.mu may hold the locks of two items. So nobody who holds an
// Item.mu waits for another Item.mu or for Cache.mu, and with Cache.mu held it is
// safe to wait for any Item.mu. preservedMu, pausedMu and syncMu come last.

// FIXME need to purge cache nodes which don't have backing files and aren't dirty
// these may get created by the VFS layer or may be orphans from reload()

// Cache opened files
type Cache struct {
	// read only - no locking needed to read these
	ctx        context.Context                       // context for cache lifetime
	fremote    fs.Fs                                 // fs for the remote we are caching
	fcache     fs.Fs                                 // fs for the cache directory
	fcacheMeta fs.Fs                                 // fs for the cache metadata directory
	opt        *vfscommon.Options                    // vfs Options
	root       string                                // root of the cache directory
	metaRoot   string                                // root of the cache metadata directory
	metaTmp    string                                // fork-owned temporary directory for atomic metadata saves
	run        string                                // identifies this Cache in the metadata it saves
	dedicated  string                                // parent holding vfs/ and vfsMeta/ for this cache
	hashType   hash.Type                             // hash to use locally and remotely
	hashOption *fs.HashesOption                      // corresponding OpenOption
	writeback  *writeback.WriteBack                  // holds Items for writeback
	avFn       AddVirtualFn                          // if set, can be called to add dir entries
	localFn    func(remote string, size int64) error // if set, adds a local-only overlay entry
	localRmFn  func(remote string)                   // if set, drops a local-only overlay entry
	uploadedFn UploadedFn                            // gets the object of each uploaded file, protected by mu
	uploaded   map[string]fs.Object                  // objects from before uploadedFn was set, protected by mu

	reconcileWG   sync.WaitGroup     // background guarded reconciliations
	syncWG        sync.WaitGroup     // syncer and cleaner
	syncMu        sync.Mutex         // protects toSync
	toSync        map[*Item]struct{} // new files to sync in the background
	syncKick      chan struct{}      // toSync has items
	syncDelay     time.Duration      // how long to collect items
	noHoles       sync.Once          // says that the file system does not know its holes
	reserveMu     sync.Mutex         // protects the reserve file
	hasCleaner    atomic.Bool        // the cleaner runs
	mu            sync.Mutex         // protects the following variables
	cond          sync.Cond          // cond lock for synchronous cache cleaning
	item          map[string]*Item   // files/directories in the cache
	errItems      map[string]error   // items in error state
	used          int64              // total size of files in the cache
	outOfSpace    bool               // out of space
	cleanerKicked bool               // some thread kicked the cleaner upon out of space
	kickerMu      sync.Mutex         // mutex for cleanerKicked
	kick          chan struct{}      // channel for kicking clear to start
	preservedUsed int64              // bytes held by kept-aside unreadable-metadata data files
	preservedNote bool               // the quota note about preserved data was logged
	cleaned       [5]int64           // what the last log line of clean said, only for clean
	cleanedAt     time.Time          // and when

	moving map[string]bool // names of running moves, true for an old one that is free already, protected by mu
	moved  *sync.Cond      // signals the end of a move, uses mu

	unsettled map[string][]string // names of moves with errMoveUnknown by record, protected by mu
	forgetFn  func(name string)   // if set, makes the directory tree list a file again, protected by mu

	pausedMu sync.Mutex // protects paused; never held while taking another lock
	paused   []*Pause   // those of directories

	preservedMu sync.Mutex          // protects preserved; never held while taking another lock
	preserved   map[string]struct{} // OS paths of kept-aside unreadable-metadata data files

}

// AddVirtualFn if registered by the WithAddVirtual method, can be
// called to register the object or directory at remote as a virtual
// entry in directory listings.
//
// This is used when reloading the Cache and uploading items need to
// go into the directory tree.
type AddVirtualFn func(remote string, size int64, isDir bool) error

// UploadedFn gets the object of a file after its upload. name is the one of
// the item.
type UploadedFn func(name string, o fs.Object)

// SetUploaded sets the function which gives uploaded objects to the directory
// tree. It gets those of the uploads which are done already at once.
func (c *Cache) SetUploaded(fn UploadedFn) {
	c.mu.Lock()
	c.uploadedFn = fn
	uploaded := c.uploaded
	c.uploaded = nil
	c.mu.Unlock()
	for name, o := range uploaded {
		fn(name, o)
	}
}

// SetForget sets the function which makes the directory tree list a file again
// that moved on the remote.
func (c *Cache) SetForget(fn func(name string)) {
	c.mu.Lock()
	c.forgetFn = fn
	c.mu.Unlock()
}

// noteUploaded gives an uploaded object to the directory tree. The file handle
// which queued the upload may be of an earlier run or of an entry that the tree
// has forgotten.
func (c *Cache) noteUploaded(name string, o fs.Object) {
	c.mu.Lock()
	fn := c.uploadedFn
	if fn == nil {
		if c.uploaded == nil {
			c.uploaded = make(map[string]fs.Object)
		}
		c.uploaded[name] = o
	}
	c.mu.Unlock()
	if fn != nil {
		fn(name, o)
	}
}

// New creates a new cache hierarchy for fremote
//
// This starts background goroutines which can be cancelled with the
// context passed in.
func New(ctx context.Context, fremote fs.Fs, opt *vfscommon.Options, avFn AddVirtualFn) (*Cache, error) {
	// Get cache root path.
	// We need it in two variants: OS path as an absolute path with UNC prefix,
	// OS-specific path separators, and encoded with OS-specific encoder. Standard path
	// without UNC prefix, with slash path separators, and standard (internal) encoding.
	// Care must be taken when creating OS paths so that the ':' separator following a
	// drive letter is not encoded (e.g. into unicode fullwidth colon).
	var err error
	parentOSPath := config.GetCacheDir() // Assuming string contains a local absolute path in OS encoding
	fs.Debugf(fremote, "vfs cache: root is %q", parentOSPath)
	parentPath := fromOSPath(parentOSPath)

	// Get a relative cache path representing the remote.
	relativeDirPath := fremote.Root() // This is a remote path in standard encoding
	if runtime.GOOS == "windows" {
		if strings.HasPrefix(relativeDirPath, `//?/`) {
			relativeDirPath = relativeDirPath[2:] // Trim off the "//" for the result to be a valid when appending to another path
		}
	}
	relativeDirPath = fremote.Name() + "/" + relativeDirPath
	relativeDirPath = clean(relativeDirPath)
	relativeDirOSPath := toOSPath(relativeDirPath)

	// Create cache root dirs
	var dataOSPath, metaOSPath string
	if dataOSPath, metaOSPath, err = createRootDirs(parentOSPath, relativeDirOSPath); err != nil {
		return nil, err
	}
	fs.Debugf(fremote, "vfs cache: data root is %q", dataOSPath)
	fs.Debugf(fremote, "vfs cache: metadata root is %q", metaOSPath)
	metaTmpOSPath := file.UNCPath(filepath.Join(parentOSPath, "vfsMeta", metaTmpDir, relativeDirOSPath))
	// Get (create) cache backends
	var fdata, fmeta fs.Fs
	if fdata, fmeta, err = getBackends(ctx, parentPath, relativeDirPath); err != nil {
		return nil, err
	}
	hashType, hashOption := operations.CommonHash(ctx, fdata, fremote)

	// Create the cache object
	c := &Cache{
		ctx:        ctx,
		fremote:    fremote,
		fcache:     fdata,
		fcacheMeta: fmeta,
		opt:        opt,
		root:       dataOSPath,
		metaRoot:   metaOSPath,
		metaTmp:    metaTmpOSPath,
		dedicated:  parentOSPath,
		run:        uuid.NewString(),
		item:       make(map[string]*Item),
		moving:     make(map[string]bool),
		unsettled:  make(map[string][]string),
		errItems:   make(map[string]error),
		preserved:  make(map[string]struct{}),
		hashType:   hashType,
		hashOption: hashOption,
		writeback:  writeback.New(ctx, opt),
		avFn:       avFn,
		syncKick:   make(chan struct{}, 1),
		syncDelay:  time.Second,
	}

	c.moved = sync.NewCond(&c.mu)
	if guard, ok := fremote.(fs.GuardedWriteFs); ok && guard.GuardedWriteEnabled() {
		c.writeback.SetTerminalStops(true)
	}

	if err = c.finishSaves(); err != nil {
		return nil, fmt.Errorf("failed to clear metadata temporary directory: %w", err)
	}

	// load in the cache and metadata off disk
	c.writeback.Suspend() // until all are known, as the oldest goes first
	err = c.reload(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load cache: %w", err)
	}
	unsent, _ := c.unsent()
	if due, next := c.writeback.Resume(); unsent != "" {
		then := ""
		if next > 0 {
			then = fmt.Sprintf(", the next one in %v", next.Round(time.Second))
		}
		fs.Logf(fremote, "vfs cache: %s, %d of them are due now%s", unsent, due, then)
	}

	// Remove any empty directories
	c.purgeEmptyDirs("", true)

	// Create a channel for cleaner to be kicked upon out of space con
	c.kick = make(chan struct{}, 1)
	c.cond = sync.Cond{L: &c.mu}

	c.reserveMu.Lock()
	_ = c._fillReserve() // logged there
	c.reserveMu.Unlock()
	c.hasCleaner.Store(true)
	c.syncWG.Go(func() { c.cleaner(ctx) })
	c.syncWG.Go(func() { c.syncer(ctx) })
	if len(c.unsettled) > 0 {
		c.syncWG.Go(func() { c.settleMoves(ctx) })
	}

	return c, nil
}

// Stats returns info about the Cache
func (c *Cache) Stats() (out rc.Params) {
	out = make(rc.Params)
	// read only - no locking needed to read these
	out["path"] = c.root
	out["pathMeta"] = c.metaRoot
	out["hashType"] = c.hashType

	uploadsInProgress, uploadsQueued := c.writeback.Stats()
	out["uploadsInProgress"] = uploadsInProgress
	out["uploadsQueued"] = uploadsQueued

	c.mu.Lock()
	defer c.mu.Unlock()

	out["files"] = len(c.item)
	out["erroredFiles"] = len(c.errItems)
	out["bytesUsed"] = c.used
	out["outOfSpace"] = c.outOfSpace

	return out
}

// Queue returns info about the Cache
func (c *Cache) Queue() (out rc.Params) {
	out = make(rc.Params)
	queue := c.writeback.Queue()
	c.findHeld(queue)
	out["queue"] = queue
	return out
}

// findHeld adds the reason to files that were cut off, which is otherwise only
// known once the upload is due.
func (c *Cache) findHeld(queue []writeback.QueueInfo) {
	for i := range queue {
		if item := c.DirtyItem(queue[i].Name); item != nil && queue[i].Held == "" {
			queue[i].Held = item.cutOffReason()
		}
	}
}

// Changed returns a channel which gets a value after changes of the upload
// queue. It is for one reader.
func (c *Cache) Changed() <-chan struct{} {
	return c.writeback.Changed()
}

// Status returns the space for the cache and what waits in the upload queue,
// with at most maxFiles of its files.
func (c *Cache) Status(maxFiles int) fs.CacheStatus {
	queue := c.writeback.Queue()
	status := fs.CacheStatus{Dir: c.root, WaitingFiles: len(queue)}
	for i := range queue {
		status.WaitingBytes += queue[i].Size
	}
	queue = queue[:min(len(queue), maxFiles)]
	c.findHeld(queue)
	for _, file := range queue {
		status.Files = append(status.Files, fs.WaitingFile{
			Remote:    file.Name,
			Size:      file.Size,
			DueIn:     file.Expiry,
			Tries:     file.Tries,
			Uploading: file.Uploading,
			Held:      file.Held,
		})
	}
	if du, err := diskusage.New(c.dedicated); err == nil {
		status.TotalBytes, status.FreeBytes = int64(du.Total), int64(du.Available)
	}
	c.mu.Lock()
	status.UsedBytes = c.used
	c.mu.Unlock()
	return status
}

// QueueSetExpiry updates the expiry of a single item in the upload queue
//
// The expiry time is set to expiry + relative if expiry is passed in,
// otherwise the expiry of the item is used.
func (c *Cache) QueueSetExpiry(id writeback.Handle, expiry time.Time, relative time.Duration) error {
	return c.writeback.SetExpiry(id, expiry, relative)
}

// metaTmpDir holds temporary metadata files outside every mirrored metadata
// tree. '#' cannot occur in a remote name, so it never collides with one.
const metaTmpDir = "#vfsMetaTmp"

// movePrefix starts the name of the record of a move, see Item._recordMove.
const movePrefix = "move-"

// dirMovePrefix is that of a directory. It sorts behind movePrefix, as the
// interrupted move of a file in the directory has to be finished first.
const dirMovePrefix = "movedir-"

// The metadata of changed files must be saved on a full disk too, or they can be
// neither read nor uploaded. So this file keeps some space for that. finishSaves
// removes it at the start, which makes room for the reload.
const (
	reserveFile = ".reserve"
	reserveSize = 1 << 20
	reserveStep = 64 << 10
)

// withReserve runs save, which writes a small file. If the disk is full it does
// that with space from the reserve.
func (c *Cache) withReserve(save func() error) error {
	err := save()
	if !fserrors.IsErrNoSpace(err) {
		return err
	}
	c.reserveMu.Lock()
	defer c.reserveMu.Unlock()
	osPath := filepath.Join(c.metaTmp, reserveFile)
	for fserrors.IsErrNoSpace(err) {
		fi, statErr := os.Stat(osPath)
		if statErr != nil || fi.Size() == 0 {
			return err
		}
		if truncErr := os.Truncate(osPath, max(0, fi.Size()-reserveStep)); truncErr != nil {
			return errors.Join(err, truncErr)
		}
		err = save()
	}
	_ = c._fillReserve() // logged there
	return err
}

// checkReserve fails if the disk is so full that the metadata of a file could not
// be saved.
func (c *Cache) checkReserve() error {
	c.reserveMu.Lock()
	defer c.reserveMu.Unlock()
	err := c._fillReserve()
	if fi, statErr := os.Stat(filepath.Join(c.metaTmp, reserveFile)); err != nil && (statErr != nil || fi.Size() < reserveStep) {
		return fmt.Errorf("vfs cache: no space for metadata: %w", err)
	}
	return nil
}

// _fillReserve makes the reserve as large as it should be, or as the disk allows.
// Then it returns an error.
//
// Call with reserveMu held.
func (c *Cache) _fillReserve() error {
	osPath := filepath.Join(c.metaTmp, reserveFile)
	if fi, err := os.Stat(osPath); err == nil && fi.Size() >= reserveSize {
		return nil
	}
	err := createDir(c.metaTmp)
	if err == nil {
		var out *os.File
		if out, err = file.OpenFile(osPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600); err == nil {
			for fi, statErr := out.Stat(); err == nil && statErr == nil && fi.Size() < reserveSize; fi, statErr = out.Stat() {
				_, err = out.Write(make([]byte, 4096))
			}
			err = errors.Join(err, out.Close())
		}
	}
	if err != nil {
		fs.Debugf(c.fremote, "vfs cache: no full reserve for metadata: %v", err)
	}
	return err
}

// finishSaves finishes the moves which a crash interrupted and removes
// interrupted saves, whose target was never replaced.
func (c *Cache) finishSaves() error {
	entries, err := os.ReadDir(c.metaTmp)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.ctx), moveCheckTimeout)
	defer cancel()
	for _, entry := range entries {
		if entry.IsDir() {
			continue // of a cache for a directory of this remote
		}
		osPath := filepath.Join(c.metaTmp, entry.Name())
		if strings.HasPrefix(entry.Name(), movePrefix) || strings.HasPrefix(entry.Name(), dirMovePrefix) {
			if err := c.finishMove(ctx, osPath); err != nil {
				fs.Errorf(c.fremote, "vfs cache: failed to finish an interrupted rename: %v", err)
			}
		} else if err := os.Remove(osPath); err != nil && !os.IsNotExist(err) {
			fs.Errorf(c.fremote, "vfs cache: failed to remove an interrupted metadata save: %v", err)
		}
	}
	return nil
}

func (c *Cache) finishMove(ctx context.Context, record string) error {
	body, err := os.ReadFile(record)
	if err != nil {
		return err
	}
	var info Info
	if err = json.Unmarshal(body, &info); err != nil || info.MoveTo == "" || info.MoveData == "" {
		fs.Errorf(c.fremote, "vfs cache: ignoring a damaged or old record of a rename: %v", err)
		return os.Remove(record)
	}
	from, to := info.MoveFrom, info.MoveTo
	if info.MoveDir {
		return c.finishDirMove(record, info)
	} else if info.MoveCheck {
		goOn, err := c.checkRemoteMove(ctx, record, info)
		if errors.Is(err, errMoveUnknown) {
			c.mu.Lock()
			c.unsettled[record] = []string{from, to}
			c.mu.Unlock()
			return fmt.Errorf("%q to %q: %w", from, to, err)
		} else if err != nil {
			_, keepErr := c.keepData(to) // or it could be sent over the file that moved
			return errors.Join(err, keepErr, os.Remove(record))
		} else if !goOn {
			return nil
		}
		return c.finishMove(ctx, record)
	}
	fromID, fromErr := dataID(c.toOSPath(from))
	toID, toErr := dataID(c.toOSPath(to))
	if err = errors.Join(fromErr, toErr); err != nil {
		return errors.Join(err, os.Remove(record))
	}
	copied := c.wasCopied(info)
	isNew, isOld := sameData(toID, info.MoveData, copied), sameData(toID, info.MoveOver, copied)
	switch same := c.sameFile(info, to); {
	case same && sameData(fromID, info.MoveData, copied) && c.sameFile(info, from):
		if _, err = c.createItemDir(to); err != nil {
			return errors.Join(err, os.Remove(record))
		}
		if err = rename(c.toOSPath(from), c.toOSPath(to)); err != nil {
			return errors.Join(err, os.Remove(record))
		}
		fromID = noData
	case same && isNew && !isOld: // the data has moved already
		if _, err = c.createItemDir(to); err != nil {
			return errors.Join(err, os.Remove(record))
		}
	case same && isNew == isOld && toID != noData && (copied || sameData(toID, info.MoveData, true)) && (fromID == noData || !c.sameFile(info, from)):
		// It can be the only copy of unsent changes, but also the replaced file.
		kept, err := c.keepData(to)
		fs.Errorf(to, "vfs cache: rclone ended while %q was renamed to this, and the cached data can be of either file. Kept it as %q", from, filepath.Base(kept))
		return errors.Join(err, os.Remove(record))
	default:
		return c.ignoreRecord(record, info)
	}
	// Whatever fails, the record goes. A later start would move another file.
	if fromID == noData {
		if err = os.Remove(c.toOSPathMeta(from)); err != nil && !os.IsNotExist(err) {
			fs.Errorf(from, "vfs cache: failed to remove metadata of a renamed file: %v", err)
		}
	}
	if err = os.Rename(record, c.toOSPathMeta(to)); err != nil {
		kept, keepErr := c.keepData(to)
		return errors.Join(fmt.Errorf("failed to replace metadata, kept the data of %q as %q: %w", to, filepath.Base(kept), err), keepErr, os.Remove(record))
	}
	fs.Infof(to, "vfs cache: finished an interrupted rename from %q", from)
	return nil
}

// keepData puts the data of a file aside whose metadata can not be used.
func (c *Cache) keepData(name string) (kept string, err error) {
	if kept, err = keepAside(c.toOSPath(name)); errors.Is(err, os.ErrNotExist) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	c.addPreserved(kept)
	if err = os.Remove(c.toOSPathMeta(name)); os.IsNotExist(err) {
		err = nil
	}
	return kept, err
}

// metaTempName matches the names os.CreateTemp gives metadata saves.
var metaTempName = regexp.MustCompile(`^\.admission-[0-9]+$`)

// createDir creates a directory path, along with any necessary parents
func createDir(dir string) error {
	return file.MkdirAll(dir, 0700)
}

// createRootDir creates a single cache root directory
func createRootDir(parentOSPath string, name string, relativeDirOSPath string) (path string, err error) {
	path = file.UNCPath(filepath.Join(parentOSPath, name, relativeDirOSPath))
	err = createDir(path)
	return
}

// createRootDirs creates all cache root directories
func createRootDirs(parentOSPath string, relativeDirOSPath string) (dataOSPath string, metaOSPath string, err error) {
	if dataOSPath, err = createRootDir(parentOSPath, "vfs", relativeDirOSPath); err != nil {
		err = fmt.Errorf("failed to create data cache directory: %w", err)
	} else if metaOSPath, err = createRootDir(parentOSPath, "vfsMeta", relativeDirOSPath); err != nil {
		err = fmt.Errorf("failed to create metadata cache directory: %w", err)
	}
	return
}

// createItemDir creates the directory for named item in all cache roots
//
// Returns an os path for the data cache file.
func (c *Cache) createItemDir(name string) (string, error) {
	parent := vfscommon.FindParent(name)
	parentPath := c.toOSPath(parent)
	err := createDir(parentPath)
	if err != nil {
		return "", fmt.Errorf("failed to create data cache item directory: %w", err)
	}
	parentPathMeta := c.toOSPathMeta(parent)
	err = createDir(parentPathMeta)
	if err != nil {
		return "", fmt.Errorf("failed to create metadata cache item directory: %w", err)
	}
	return c.toOSPath(name), nil
}

// getBackend gets a backend for a cache root dir
func getBackend(ctx context.Context, parentPath string, name string, relativeDirPath string) (fs.Fs, error) {
	// Make sure we turn off the global links flag as it overrides the backend specific one
	ctx, ci := fs.AddConfig(ctx)
	ci.Links = false
	path := fmt.Sprintf(":local,encoding='%v',links=false:%s/%s/%s", encoder.OS, parentPath, name, relativeDirPath)
	return fscache.Get(ctx, path)
}

// getBackends gets backends for all cache root dirs
func getBackends(ctx context.Context, parentPath string, relativeDirPath string) (fdata fs.Fs, fmeta fs.Fs, err error) {
	if fdata, err = getBackend(ctx, parentPath, "vfs", relativeDirPath); err != nil {
		err = fmt.Errorf("failed to get data cache backend: %w", err)
	} else if fmeta, err = getBackend(ctx, parentPath, "vfsMeta", relativeDirPath); err != nil {
		err = fmt.Errorf("failed to get metadata cache backend: %w", err)
	}
	return
}

// clean returns the cleaned version of name for use in the index map
//
// name should be a remote path not an osPath
func clean(name string) string {
	name = strings.Trim(name, "/")
	name = path.Clean(name)
	if name == "." || name == "/" {
		name = ""
	}
	return name
}

// fromOSPath turns a OS path into a standard/remote path
func fromOSPath(osPath string) string {
	return encoder.OS.ToStandardPath(filepath.ToSlash(osPath))
}

// toOSPath turns a standard/remote path into an OS path
func toOSPath(standardPath string) string {
	return filepath.FromSlash(encoder.OS.FromStandardPath(standardPath))
}

// toOSPath turns a remote relative name into an OS path in the cache
func (c *Cache) toOSPath(name string) string {
	return filepath.Join(c.root, toOSPath(name))
}

// toOSPathMeta turns a remote relative name into an OS path in the
// cache for the metadata
func (c *Cache) toOSPathMeta(name string) string {
	return filepath.Join(c.metaRoot, toOSPath(name))
}

// _makeRoom removes what a deleted folder left in the cache where the file name
// goes, or a deleted file where a folder above it goes. Unsent changes stay. It
// reports whether the lock was released meanwhile.
//
// call with cache mutex locked
func (c *Cache) _makeRoom(name string) (released bool) {
	var old []*Item
	fi, err := os.Lstat(c.toOSPath(name))
	if err != nil {
		for dir := vfscommon.FindParent(name); dir != ""; dir = vfscommon.FindParent(dir) {
			if item := c.item[dir]; item != nil {
				old = append(old, item)
			}
		}
	} else if fi.IsDir() {
		for below, item := range c.item {
			if strings.HasPrefix(below, name+"/") {
				old = append(old, item)
			}
		}
	}
	for _, item := range old {
		if item.inGrace() {
			released = true
			c.mu.Unlock()
			item.endGrace()
			c.mu.Lock()
		}
		item.mu.Lock() // nobody looks again later, so this waits for a busy item
		if c.item[item.name] == item {
			c._removeNotInUse(item, 0, false)
		}
		item.mu.Unlock()
	}
	if err == nil && fi.IsDir() {
		c.purgeEmptyDirs(name, false)
	}
	return released
}

// makeRoom is _makeRoom without the lock held.
func (c *Cache) makeRoom(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c._makeRoom(clean(name))
}

// _get gets name from the cache or creates a new one
//
// It returns the item and found as to whether this item was found in
// the cache (or just created).
//
// name should be a remote path not an osPath
//
// must be called with mu held
func (c *Cache) _get(name string) (item *Item, found bool) {
	for {
		for c.moving[name] {
			c.moved.Wait()
		}
		item = c.item[name]
		found = item != nil
		if c._isUnsettled(name) {
			item = &Item{c: c, name: name}
			item.cond = sync.Cond{L: &item.mu}
			item._unreadableMeta(errMoveUnknown)
			return item, false
		}
		if found {
			return item, true
		}
		if !c._makeRoom(name) {
			item = newItem(c, name)
			c.item[name] = item
			return item, false
		}
	}
}

// beginMove waits until no other move of one of the names runs. The caller has
// to call endMove.
func (c *Cache) beginMove(name, newName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		_, busy := c.moving[name]
		_, newBusy := c.moving[newName]
		if !busy && !newBusy {
			break
		}
		c.moved.Wait()
	}
	c.moving[name], c.moving[newName] = false, false
}

func (c *Cache) endMove(name, newName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.moving, name)
	delete(c.moving, newName)
	c.moved.Broadcast()
}

// put puts item in the cache if the cleaner has dropped it, unless it has lost
// its name meanwhile.
func (c *Cache) put(item *Item) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	item.mu.Lock()
	name, unlinked := item.name, item.unlinked
	item.mu.Unlock()
	oldItem := c.item[name]
	if unlinked || oldItem == item {
		return nil
	}
	if oldItem != nil {
		oldItem.mu.Lock()
		defer oldItem.mu.Unlock()
		if oldItem.opens != 0 {
			return fmt.Errorf("internal error: item %q already open in the cache", name)
		}
	}
	c.item[name] = item
	return nil
}

// InUse returns whether the name is in use in the cache
//
// name should be a remote path not an osPath
func (c *Cache) InUse(name string) bool {
	name = clean(name)
	c.mu.Lock()
	item := c.item[name]
	c.mu.Unlock()
	if item == nil {
		return false
	}
	return item.inUse()
}

// RootOSPath returns the on-disk root of this cache's data directory.
//
// Offline quarantine takes the exclusive form of the shared lock a running
// client holds while it serves writes.
func (c *Cache) RootOSPath() string {
	return c.root
}

// DedicatedRootOSPath returns the parent directory that holds this cache's
// data and metadata trees. Offline quarantine operates on that root.
func (c *Cache) DedicatedRootOSPath() string {
	return c.dedicated
}

// DirtyItem returns the Item if it exists in the cache **and** is
// dirty otherwise it returns nil.
//
// name should be a remote path not an osPath
func (c *Cache) DirtyItem(name string) (item *Item) {
	name = clean(name)
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		item = c.item[name]
		if item == nil {
			return nil
		}
		// An item can hold its lock while the disk syncs, and the others must not
		// wait for that. Meanwhile a file with changes can get the name.
		c.mu.Unlock()
		dirty := item.IsDirty()
		c.mu.Lock()
		if c.item[name] != item {
			continue
		}
		if !dirty {
			return nil
		}
		return item
	}
}

// items returns all items. Their locks can then be taken without the one of the
// cache.
func (c *Cache) items() []*Item {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Collect(maps.Values(c.item))
}

// oldestFirst returns the items that keep does not hold back, by their time of
// access. It calls keep with the item mutex locked.
func (c *Cache) oldestFirst(keep func(item *Item) bool) (items []*Item) {
	type accessed struct {
		item  *Item
		atime time.Time
	}
	var found []accessed
	for _, item := range c.items() {
		item.mu.Lock()
		if !keep(item) {
			found = append(found, accessed{item, item.info.ATime})
		}
		item.mu.Unlock()
	}
	slices.SortFunc(found, func(a, b accessed) int { return a.atime.Compare(b.atime) })
	for _, f := range found {
		items = append(items, f.item)
	}
	return items
}

// _tryLock locks an item for the cleaner, unless it is busy or not in the cache
// any more. Then its files can be those of another item.
//
// call with cache mutex locked
func (c *Cache) _tryLock(item *Item) bool {
	if !item.mu.TryLock() {
		return false
	}
	if c.item[item.name] != item {
		item.mu.Unlock()
		return false
	}
	return true
}

// HeldItem returns the sticky held reason for name, or "" if it is runnable.
//
// name should be a remote path not an osPath
func (c *Cache) HeldItem(name string) string {
	return c.heldItem(name, (*Item).HeldReason)
}

// GuardHeldItem is HeldItem for guard holds only. A write-back conflict hold
// does not protect the file from an explicit remove or rename.
func (c *Cache) GuardHeldItem(name string) string {
	return c.heldItem(name, (*Item).guardHeldReason)
}

// InConflict reports whether the remote refused the changes under name, as it
// has another file with this name.
func (c *Cache) InConflict(name string) bool {
	item := c.DirtyItem(name)
	if item == nil {
		return false
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.info.Conflict
}

// CompletesCutOff reports whether newName is held for nothing else than that it was
// cut off, and name is a complete file which can replace it.
func (c *Cache) CompletesCutOff(name, newName string) bool {
	if c.HeldItem(newName) != errHeldCutOff.Error() {
		return false
	}
	item := c.DirtyItem(name)
	if item == nil {
		return true
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	return !item.info.Unclosed && !item._isCutOff()
}

func (c *Cache) heldItem(name string, reason func(*Item) string) string {
	name = clean(name)
	if c.isUnsettled(name) {
		return errMoveUnknown.Error()
	}
	c.mu.Lock()
	item := c.item[name]
	c.mu.Unlock()
	if item == nil {
		return ""
	}
	return reason(item)
}

// HeldInTree reports whether any held generation lives at or below dir.
func (c *Cache) HeldInTree(dir string) bool {
	return c.heldInTree(dir, (*Item).HeldReason)
}

// GuardHeldInTree is HeldInTree for guard holds only.
func (c *Cache) GuardHeldInTree(dir string) bool {
	return c.heldInTree(dir, (*Item).guardHeldReason)
}

func (c *Cache) heldInTree(dir string, reason func(*Item) string) bool {
	dir = clean(dir)
	prefix := dir + "/"
	c.mu.Lock()
	items := make([]*Item, 0, len(c.item))
	for name, item := range c.item {
		if name == dir || strings.HasPrefix(name, prefix) {
			items = append(items, item)
		}
	}
	unsettled := false
	for _, names := range c.unsettled {
		for _, name := range names {
			unsettled = unsettled || name == dir || strings.HasPrefix(name, prefix)
		}
	}
	c.mu.Unlock()
	if unsettled {
		return true
	}
	for _, item := range items {
		if reason(item) != "" {
			return true
		}
	}
	return false
}

// AddLocal registers a local-only directory entry through the VFS callback.
// It never resolves or creates anything on the remote.
func (c *Cache) AddLocal(remote string, size int64) error {
	if c.localFn == nil {
		return errors.New("no local overlay function registered")
	}
	return c.localFn(remote, size)
}

// SetLocalRemove registers the callback which drops a local-only overlay entry
// once its generation was adopted, so a listing binds the real object.
func (c *Cache) SetLocalRemove(fn func(remote string)) {
	c.localRmFn = fn
}

// guardReconcileSleep, when set, replaces the background backoff wait.
var guardReconcileSleep atomic.Pointer[func(context.Context, time.Duration) bool]

// SetGuardReconcileSleepForTest replaces the wait between background guarded
// reconciliations for caches started afterwards and returns a restore
// function. It exists for tests only.
func SetGuardReconcileSleepForTest(fn func(ctx context.Context, d time.Duration) bool) (restore func()) {
	previous := guardReconcileSleep.Swap(&fn)
	return func() { guardReconcileSleep.Store(previous) }
}

// reconcileSleep waits d and reports false once ctx ends.
func reconcileSleep(ctx context.Context, d time.Duration) bool {
	if fn := guardReconcileSleep.Load(); fn != nil {
		return (*fn)(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// syncSoon has the item synced in the background. So a power cut loses at most
// the last seconds, and closing a new file does not wait for the disk.
func (c *Cache) syncSoon(item *Item) {
	c.syncMu.Lock()
	if c.toSync == nil {
		c.toSync = make(map[*Item]struct{})
	}
	c.toSync[item] = struct{}{}
	c.syncMu.Unlock()
	select {
	case c.syncKick <- struct{}{}:
	default:
	}
}

// syncer syncs the items of syncSoon until the context is cancelled.
func (c *Cache) syncer(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.syncKick:
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(c.syncDelay):
		}
		c.syncMu.Lock()
		items := c.toSync
		c.toSync = nil
		c.syncMu.Unlock()
		dirs := make(map[string]struct{})
		for item := range items {
			if ctx.Err() != nil {
				return
			}
			name, err := item.syncNew(dirs)
			if err != nil {
				fs.Errorf(name, "vfs cache: failed to sync a new file, a power cut may lose it before its upload: %v", err)
			}
		}
		for dir := range dirs {
			if err := syncDir(dir); err != nil && !os.IsNotExist(err) {
				fs.Errorf(nil, "vfs cache: failed to sync directory: %v", err)
			}
		}
	}
}

// WaitGuardedReconcile waits for background guarded reconciliations, which
// end once the cache context is cancelled.
func (c *Cache) WaitGuardedReconcile() {
	c.reconcileWG.Wait()
}

// Wait ends all background work which writes to the cache, after its context
// was cancelled.
func (c *Cache) Wait() {
	c.reconcileWG.Wait()
	c.syncWG.Wait()
	c.mu.Lock()
	items := slices.Collect(maps.Values(c.item))
	c.mu.Unlock()
	for _, item := range items {
		item.endGrace()
		item.saveRead()
	}
	if unsent, held := c.unsent(); unsent != "" {
		then := "are uploaded after the next start"
		if held > 0 {
			then = "the others " + then
		}
		fs.Logf(c.fremote, "vfs cache: %s, they stay in the cache and %s", unsent, then)
	}
}

// unsent says how many files have changes that are not uploaded yet, if any. The
// ones that were cut off wait for a new copy.
func (c *Cache) unsent() (text string, cutOff int) {
	files, size := 0, fs.SizeSuffix(0)
	c.mu.Lock()
	items := slices.Collect(maps.Values(c.item))
	c.mu.Unlock()
	for _, item := range items {
		item.mu.Lock()
		if item.info.Dirty && !item.unlinked {
			files++
			size += fs.SizeSuffix(item.info.Size)
			if item._isCutOff() {
				cutOff++
			}
		}
		item.mu.Unlock()
	}
	if files > 0 {
		text = fmt.Sprintf("%d files (%v) are not uploaded yet", files, size)
	}
	if cutOff > 0 {
		text += fmt.Sprintf(" (%d of them are not complete and wait for a new copy)", cutOff)
	}
	return text, cutOff
}

// guardReconcileMaxDelay caps the background reconciliation backoff.
const guardReconcileMaxDelay = 5 * time.Minute

// SetLocalAdd registers the local-only overlay callback. It must be called
// before ReconcileGuarded so restart-held generations stay readable.
func (c *Cache) SetLocalAdd(fn func(remote string, size int64) error) {
	c.localFn = fn
}

// ReconcileGuarded resolves every reloaded guarded generation before any of
// them becomes runnable. Exact results turn clean under their authoritative
// alias; everything else stays held and readable through a local overlay.
func (c *Cache) ReconcileGuarded(ctx context.Context) {
	c.mu.Lock()
	items := make([]*Item, 0, len(c.item))
	seen := make(map[*Item]struct{}, len(c.item))
	for _, item := range c.item {
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		items = append(items, item)
	}
	c.mu.Unlock()
	sleep := reconcileSleep
	if fn := guardReconcileSleep.Load(); fn != nil {
		sleep = *fn
	}
	for _, item := range items {
		adopted, err := item.reconcileGuard(ctx)
		if ctx.Err() != nil {
			// Shutdown: nothing is held, persisted or published.
			return
		}
		if errors.Is(err, errGuardNeverAttempted) {
			c.queueGuarded(item)
			continue
		}
		if err != nil {
			fs.Infof(item.GetName(), "vfs cache: guarded generation stays held: %v", err)
		}
		if adopted {
			// The clean item is discoverable through a normal listing, which
			// carries the authoritative object. A virtual entry without one
			// would let a nil-object open discard the clean cache file.
			continue
		}
		item.mu.Lock()
		retry := item._holdTransientLocked(err)
		name, size, held := item.name, item.info.Size, item.guardHeld
		item.mu.Unlock()
		if held != "" {
			if err := c.AddLocal(name, size); err != nil {
				fs.Errorf(name, "vfs cache: failed to publish local overlay: %v", err)
			}
		}
		if retry {
			c.reconcileWG.Add(1)
			go func() {
				defer c.reconcileWG.Done()
				c.retryReconcileGuarded(item, sleep)
			}()
		}
	}
}

// queueGuarded lists a never-attempted guarded generation and queues it for
// write-back like any dirty item.
func (c *Cache) queueGuarded(item *Item) {
	item.mu.Lock()
	c.writeback.SetID(&item.writeBackID)
	id, name, size := item.writeBackID, item.name, item.info.Size
	item.mu.Unlock()
	if err := c.AddVirtual(name, size, false); err != nil {
		fs.Errorf(name, "vfs cache: failed to add virtual dir entry: %v", err)
	}
	fs.Infof(name, "vfs cache: queuing for upload in %v", c.opt.WriteBack)
	c.writeback.Add(id, name, size, true, func(ctx context.Context) error {
		return item.store(ctx, nil)
	})
}

// retryReconcileGuarded reconciles one transiently held generation again with
// exponential backoff for the cache lifetime, until it is adopted or durably
// held. An adopted item leaves the local overlay for its real listing.
func (c *Cache) retryReconcileGuarded(item *Item, sleep func(context.Context, time.Duration) bool) {
	for delay := time.Second; sleep(c.ctx, delay); delay = min(delay*2, guardReconcileMaxDelay) {
		// The overlay was published at the held name; adoption may re-home
		// the item onto another alias.
		item.mu.Lock()
		held := item.name
		item.mu.Unlock()
		adopted, err := item.reconcileGuard(c.ctx)
		if c.ctx.Err() != nil {
			return
		}
		item.mu.Lock()
		name := item.name
		retry := !adopted && item._holdTransientLocked(err)
		item.mu.Unlock()
		if adopted && c.localRmFn != nil {
			c.localRmFn(held)
			if name != held {
				c.localRmFn(name)
			}
		}
		if !retry {
			return
		}
		fs.Debugf(name, "vfs cache: guarded reconciliation retries in %v: %v", delay, err)
	}
}

// AdoptAlias re-homes a guarded item onto its authoritative path. The backing
// bytes keep their identity: no second copy is created and the upload
// generation is unchanged. It refuses when another entry owns the target.
func (c *Cache) AdoptAlias(item *Item, newName string) error {
	newName = clean(newName)
	if newName == "" {
		return errors.New("vfs cache: empty guarded alias")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if other := c.item[newName]; other != nil && other != item {
		return fmt.Errorf("vfs cache: guarded alias %q is occupied", newName)
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.name == newName {
		return nil
	}
	if item.opens != 0 || item.fd != nil || item.downloaders != nil {
		return errors.New("vfs cache: guarded alias cannot move an open item")
	}
	oldName := item.name
	if _, err := os.Stat(c.toOSPath(newName)); err == nil {
		return fmt.Errorf("vfs cache: guarded alias %q already has cache bytes", newName)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := rename(c.toOSPath(oldName), c.toOSPath(newName)); err != nil {
		return err
	}
	if err := rename(c.toOSPathMeta(oldName), c.toOSPathMeta(newName)); err != nil {
		return errors.Join(err, rename(c.toOSPath(newName), c.toOSPath(oldName)))
	}
	item.name = newName
	delete(c.item, oldName)
	c.item[newName] = item
	if err := item._save(); err != nil {
		item.name = oldName
		delete(c.item, newName)
		c.item[oldName] = item
		return errors.Join(err,
			rename(c.toOSPathMeta(newName), c.toOSPathMeta(oldName)),
			rename(c.toOSPath(newName), c.toOSPath(oldName)))
	}
	fs.Infof(newName, "vfs cache: adopted authoritative guarded alias from %q", oldName)
	return nil
}

// get gets a file name from the cache or creates a new one
//
// It returns the item and found as to whether this item was found in
// the cache (or just created).
//
// name should be a remote path not an osPath
func (c *Cache) get(name string) (item *Item, found bool) {
	name = clean(name)
	c.mu.Lock()
	item, found = c._get(name)
	c.mu.Unlock()
	return item, found
}

// Item gets a cache item for name
//
// To use it item.Open will need to be called.
//
// name should be a remote path not an osPath
func (c *Cache) Item(name string) (item *Item) {
	item, _ = c.get(name)
	return item
}

// HandleItem gets the cache item for name for a file handle of owner, which
// must call ReleaseHandle. Until then the item stays in the cache, so that a
// change of the name reaches handles which have not opened the item yet.
//
// created says that the handle creates the file. Then an item which is still
// held by handles of another file belongs to a file that is gone, as it does
// after Leave. Changes through those handles fail.
//
// name should be a remote path not an osPath
func (c *Cache) HandleItem(name string, owner any, created bool) *Item {
	name = clean(name)
	c.mu.Lock()
	item, _ := c._get(name)
	item.mu.Lock()
	if (created || item.left) && item.handles > 0 && item.owner != owner && !item.info.Dirty {
		item.stale = errStale
		item.mu.Unlock()
		c.mu.Unlock()
		c.remove(name, item, "file was deleted or replaced on the remote")
		return c.HandleItem(name, owner, created)
	}
	defer c.mu.Unlock()
	defer item.mu.Unlock()
	if item.handles == 0 {
		item.owner, item.left = owner, false
	}
	item.handles++
	return item
}

// Leave notes that name has got another file and the item of the one before is
// left to its handles. The next handle gets an item of its own.
func (c *Cache) Leave(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if item := c.item[clean(name)]; item != nil {
		item.mu.Lock()
		item.left = item.handles > 0
		item.mu.Unlock()
	}
}

// HasHandle reports whether a file handle has the item of name.
func (c *Cache) HasHandle(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	item := c.item[clean(name)]
	if item == nil {
		return false
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.handles > 0
}

// errUploaded says that an upload ended after the object of the file was read, or
// that another version of it was opened. Then OpenHandle has to look again.
var errUploaded = errors.New("vfs cache: the file was uploaded or replaced meanwhile")

// OpenHandle opens the item for a file handle that has got item. object returns
// the object of the file, which may be nil. As the end of an upload changes it,
// it is read again if one ends meanwhile: the uploaded file would be taken for
// one that was deleted on the remote. again is HandleItem for the file, or fails
// if that is gone.
func (c *Cache) OpenHandle(item *Item, object func() (fs.Object, error), again func() (*Item, error)) (*Item, error) {
	for {
		item.mu.Lock()
		uploads := item.uploads
		item.mu.Unlock()
		o, err := object()
		if err != nil {
			return item, err
		}
		if c.detachOther(item, o, uploads) {
			fresh, err := again()
			if err != nil {
				return item, err
			}
			c.ReleaseHandle(item)
			item = fresh
			continue
		}
		if err := item.openUnlessUploaded(o, uploads); err != errUploaded {
			return item, err
		}
	}
}

// detachOther reports whether a file handle that has got item and whose file had
// the object o, which may be nil, after that many uploads needs another item.
//
// That is so if other handles have a version of the file open which was replaced
// on the remote. They go on reading that version and can not write.
func (c *Cache) detachOther(item *Item, o fs.Object, uploads int) bool {
	item.mu.Lock()
	other := item._hasOther(o)
	item.mu.Unlock()
	if !other {
		return false
	}
	c.mu.Lock()
	item.mu.Lock()
	if item.uploads != uploads || !item._hasOther(o) || !item.unlinked && c.item[item.name] != item {
		item.mu.Unlock()
		c.mu.Unlock()
		return false
	}
	if item.unlinked { // by another handle, before this one has opened it
		item.mu.Unlock()
		c.mu.Unlock()
		return true
	}
	item.stale = errStale
	c._detach(item, "stale (remote is different)")
	c.mu.Unlock()
	item._unlink()
	item.mu.Unlock()
	return true
}

// _hasOther reports whether the item has another version of the file than o and
// handles which use that. One with changes is the file, whatever the remote has.
//
// Call with the lock held.
func (item *Item) _hasOther(o fs.Object) bool {
	ctx, fingerprint := item.c.ctx, item.info.Fingerprint
	if item.info.Dirty || fingerprint == "" {
		return false
	}
	if item.unlinked { // o can be gone too, and then it has no hash
		return o != nil && !sameVersion(fingerprint, fs.Fingerprint(ctx, o, true))
	}
	return item.opens > 0 && (o == nil || fingerprint != fs.Fingerprint(ctx, o, item.c.opt.FastFingerprint))
}

// RemoveCreated removes the item of a file which could not be created. It does
// nothing and returns false if somebody else has a handle or changed the file.
func (c *Cache) RemoveCreated(item *Item) bool {
	c.mu.Lock()
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.unlinked || item.handles != 1 || item.info.Dirty || item.o != nil || item.info.Fingerprint != "" {
		c.mu.Unlock()
		return false
	}
	c._detach(item, "file could not be created")
	c.mu.Unlock()
	item._unlink()
	return true
}

// ReleaseHandle gives back an item from HandleItem.
func (c *Cache) ReleaseHandle(item *Item) {
	item.mu.Lock()
	defer item.mu.Unlock()
	item.handles--
	if item.handles > 0 {
		return
	}
	item.owner = nil
	for item.unlinked && item.closing != nil { // a rename does not close the data after that
		closing := item.closing
		unlockMutexForCall(&item.mu, func() { <-closing })
	}
	if item.unlinked && item.handles == 0 && item.opens == 0 && item.fd != nil && item.graceTimer == nil {
		if err := item._actualClose(nil, false); err != nil {
			fs.Errorf(item.name, "vfs cache: failed to close the data of a replaced file: %v", err)
		}
	}
}

// Exists checks to see if the file exists in the cache or not.
//
// This is done by bringing the item into the cache which will
// validate the backing file and metadata and then asking if the Item
// exists or not.
func (c *Cache) Exists(name string) bool {
	item, _ := c.get(name)
	return item.Exists()
}

// rename with os.Rename and more checking
func rename(osOldPath, osNewPath string) error {
	sfi, err := os.Stat(osOldPath)
	if err != nil {
		// Just do nothing if the source does not exist
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to stat source: %s: %w", osOldPath, err)
	}
	if !sfi.Mode().IsRegular() {
		// cannot copy non-regular files (e.g., directories, symlinks, devices, etc.)
		return fmt.Errorf("non-regular source file: %s (%q)", sfi.Name(), sfi.Mode().String())
	}
	dfi, err := os.Stat(osNewPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("failed to stat destination: %s: %w", osNewPath, err)
		}
		parent := vfscommon.OSFindParent(osNewPath)
		err = createDir(parent)
		if err != nil {
			return fmt.Errorf("failed to create parent dir: %s: %w", parent, err)
		}
	} else {
		if !(dfi.Mode().IsRegular()) {
			return fmt.Errorf("non-regular destination file: %s (%q)", dfi.Name(), dfi.Mode().String())
		}
		if os.SameFile(sfi, dfi) {
			return nil
		}
	}
	if err = os.Rename(osOldPath, osNewPath); err != nil {
		return fmt.Errorf("failed to rename in cache: %s to %s: %w", osOldPath, osNewPath, err)
	}
	return nil
}

// Rename the item in cache
func (c *Cache) Rename(name string, newName string, newObj fs.Object) (err error) {
	return c.RenameCaptured(name, newName, newObj, nil, nil, nil)
}

// CaptureRename captures the guarded write destination at newName for a
// pending new file, before a file rename changes any name. It returns nil,
// nil when the rename does not re-capture.
func (c *Cache) CaptureRename(name string, newName string) (*RenameCapture, error) {
	c.mu.Lock()
	item := c.item[clean(name)]
	c.mu.Unlock()
	if item == nil {
		return nil, nil
	}
	return item.captureRename(clean(newName))
}

// RenameCaptured renames the item in cache with the destination from
// CaptureRename. A directory rename never re-captures. pause, if not nil, may
// hold the uploads of the item and ends for it. If this fails, it holds them, or
// one could end before the caller asks for the changes. commit, if not nil, has to
// run its argument, which changes the name.
func (c *Cache) RenameCaptured(name string, newName string, newObj fs.Object, capture *RenameCapture, pause *Pause, commit func(swap func() error) error) (err error) {
	if commit == nil {
		commit = func(swap func() error) error { return swap() }
	}
	return c.rename(clean(name), clean(newName), newObj, capture, true, pause, commit)
}

// DirRenameFile renames the item in the cache for a rename of a directory above.
// commit has to run its argument, which changes the name. pause is as for
// RenameCaptured. It does not replace a file with changes.
func (c *Cache) DirRenameFile(name string, newName string, pause *Pause, commit func(swap func() error) error) error {
	return c.rename(clean(name), clean(newName), nil, nil, false, pause, commit)
}

// rename renames the item in the cache. overwrites says that newName can be
// another file, which goes. A directory takes its files along and replaces none.
func (c *Cache) rename(name string, newName string, newObj fs.Object, capture *RenameCapture, overwrites bool, pause *Pause, commit renameCommit) (err error) {
	c.makeRoom(newName)
	for {
		c.mu.Lock()
		item := c.item[name]
		c.mu.Unlock()
		if item != nil {
			if err = item.rename(name, newName, newObj, capture, overwrites, pause, commit); errors.Is(err, errUnlinked) {
				continue
			} else if err != nil {
				return err
			}
			fs.Infof(name, "vfs cache: renamed in cache to %q", newName)
			return nil
		}
		// The replaced file still has to go.
		var replaced *Item
		created := false
		err = commit(func() error {
			c.mu.Lock()
			defer c.mu.Unlock()
			if created = c.item[name] != nil; created {
				return errUnlinked
			}
			if !overwrites {
				return nil // whatever has the new name belongs there
			}
			if replaced = c.item[newName]; replaced != nil {
				replaced.mu.Lock()
				defer replaced.mu.Unlock()
				c._detach(replaced, "replaced by another file")
			}
			pause.dropRecord()
			return nil
		})
		if replaced != nil {
			replaced.mu.Lock()
			replaced._unlink()
			replaced.mu.Unlock()
		}
		if !created {
			return err
		}
	}
}

// has reports whether there is an item for name.
func (c *Cache) has(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.item[name] != nil
}

// DirExists checks to see if the directory exists in the cache or not.
func (c *Cache) DirExists(name string) bool {
	path := c.toOSPath(name)
	_, err := os.Stat(path)
	return err == nil
}

// DirRename the dir in cache. pause is as for RenameCaptured.
func (c *Cache) DirRename(oldDirName string, newDirName string, pause *Pause) (err error) {
	// Make sure names are / suffixed for reading keys out of c.item
	if !strings.HasSuffix(oldDirName, "/") {
		oldDirName += "/"
	}
	if !strings.HasSuffix(newDirName, "/") {
		newDirName += "/"
	}

	// Rename the items
	for _, itemName := range c.below(oldDirName) {
		if c.dropUnused(itemName) {
			continue // or it would replace the item that has the new name already
		}
		newPath := newDirName + itemName[len(oldDirName):]
		renameErr := c.rename(itemName, newPath, nil, nil, false, pause, func(swap func() error) error { return swap() })
		if renameErr != nil {
			err = renameErr
		}
	}

	// Old path should be empty now so remove it. A reset, which holds the lock,
	// may just have removed a file that it makes again.
	c.mu.Lock()
	c.purgeEmptyDirs(oldDirName[:len(oldDirName)-1], false)
	c.mu.Unlock()

	fs.Infof(oldDirName, "vfs cache: renamed dir in cache to %q", newDirName)
	return err
}

// LeftBehind returns the files with unsent changes in the directory dir, after
// DirRename could not take all along. The others lose their items: what a program
// writes to one that it has open would get lost under the old name, so that fails.
func (c *Cache) LeftBehind(dir string) (changed []string) {
	for _, name := range c.below(clean(dir) + "/") {
		if c.StaysBehind(name) {
			changed = append(changed, name)
		}
	}
	return changed
}

// StaysBehind is LeftBehind for one file, which Rename could not take along. It
// reports whether that has unsent changes.
func (c *Cache) StaysBehind(name string) (changed bool) {
	c.mu.Lock()
	item := c.item[clean(name)]
	if item == nil {
		c.mu.Unlock()
		return false
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.info.Dirty {
		c.mu.Unlock()
		return true
	}
	item.stale = errLeftBehind
	c._detach(item, "left behind by a rename")
	c.mu.Unlock()
	item._unlink()
	return false
}

// dropUnused forgets the item of name if it is nothing but the name. Somebody who
// asked for a file under its old name just after a rename leaves one behind.
func (c *Cache) dropUnused(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	item := c.item[name]
	if item == nil {
		return true
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.handles != 0 || item.opens != 0 || item.info.Dirty || item.fd != nil || item._exists() {
		return false
	}
	delete(c.item, name)
	return true
}

// below returns the names of the items in the directory dir, which ends in a
// slash, and in those below it.
func (c *Cache) below(dir string) (names []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name := range c.item {
		if strings.HasPrefix(name, dir) {
			names = append(names, name)
		}
	}
	return names
}

// Remove should be called if name is deleted
//
// This returns true if the file was in the transfer queue so may not
// have completely uploaded yet.
func (c *Cache) Remove(name string) (wasWriting bool) {
	name = clean(name)
	c.mu.Lock()
	item := c.item[name]
	c.mu.Unlock()
	return c.remove(name, item, "file deleted")
}

// remove detaches item, which may be nil, from name for good: a handle which
// has not opened it yet can not do so any more.
func (c *Cache) remove(name string, item *Item, reason string) (wasWriting bool) {
	if item == nil {
		return false
	}
	c.mu.Lock()
	if c.item[name] != item {
		c.mu.Unlock()
		return false
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	c._detach(item, reason)
	c.mu.Unlock()
	return item._unlink()
}

// _detach takes the name and the files from item, both at once, so that a new
// item of this name never meets them. Handles go on with the data.
//
// call with cache mutex and item mutex locked
func (c *Cache) _detach(item *Item, reason string) {
	if _, err := item._holdData(); err != nil {
		fs.Errorf(item.name, "%v", err)
	}
	item._removeFile(reason)
	item._removeMeta(reason)
	item.unlinked = true
	delete(c.item, item.name)
}

// Pause holds back the uploads of items and changes to them. It is taken before
// the files change on the remote, where an upload would undo that or lose its
// file.
type Pause struct {
	c      *Cache
	items  []*Item
	record string // see RecordMove
	// see RecordDirMove
	dirRecord string

	dir   string        // see PauseDirUploads, "" for files
	ended chan struct{} // closed by Resume, only for a directory

	newDir  string        // see Arrive, protected by Cache.pausedMu like arrived
	arrived chan struct{} // closed when the items are there, and nil then
}

// PauseUploads stops the uploads of the changes under names, if there are any.
// The caller has to call Resume. A rename in the cache does so too for the
// items it renames or replaces.
func (c *Cache) PauseUploads(names ...string) *Pause {
	return c.pauseUploads(&Pause{c: c}, names...)
}

func (c *Cache) pauseUploads(pause *Pause, names ...string) *Pause {
	slices.Sort(names) // or two of them could wait for each other
	names = slices.Compact(names)
	var stopped []string
	var ids []writeback.Handle
	for i := 0; i < len(names); i++ {
		item := c.DirtyItem(names[i])
		if item == nil {
			continue
		}
		item.mu.Lock()
		if item.admissionChanging {
			// Start again with nothing held: who changes this one can be another
			// rename, which got to a file that this pause has.
			item.mu.Unlock()
			pause.resumeItems()
			item.mu.Lock()
			for item.admissionChanging {
				item.cond.Wait()
			}
			item.mu.Unlock()
			pause.items, stopped, ids = nil, nil, nil
			i = -1
			continue
		}
		item.admissionChanging, item.pause = true, pause
		ids = append(ids, item.writeBackID)
		item.mu.Unlock()
		pause.items, stopped = append(pause.items, item), append(stopped, clean(names[i]))
	}
	for _, id := range ids {
		c.writeback.Cancel(id) // each before the first wait, as a wait can take seconds
	}
	for i, item := range pause.items {
		item.stopStore(stopped[i])
	}
	return pause
}

// Covers reports whether no upload of name can run: the pause has it, or it has
// no changes.
func (pause *Pause) Covers(name string) bool {
	item := pause.c.DirtyItem(name)
	if item == nil {
		return true
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	return item.pause == pause
}

// PauseDirUploads is PauseUploads for all files below the directory dir. Those
// that get changes later wait for the end of the pause as well.
func (c *Cache) PauseDirUploads(dir string) *Pause {
	dir = clean(dir) + "/"
	own := &Pause{c: c, dir: dir, ended: make(chan struct{})}
	c.pausedMu.Lock()
	c.paused = append(c.paused, own)
	c.pausedMu.Unlock()
	return c.pauseUploads(own, c.below(dir)...)
}

// Arrive has to be called before the files in the directory are found under their
// new names, and done after DirRename. Uploads under the new names wait for the end
// of the pause too: the directory tree finds the files only when the directory has
// its place there, and would not learn of the new objects.
func (pause *Pause) Arrive(newDir string) (done func()) {
	arrived := make(chan struct{})
	pause.c.pausedMu.Lock()
	defer pause.c.pausedMu.Unlock()
	pause.newDir, pause.arrived = clean(newDir)+"/", arrived
	return func() {
		pause.c.pausedMu.Lock()
		pause.arrived = nil
		pause.c.pausedMu.Unlock()
		close(arrived)
	}
}

// Arriving returns a channel to wait on before name is opened, or nil. The item of
// the file still has the name from before the rename of a directory above. Another
// one would lose what is written to it when the first one gets the name. As that
// needs the locks of files and directories, wait with none of them held.
func (c *Cache) Arriving(name string) (arrived <-chan struct{}) {
	name = clean(name)
	c.pausedMu.Lock()
	for _, pause := range c.paused {
		if rest, ok := strings.CutPrefix(name, pause.newDir); ok && pause.arrived != nil {
			name, arrived = pause.dir+rest, pause.arrived
			break
		}
	}
	c.pausedMu.Unlock()
	if arrived == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.item[name] == nil {
		return nil
	}
	return arrived
}

// pausedDir returns the pause of a directory above name, by its old or its new
// name, or nil.
func (c *Cache) pausedDir(name string) *Pause {
	c.pausedMu.Lock()
	defer c.pausedMu.Unlock()
	for _, pause := range c.paused {
		if strings.HasPrefix(name, pause.dir) || pause.newDir != "" && strings.HasPrefix(name, pause.newDir) {
			return pause
		}
	}
	return nil
}

// Resume ends the pause.
func (pause *Pause) Resume() {
	pause.dropRecord()
	pause.c.removeRecord(pause.dirRecord)
	pause.dirRecord = ""
	pause.resumeItems()
	if pause.dir == "" {
		return
	}
	pause.c.pausedMu.Lock()
	defer pause.c.pausedMu.Unlock()
	if i := slices.Index(pause.c.paused, pause); i >= 0 {
		pause.c.paused = slices.Delete(pause.c.paused, i, i+1)
		close(pause.ended)
	}
}

func (pause *Pause) resumeItems() {
	for _, item := range pause.items {
		item.mu.Lock()
		item._resume(pause)
		item.mu.Unlock()
	}
}

// SetModTime should be called to set the modification time of the cache file. o
// is the file on the remote now, if there is one: the item can have an object
// with the name from before a move, and that can't be read any more.
func (c *Cache) SetModTime(name string, modTime time.Time, o fs.Object) {
	item, _ := c.get(name)
	item.setModTime(modTime, o)
}

// CleanUp empties the cache of everything
func (c *Cache) CleanUp() error {
	err1 := os.RemoveAll(c.root)
	err2 := os.RemoveAll(c.metaRoot)
	if err1 != nil {
		return err1
	}
	return err2
}

// walk walks the cache calling the function
func (c *Cache) walk(dir string, fn func(osPath string, fi os.FileInfo, name string) error) error {
	return filepath.Walk(dir, func(osPath string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		// Find path relative to the cache root
		name, err := filepath.Rel(dir, osPath)
		if err != nil {
			return fmt.Errorf("filepath.Rel failed in walk: %w", err)
		}
		if name == "." {
			name = ""
		}
		// And convert into slashes
		name = filepath.ToSlash(name)

		return fn(osPath, fi, name)
	})
}

// reload walks the cache loading metadata files
//
// It iterates the files first then metadata trees. It doesn't expect
// to find any new items iterating the metadata but it will clear up
// orphan files.
func (c *Cache) reload(ctx context.Context) error {
	for _, dir := range []string{c.root, c.metaRoot} {
		err := c.walk(dir, func(osPath string, fi os.FileInfo, name string) error {
			if fi.IsDir() {
				return nil
			}
			if dir == c.root && keptUnreadableName.MatchString(fi.Name()) {
				c.addPreserved(osPath)
				return nil
			}
			if c.isUnsettled(name) {
				return nil // until settleMoves
			}
			// A temp-named metadata file without a data file is an interrupted save of an older fork build.
			if dir == c.metaRoot && metaTempName.MatchString(fi.Name()) {
				if _, err := os.Stat(c.toOSPath(name)); os.IsNotExist(err) {
					if err := os.Remove(osPath); err != nil {
						fs.Errorf(name, "vfs cache: failed to remove interrupted metadata save: %v", err)
					}
					return nil
				}
			}
			if dir == c.root && fi.Size() > 0 && !c.guarded() {
				if _, err := os.Stat(c.toOSPathMeta(name)); os.IsNotExist(err) {
					c.keepOrphan(ctx, osPath, name, fi)
				}
			}
			item, found := c.get(name)
			if !found {
				err := item.reload(ctx)
				if err != nil {
					fs.Errorf(name, "vfs cache: failed to reload item: %v", err)
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to walk cache %q: %w", dir, err)
		}
	}
	c.logPreserved()
	return nil
}

// KickCleaner kicks cache cleaner upon out of space situation
//
// This does nothing when the cleaner is disabled or not running yet, as while
// the cache reloads. Only the cleaner clears the out of space condition, so with
// no cleaner running the wait below would never return.
func (c *Cache) KickCleaner() {
	if c.opt.CachePollInterval <= 0 || !c.hasCleaner.Load() {
		return
	}

	/* Use a separate kicker mutex for the kick to go through without waiting for the
	   cache mutex to avoid letting a thread kick again after the clearer just
	   finished cleaning and unlock the cache mutex. */
	fs.Debugf(c.fremote, "vfs cache: at the beginning of KickCleaner")
	c.kickerMu.Lock()
	if !c.cleanerKicked {
		c.cleanerKicked = true
		fs.Debugf(c.fremote, "vfs cache: in KickCleaner, ready to lock cache mutex")
		c.mu.Lock()
		c.outOfSpace = true
		fs.Logf(c.fremote, "vfs cache: in KickCleaner, ready to kick cleaner")
		c.kick <- struct{}{}
		c.mu.Unlock()
	}
	c.kickerMu.Unlock()

	c.mu.Lock()
	for c.outOfSpace && c.ctx.Err() == nil { // without the cleaner nobody makes room
		fs.Debugf(c.fremote, "vfs cache: in KickCleaner, looping on c.outOfSpace")
		c.cond.Wait()
	}
	fs.Debugf(c.fremote, "vfs cache: in KickCleaner, leaving c.outOfSpace loop")
	c.mu.Unlock()
}

// removeNotInUse removes items not in use with a possible maxAge cutoff
// called with cache mutex locked and up-to-date c.used (as we update it directly here)
func (c *Cache) removeNotInUse(item *Item, maxAge time.Duration, emptyOnly bool) {
	if !c._tryLock(item) {
		return // the next run looks again
	}
	defer item.mu.Unlock()
	c._removeNotInUse(item, maxAge, emptyOnly)
}

// _removeNotInUse is removeNotInUse for an item that is in the cache.
//
// call with cache mutex and item mutex locked
func (c *Cache) _removeNotInUse(item *Item, maxAge time.Duration, emptyOnly bool) {
	removed, spaceFreed := item._removeNotInUse(maxAge, emptyOnly)
	// The item space might be freed even if we get an error after the cache file is removed
	// The item will not be removed or reset the cache data is dirty (DataDirty)
	c.used -= spaceFreed
	if removed {
		fs.Infof(c.fremote, "vfs cache RemoveNotInUse (maxAge=%d, emptyOnly=%v): item %s was removed, freed %d bytes", maxAge, emptyOnly, item.name, spaceFreed)
		// Remove the entry
		c._drop(item)
	} else {
		fs.Debugf(c.fremote, "vfs cache RemoveNotInUse (maxAge=%d, emptyOnly=%v): item %s not removed, freed %d bytes", maxAge, emptyOnly, item.name, spaceFreed)
	}
}

// _drop forgets an item whose files were removed to free space, unless a file
// handle holds it.
//
// call with cache mutex and item mutex locked
func (c *Cache) _drop(item *Item) {
	if item.handles == 0 {
		delete(c.item, item.name)
	}
}

// _reset is Item.Reset, but forgets an item that was removed. It returns false if
// the item is busy.
//
// call with cache mutex locked and up-to-date c.used (as we update it directly here)
func (c *Cache) _reset(item *Item) (ok bool, err error) {
	if !c._tryLock(item) {
		return false, nil
	}
	defer item.mu.Unlock()
	resetResult, spaceFreed, err := item._reset()
	// The item space might be freed even if we get an error after the cache file is removed
	// The item will not be removed or reset if the cache data is dirty (DataDirty)
	c.used -= spaceFreed
	fs.Infof(c.fremote, "vfs cache purgeClean item.Reset %s: %s, freed %d bytes", item.name, resetResult.String(), spaceFreed)
	if resetResult == RemovedNotInUse {
		c._drop(item)
	}
	if err != nil {
		fs.Errorf(c.fremote, "vfs cache purgeClean item.Reset %s reset failed, err = %v, freed %d bytes", item.name, err, spaceFreed)
	}
	return true, err
}

// Retry failed resets during purgeClean()
func (c *Cache) retryFailedResets() {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Some items may have failed to reset because there was not enough space
	// for saving the cache item's metadata.  Redo the Reset()'s here now that
	// we may have some available space.
	if len(c.errItems) != 0 {
		fs.Debugf(c.fremote, "vfs cache reset: before redoing reset errItems = %v", c.errItems)
		for itemName := range c.errItems {
			if retryItem, ok := c.item[itemName]; ok {
				if ok, err := c._reset(retryItem); ok && (err == nil || !fserrors.IsErrNoSpace(err)) {
					// TODO: not trying to handle non-ENOSPC errors yet
					delete(c.errItems, itemName)
				}
			} else {
				// The retry item was deleted because it was closed.
				// No need to redo the failed reset now.
				delete(c.errItems, itemName)
			}
		}
		fs.Debugf(c.fremote, "vfs cache reset: after redoing reset errItems = %v", c.errItems)
	}
}

// Remove cache files that are not dirty until the quota is satisfied
func (c *Cache) purgeClean() {
	c.mu.Lock()
	ok := c.quotasOK()
	c.mu.Unlock()
	if ok {
		return
	}

	items := c.oldestFirst(func(item *Item) bool { return item.info.Dirty })

	c.mu.Lock()
	defer c.mu.Unlock()

	// Reset items until the quota is OK
	for _, item := range items {
		if c.quotasOK() || c.ctx.Err() != nil {
			break
		}
		if _, err := c._reset(item); err != nil {
			c.errItems[item.name] = err
		}
	}

	// Reset outOfSpace without checking whether we have reduced cache space below the quota.
	// This allows some files to reduce their pendingAccesses count to allow them to be reset
	// in the next iteration of the purge cleaner loop.

	c.outOfSpace = false
	c.cond.Broadcast()
}

// purgeOld gets rid of any files that are over age
func (c *Cache) purgeOld(maxAge time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// cutoff := time.Now().Add(-maxAge)
	for _, item := range c.item {
		if c.ctx.Err() != nil {
			break // Wait waits for this
		}
		c.removeNotInUse(item, maxAge, false)
	}
	if c.quotasOK() {
		c.outOfSpace = false
		c.cond.Broadcast()
	}
}

// Purge any empty directories
func (c *Cache) purgeEmptyDirs(dir string, leaveRoot bool) {
	ctx := c.ctx
	err := operations.Rmdirs(ctx, c.fcache, dir, leaveRoot)
	if err != nil {
		fs.Errorf(c.fcache, "vfs cache: failed to remove empty directories from cache path %q: %v", dir, err)
	}
	err = operations.Rmdirs(ctx, c.fcacheMeta, dir, leaveRoot)
	if err != nil {
		fs.Errorf(c.fcache, "vfs cache: failed to remove empty directories from metadata cache path %q: %v", dir, err)
	}
}

// updateUsed updates c.used so it is accurate
func (c *Cache) updateUsed() (used int64) {
	preservedUsed := c.usedByPreserved()
	used = preservedUsed
	for _, item := range c.items() {
		used += item.getDiskSize()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.preservedUsed, c.used = preservedUsed, used
	return used
}

// Check the available space for a disk is in limits.
func (c *Cache) minFreeSpaceQuotaOK() bool {
	if c.opt.CacheMinFreeSpace <= 0 {
		return true
	}
	du, err := diskusage.New(config.GetCacheDir())
	if err == diskusage.ErrUnsupported {
		return true
	}
	if err != nil {
		fs.Errorf(c.fremote, "disk usage returned error: %v", err)
		return true
	}
	return du.Available >= uint64(c.opt.CacheMinFreeSpace)
}

// Check the available quota for a disk is in limits.
//
// must be called with mu held.
func (c *Cache) maxSizeQuotaOK() bool {
	if c.opt.CacheMaxSize <= 0 {
		return true
	}
	return c.used <= int64(c.opt.CacheMaxSize)
}

// Check the available quotas for a disk is in limits.
//
// must be called with mu held.
func (c *Cache) quotasOK() bool {
	return c.maxSizeQuotaOK() && c.minFreeSpaceQuotaOK()
}

// Return true if any quotas set
func (c *Cache) haveQuotas() bool {
	return c.opt.CacheMaxSize > 0 || c.opt.CacheMinFreeSpace > 0
}

// Remove clean cache files that are not open until the total space
// is reduced below quota starting from the oldest first
func (c *Cache) purgeOverQuota() {
	c.updateUsed()

	c.mu.Lock()
	ok := c.quotasOK()
	c.mu.Unlock()
	if ok {
		return
	}

	items := c.oldestFirst(func(item *Item) bool { return item.opens != 0 || item.info.Dirty })

	c.mu.Lock()
	defer c.mu.Unlock()

	// Remove items until the quota is OK
	for _, item := range items {
		if c.ctx.Err() != nil {
			break
		}
		c.removeNotInUse(item, 0, c.quotasOK())
	}
	if c.quotasOK() {
		c.preservedNote = false
		c.outOfSpace = false
		c.cond.Broadcast()
	} else if c.preservedUsed > 0 && !c.preservedNote {
		c.preservedNote = true
		fs.Logf(nil, "vfs cache: over quota; data kept aside in %q holds %d bytes and stays until you move or delete it", c.root, c.preservedUsed)
	}
}

// addPreserved tracks a data file kept aside because its metadata was unreadable.
func (c *Cache) addPreserved(osPath string) {
	c.preservedMu.Lock()
	c.preserved[osPath] = struct{}{}
	c.preservedMu.Unlock()
}

// guarded reports whether uploads are guarded.
func (c *Cache) guarded() bool {
	guard, ok := c.fremote.(fs.GuardedWriteFs)
	return ok && guard.GuardedWriteEnabled()
}

// usedByPreserved returns what the data files that are kept aside take on the disk. They
// can be the only copy of a change, so only a person removes them.
func (c *Cache) usedByPreserved() (used int64) {
	c.preservedMu.Lock()
	defer c.preservedMu.Unlock()
	for osPath := range c.preserved {
		fi, err := os.Lstat(osPath)
		if os.IsNotExist(err) {
			delete(c.preserved, osPath)
		} else if err == nil && fi.Mode().IsRegular() {
			used += sizeOnDisk(fi)
		}
	}
	return used
}

// logPreserved names the data files that are kept aside.
func (c *Cache) logPreserved() {
	c.preservedMu.Lock()
	defer c.preservedMu.Unlock()
	for _, osPath := range slices.Sorted(maps.Keys(c.preserved)) {
		rel, err := filepath.Rel(c.root, osPath)
		if err != nil {
			rel = osPath
		}
		name := keptUnreadableName.ReplaceAllString(filepath.ToSlash(rel), "")
		fs.Errorf(name, "vfs cache: cached data without usable metadata is kept until you move or delete it. Delete it if the remote has the file as you want it, else check it, as parts can be missing: %q", osPath)
	}
}

// keepOrphan keeps a data file without metadata aside, as a power cut can take the
// metadata of a file which was not uploaded yet. Only a copy of the version on the
// remote has its size and, since it was closed, its time, or no data yet, if a kill
// came before its first metadata.
func (c *Cache) keepOrphan(ctx context.Context, osPath, name string, fi os.FileInfo) {
	if o, err := c.fremote.NewObject(ctx, name); err == nil && o.Size() == fi.Size() {
		if o.ModTime(ctx).Sub(fi.ModTime()).Abs() <= fs.GetModifyWindow(ctx, c.fremote) || hasNoData(osPath, fi.Size()) {
			return
		}
	}
	kept, err := keepAside(osPath)
	if err != nil {
		fs.Errorf(name, "vfs cache: data without metadata: %v", err)
		return
	}
	c.addPreserved(kept)
}

// hasNoData reports whether nothing was ever written to a file, if the system
// tells.
func hasNoData(osPath string, size int64) bool {
	fd, err := os.Open(osPath)
	if err != nil {
		return false
	}
	defer fs.CheckClose(fd, &err)
	found, err := withoutHoles(fd, ranges.Ranges{{Pos: 0, Size: size}})
	return err == nil && len(found) == 0
}

// clean empties the cache of stuff if it can
func (c *Cache) clean(kicked bool) {
	// Recover here rather than in the cleaner goroutine so that a panic
	// cleaning one item does not stop the cache being cleaned ever again.
	defer vfscommon.RecoverPanic(c.fremote, nil)
	// Cache may be empty so end
	_, err := os.Stat(c.root)
	if os.IsNotExist(err) {
		return
	}
	c.updateUsed()
	c.mu.Lock()
	oldItems, oldUsed := len(c.item), fs.SizeSuffix(c.used)
	c.mu.Unlock()

	// Remove any files that are over age
	c.purgeOld(time.Duration(c.opt.CacheMaxAge))

	// If have a maximum cache size...
	if c.haveQuotas() {
		// Remove files not in use until cache size is below quota starting from the oldest first
		c.purgeOverQuota()

		// Remove cache files that are not dirty if we are still above the max cache size
		c.purgeClean()
		c.retryFailedResets()
	}

	c.reserveMu.Lock()
	_ = c._fillReserve() // logged there
	c.reserveMu.Unlock()

	// Was kicked?
	if kicked {
		c.kickerMu.Lock() // Make sure this is called with cache mutex unlocked
		// Re-enable io threads to kick me
		c.cleanerKicked = false
		c.kickerMu.Unlock()
	}

	// Stats
	c.mu.Lock()
	newItems, newUsed := len(c.item), fs.SizeSuffix(c.used)
	c.mu.Unlock()
	var inUse []*Item
	for _, item := range c.items() {
		if item.inUse() {
			inUse = append(inUse, item)
		}
	}
	totalInUse := len(inUse)
	for _, item := range inUse {
		item.saveRead()
	}
	uploadsInProgress, uploadsQueued := c.writeback.Stats()

	stats := fmt.Sprintf("objects %d (was %d) in use %d, to upload %d, uploading %d, total size %v (was %v)",
		newItems, oldItems, totalInUse, uploadsQueued, uploadsInProgress, newUsed, oldUsed)
	cleaned := [...]int64{int64(newItems), int64(totalInUse), int64(uploadsQueued), int64(uploadsInProgress), int64(newUsed)}
	if cleaned != c.cleaned || time.Since(c.cleanedAt) >= time.Hour {
		c.cleaned, c.cleanedAt = cleaned, time.Now()
		fs.Infof(c.fremote, "vfs cache: cleaned: %s", stats)
	}
	if err = systemd.UpdateStatus(fmt.Sprintf("[%s] vfs cache: %s", time.Now().Format("15:04"), stats)); err != nil {
		fs.Errorf(c.fremote, "vfs cache: updating systemd status with current stats failed: %s", err)
	}
}

// cleaner calls clean at regular intervals and upon being kicked for out-of-space condition
//
// doesn't return until context is cancelled
func (c *Cache) cleaner(ctx context.Context) {
	if c.opt.CachePollInterval <= 0 {
		fs.Debugf(c.fremote, "vfs cache: cleaning thread disabled because poll interval <= 0")
		return
	}
	defer func() {
		c.mu.Lock()
		c.cond.Broadcast() // KickCleaner sees the cancel
		c.mu.Unlock()
	}()
	// Start cleaning the cache immediately
	c.clean(false)
	// Then every interval specified
	timer := time.NewTicker(time.Duration(c.opt.CachePollInterval))
	defer timer.Stop()
	for ctx.Err() == nil { // select may choose any case
		select {
		case <-c.kick: // a thread encountering ENOSPC kicked me
			c.clean(true) // kicked is true
		case <-timer.C:
			c.clean(false) // timer driven cache poll, kicked is false
		case <-ctx.Done():
			fs.Debugf(c.fremote, "vfs cache: cleaner exiting")
			return
		}
	}
}

// TotalInUse returns the number of items in the cache which are InUse
func (c *Cache) TotalInUse() (n int) {
	for _, item := range c.items() {
		if item.inUse() {
			n++
		}
	}
	return n
}

// Dump the cache into a string for debugging purposes
func (c *Cache) Dump() string {
	if c == nil {
		return "Cache: <nil>\n"
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var out strings.Builder
	out.WriteString("Cache{\n")
	for name, item := range c.item {
		fmt.Fprintf(&out, "\t%q: %+v,\n", name, item)
	}
	out.WriteString("}\n")
	return out.String()
}

// AddVirtual adds a virtual directory entry by calling the addVirtual
// callback if one has been registered.
func (c *Cache) AddVirtual(remote string, size int64, isDir bool) error {
	if c.avFn == nil {
		return errors.New("no AddVirtual function registered")
	}
	return c.avFn(remote, size, isDir)
}
