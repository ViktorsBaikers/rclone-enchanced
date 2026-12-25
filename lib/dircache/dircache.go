// Package dircache provides a simple cache for caching directory ID
// to path lookups and the inverse.
package dircache

// _methods are called without the lock

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"

	"github.com/rclone/rclone/fs"
)

// DirCache caches paths to directory IDs and vice versa
type DirCache struct {
	cacheMu     sync.RWMutex // protects aliases and namespace state
	cache       map[string]string
	invCache    map[string]string
	epoch       uint64
	mountRootID string
	rootLineage map[string]bool
	pinRoot     bool              // immutable after construction
	dirEpochs   map[string]uint64 // per-directory content fences, bounded
	dirSeq      uint64            // moves on every directory or global bump
	dirFloor    uint64            // fence of every directory absent from dirEpochs
	whole       bool              // every directory below the pinned root has an alias
	outside     map[string]bool   // IDs taken for outside of the root since whole was set

	findMu  sync.Mutex               // protects finding - leaf lock
	finding map[string]chan struct{} // paths being looked up with pinRoot, closed afterwards

	mu           sync.Mutex // protects the below
	fs           DirCacher  // Interface to find and make directories
	trueRootID   string     // ID of the absolute root
	root         string     // the path the cache is rooted on
	rootID       string     // ID of the root directory
	rootParentID string     // ID of the root's parent directory
	foundRoot    bool       // Whether we have found the root or not
}

// DirCacher describes an interface for doing the low level directory work
//
// This should be implemented by the backend and will be called by the
// dircache package when appropriate.
type DirCacher interface {
	FindLeaf(ctx context.Context, pathID, leaf string) (pathIDOut string, found bool, err error)
	CreateDir(ctx context.Context, pathID, leaf string) (newID string, err error)
}

// New makes a DirCache
//
// This is created with the true root ID and the root path.
//
// In order to use the cache FindRoot() must be called on it without
// error. This isn't done at initialization as it isn't known whether
// the root and intermediate directories need to be created or not.
//
// Most of the utility functions will call FindRoot() on the caller's
// behalf with the create flag passed in.
//
// The cache is safe for concurrent use
func New(root string, trueRootID string, fs DirCacher) *DirCache {
	d := &DirCache{
		trueRootID: trueRootID,
		root:       root,
		fs:         fs,
	}
	d.Flush()
	d.ResetRoot()
	return d
}

// NewPinned keeps the first resolved mount root and enables namespace fencing.
func NewPinned(root, trueRootID string, fs DirCacher) *DirCache {
	dc := New(root, trueRootID, fs)
	dc.pinRoot = true
	return dc
}

// ErrNamespaceChanged means an origin response crossed an invalidation barrier.
var ErrNamespaceChanged = errors.New("directory namespace changed during lookup")

// NamespaceEpoch snapshots the namespace before origin I/O.
func (dc *DirCache) NamespaceEpoch() uint64 {
	if !dc.pinRoot {
		return 0
	}
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	return dc.epoch
}

// CheckNamespace rejects results obtained before the last namespace barrier.
func (dc *DirCache) CheckNamespace(epoch uint64) error {
	if dc.NamespaceEpoch() != epoch {
		return ErrNamespaceChanged
	}
	return nil
}

// dirEpochLimit bounds dirEpochs; overflow drops every entry.
const dirEpochLimit = 4096

// DirEpochMark returns a fence no directory has moved past yet: passed to
// CheckDir it rejects any directory bumped after the mark was taken. The mark
// itself moves on every global or directory bump.
func (dc *DirCache) DirEpochMark() uint64 {
	if !dc.pinRoot {
		return 0
	}
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	return dc.dirSeq
}

// CheckDir rejects a listing of dirID taken before the last namespace barrier
// or before the last content change of that directory. dirEpoch is the
// DirEpochMark taken before the listing.
func (dc *DirCache) CheckDir(globalEpoch uint64, dirID string, dirEpoch uint64) error {
	if !dc.pinRoot {
		return nil
	}
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	if dc.epoch != globalEpoch || dc.dirEpochLocked(dirID) > dirEpoch {
		return ErrNamespaceChanged
	}
	return nil
}

// Listing identifies one listing of the directory ID at Path, for CheckListing
// and PutListed.
type Listing struct {
	Path, ID string
	mark     uint64
}

// StartListing snapshots the fences before the directory is resolved; the
// caller sets ID once it is known.
func (dc *DirCache) StartListing(path string) Listing {
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	return Listing{Path: path, mark: dc.dirSeq}
}

// CheckListing rejects a listing whose path no longer leads to its directory,
// or whose directory may have changed since StartListing. A change limited to
// other directories moves NamespaceEpoch but does not reject the listing.
func (dc *DirCache) CheckListing(l Listing) error {
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	return dc.checkListingLocked(l)
}

func (dc *DirCache) checkListingLocked(l Listing) error {
	if id, ok := dc.cache[l.Path]; !ok || id != l.ID || dc.dirEpochLocked(l.ID) > l.mark {
		return ErrNamespaceChanged
	}
	return nil
}

// PutListed publishes the alias of a directory found in l if l is current.
func (dc *DirCache) PutListed(path, id string, l Listing) error {
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	if err := dc.checkListingLocked(l); err != nil {
		return err
	}
	if !dc.putLocked(path, id) {
		return ErrNamespaceChanged
	}
	return nil
}

// BumpDir moves the content fences of dirIDs without touching aliases.
func (dc *DirCache) BumpDir(dirIDs ...string) {
	if !dc.pinRoot {
		return
	}
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	dc.bumpDirLocked(dirIDs)
}

// Directory IDs are UUIDs whose case varies between event and listing sources.
func (dc *DirCache) dirEpochLocked(dirID string) uint64 {
	if e, ok := dc.dirEpochs[strings.ToLower(dirID)]; ok {
		return e
	}
	return dc.dirFloor
}

func (dc *DirCache) bumpDirLocked(dirIDs []string) {
	for _, id := range dirIDs {
		id = strings.ToLower(id)
		if _, ok := dc.dirEpochs[id]; !ok && len(dc.dirEpochs) >= dirEpochLimit {
			dc.dropDirEpochsLocked()
		}
		if dc.dirEpochs == nil {
			dc.dirEpochs = make(map[string]uint64)
		}
		dc.dirSeq++
		dc.dirEpochs[id] = dc.dirSeq
	}
}

// dropDirEpochsLocked raises the floor so dropped fences only grow.
func (dc *DirCache) dropDirEpochsLocked() {
	dc.dirEpochs = nil
	dc.dirFloor = dc.dirSeq
}

func (dc *DirCache) bumpGlobalLocked() {
	dc.epoch++
	dc.dirSeq++
	dc.dropDirEpochsLocked()
}

// NamespaceView is valid only during an InvalidateNamespace resolver call.
type NamespaceView struct {
	dc          *DirCache
	contentOnly *bool
	limited     *bool
	added       map[string]string
}

// BumpDir declares the change content-only: only the fences of dirIDs move.
// The global epoch and aliases stay, whatever scope the resolver returns.
func (v NamespaceView) BumpDir(dirIDs ...string) {
	if !v.dc.pinRoot {
		return
	}
	*v.contentOnly = true
	v.dc.bumpDirLocked(dirIDs)
}

// LimitTo declares that only the listings of dirIDs change and that the scope
// returned by the resolver names every alias that may be stale.
func (v NamespaceView) LimitTo(dirIDs ...string) {
	*v.limited = true
	v.dc.bumpDirLocked(dirIDs)
}

// PutNew publishes the alias of a directory that the change created, after the
// aliases in its scope were dropped. It has no effect if the scope is All or
// path is the root.
func (v NamespaceView) PutNew(path, id string) { v.added[path] = id }

// RootID returns the pinned mount root, or empty if not yet resolved.
func (v NamespaceView) RootID() string { return v.dc.mountRootID }

// InRootLineage reports an identity whose mutation may affect the mount root.
func (v NamespaceView) InRootLineage(id string) bool {
	return id == v.dc.mountRootID || v.dc.rootLineage[id]
}

// Outside reports whether the directory id certainly is not at or below the
// mount root.
func (v NamespaceView) Outside(id string) bool {
	dc := v.dc
	if id == dc.mountRootID || dc.mountRootID == dc.trueRootID {
		return false
	}
	if id == dc.trueRootID || dc.rootLineage[id] {
		return true
	}
	if _, inside := dc.invCache[id]; inside || !dc.whole {
		return false
	}
	if len(dc.outside) >= dirEpochLimit {
		dc.whole = false
		return false
	}
	dc.outside[id] = true
	return true
}

// NotWhole notes that directories may have come below the mount root of which
// there is no alias.
func (v NamespaceView) NotWhole() { v.dc.whole = false }

// SetWhole notes that a listing begun at epoch gave an alias to every directory
// below the root. Until one is lost, a directory without alias is outside.
func (dc *DirCache) SetWhole(epoch uint64) {
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	if !dc.pinRoot || dc.epoch != epoch {
		return
	}
	for id := range dc.invCache {
		if id != strings.ToLower(id) { // events have them in lower case
			return
		}
	}
	dc.whole, dc.outside = true, make(map[string]bool)
}

// Path looks up an ID in the mount's current aliases.
func (v NamespaceView) Path(id string) (string, bool) {
	p, ok := v.dc.invCache[id]
	return p, ok
}

// ID looks up a path in the mount's current aliases.
func (v NamespaceView) ID(p string) (string, bool) {
	id, ok := v.dc.cache[p]
	return id, ok
}

// InvalidateNamespace computes and publishes a memory-only stale barrier.
// A nil resolver invalidates all aliases except the pinned root. The resolver
// may use only its view: origin work and downstream callbacks must run outside it.
func (dc *DirCache) InvalidateNamespace(resolve func(NamespaceView) fs.ChangeScope) fs.ChangeScope {
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	scope := fs.ChangeScope{All: true}
	contentOnly, limited := false, false
	added := make(map[string]string)
	if resolve != nil {
		scope = resolve(NamespaceView{dc, &contentOnly, &limited, added})
	}
	if contentOnly {
		return scope
	}
	for _, id := range added {
		if dc.whole && dc.outside[id] { // a change in it was ignored
			scope = fs.ChangeScope{All: true}
		}
	}
	if scope.All {
		dc.whole = false
		dc.bumpGlobalLocked()
		id := dc.mountRootID
		if id == "" {
			id = dc.trueRootID
		}
		dc.cache = map[string]string{"": id}
		dc.invCache = map[string]string{id: ""}
	} else if len(scope.Parents) != 0 || len(scope.Subtrees) != 0 {
		if limited {
			dc.epoch++
		} else {
			dc.bumpGlobalLocked()
		}
		for _, subtree := range scope.Subtrees {
			dc.flushDirLocked(subtree)
		}
		for path, id := range added {
			dc.putLocked(path, id)
		}
	}
	return scope
}

// String returns the directory cache in string form for debugging
func (dc *DirCache) String() string {
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	var buf bytes.Buffer
	_, _ = buf.WriteString("DirCache{\n")
	_, _ = fmt.Fprintf(&buf, "\ttrueRootID: %q,\n", dc.trueRootID)
	_, _ = fmt.Fprintf(&buf, "\troot: %q,\n", dc.root)
	_, _ = fmt.Fprintf(&buf, "\trootID: %q,\n", dc.rootID)
	_, _ = fmt.Fprintf(&buf, "\trootParentID: %q,\n", dc.rootParentID)
	_, _ = fmt.Fprintf(&buf, "\tfoundRoot: %v,\n", dc.foundRoot)
	_, _ = buf.WriteString("\tcache: {\n")
	for k, v := range dc.cache {
		_, _ = fmt.Fprintf(&buf, "\t\t%q: %q,\n", k, v)
	}
	_, _ = buf.WriteString("\t},\n")
	_, _ = buf.WriteString("\tinvCache: {\n")
	for k, v := range dc.invCache {
		_, _ = fmt.Fprintf(&buf, "\t\t%q: %q,\n", k, v)
	}
	_, _ = buf.WriteString("\t},\n")
	_, _ = buf.WriteString("}\n")
	return buf.String()
}

// Get a directory ID given a path
//
// Returns the ID and a boolean as to whether it was found or not in
// the cache.
func (dc *DirCache) Get(path string) (id string, ok bool) {
	dc.cacheMu.RLock()
	id, ok = dc.cache[path]
	dc.cacheMu.RUnlock()
	return id, ok
}

// GetInv gets a path given a directory ID
//
// Returns the path and a boolean as to whether it was found or not in
// the cache.
func (dc *DirCache) GetInv(id string) (path string, ok bool) {
	dc.cacheMu.RLock()
	path, ok = dc.invCache[id]
	dc.cacheMu.RUnlock()
	return path, ok
}

// Put a (path, directory ID) pair into the cache
func (dc *DirCache) Put(path, id string) {
	dc.cacheMu.Lock()
	dc.putLocked(path, id)
	dc.cacheMu.Unlock()
}

// PutAtEpoch publishes an alias only if the origin result is still current.
func (dc *DirCache) PutAtEpoch(path, id string, epoch uint64) error {
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	if dc.epoch != epoch || !dc.putLocked(path, id) {
		return ErrNamespaceChanged
	}
	return nil
}

func (dc *DirCache) putLocked(path, id string) bool {
	if dc.pinRoot {
		if dc.mountRootID != "" && (path == "") != (id == dc.mountRootID) {
			return false
		}
		if oldPath, ok := dc.invCache[id]; ok && oldPath != path {
			dc.flushDirLocked(oldPath)
		}
		if oldID, ok := dc.cache[path]; ok && oldID != id {
			dc.flushDirLocked(path)
		}
	}
	dc.cache[path] = id
	dc.invCache[id] = path
	return true
}

// Flush the cache of all data
func (dc *DirCache) Flush() {
	dc.cacheMu.Lock()
	dc.cache = make(map[string]string)
	dc.invCache = make(map[string]string)
	dc.whole = false
	if dc.pinRoot {
		dc.dropDirEpochsLocked()
	}
	dc.cacheMu.Unlock()
}

// SetRootIDAlias sets the rootID to that passed in. This assumes that
// the new ID is just an alias for the old ID so does not flush
// anything.
//
// This should be called from FindLeaf (and only from FindLeaf) if it
// is discovered that the root ID is incorrect. For example some
// backends use "0" as a root ID, but it has a real ID which is needed
// for some operations.
func (dc *DirCache) SetRootIDAlias(rootID string) {
	if dc.pinRoot {
		return
	}
	// No locking as this is called from FindLeaf
	dc.rootID = rootID
	dc.Put("", dc.rootID)
}

// FlushDir flushes the map of all data starting with the path
// dir.
//
// If dir is empty string then this is equivalent to calling ResetRoot.
// Otherwise, with a pinned root, only the listings of dir, of what is below it
// and of its parent become stale.
func (dc *DirCache) FlushDir(dir string) {
	if dir == "" {
		dc.ResetRoot()
		return
	}
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	dc.flushFencedLocked(dir)
}

// FlushKnownDir is FlushDir for a dir found to be missing: with no alias at or
// below it there is nothing stale, and no listing is disturbed.
func (dc *DirCache) FlushKnownDir(dir string) {
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	for known := range dc.cache {
		if known == dir || strings.HasPrefix(known, dir+"/") {
			dc.flushFencedLocked(dir)
			return
		}
	}
}

func (dc *DirCache) flushFencedLocked(dir string) {
	if dc.pinRoot {
		parent, _ := SplitPath(dir)
		if id, ok := dc.cache[parent]; ok {
			dc.epoch++
			dc.bumpDirLocked([]string{id})
		} else {
			dc.bumpGlobalLocked()
		}
	}
	dc.flushDirLocked(dir)
}

// ForgetPath drops every alias at or below p, a path from the true root. If p
// is the cache's root or one of its parents the root is resolved again on next
// use, even when it is pinned. It must not be called from a DirCacher method.
func (dc *DirCache) ForgetPath(p string) {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	aboveRoot := dc.root == p || strings.HasPrefix(dc.root, p+"/")
	// Before the root is found the aliases are relative to the true root.
	if !aboveRoot && dc.foundRoot && dc.root != "" {
		var inside bool
		if p, inside = strings.CutPrefix(p, dc.root+"/"); !inside {
			return
		}
	}
	if dc.pinRoot {
		dc.bumpGlobalLocked()
	}
	if !aboveRoot {
		dc.flushDirLocked(p)
		return
	}
	dc.foundRoot = false
	dc.rootID, dc.rootParentID = dc.trueRootID, ""
	dc.mountRootID, dc.rootLineage, dc.whole = "", nil, false
	dc.cache = map[string]string{"": dc.trueRootID}
	dc.invCache = map[string]string{dc.trueRootID: ""}
}

func (dc *DirCache) flushDirLocked(dir string) {

	// Delete the root dir
	ID, ok := dc.cache[dir]
	if ok {
		dc.whole = false
		delete(dc.cache, dir)
		delete(dc.invCache, ID)
	}

	// And any sub directories
	dir += "/"
	for key, ID := range dc.cache {
		if strings.HasPrefix(key, dir) {
			dc.whole = false
			delete(dc.cache, key)
			delete(dc.invCache, ID)
		}
	}
}

// SplitPath splits a path into directory, leaf
//
// Path shouldn't start or end with a /
//
// If there are no slashes then directory will be "" and leaf = path
func SplitPath(path string) (directory, leaf string) {
	lastSlash := strings.LastIndex(path, "/")
	if lastSlash >= 0 {
		directory = path[:lastSlash]
		leaf = path[lastSlash+1:]
	} else {
		directory = ""
		leaf = path
	}
	return
}

// FindDir finds the directory passed in returning the directory ID
// starting from pathID
//
// Path shouldn't start or end with a /
//
// If create is set it will make the directory if not found.
//
// It will call FindRoot if it hasn't been called already
func (dc *DirCache) FindDir(ctx context.Context, path string, create bool) (pathID string, err error) {
	epoch := dc.NamespaceEpoch()
	dc.mu.Lock()
	err = dc._findRoot(ctx, create, epoch)
	rootID := dc.rootID
	if err != nil {
		dc.mu.Unlock()
		return "", err
	}
	if dc.pinRoot {
		// The epoch refuses a lookup crossed by a change of the root, so one
		// slow folder need not hold up the lookups of all others.
		dc.mu.Unlock()
	} else {
		defer dc.mu.Unlock()
	}
	return dc.findDir(ctx, rootID, path, create, epoch)
}

// lookupPath begins the lookup of path, one at a time. Call done after it.
func (dc *DirCache) lookupPath(ctx context.Context, path string) (done func(), err error) {
	for {
		dc.findMu.Lock()
		busy, ok := dc.finding[path]
		if !ok {
			busy = make(chan struct{})
			if dc.finding == nil {
				dc.finding = make(map[string]chan struct{})
			}
			dc.finding[path] = busy
		}
		dc.findMu.Unlock()
		if !ok {
			return func() {
				dc.findMu.Lock()
				delete(dc.finding, path)
				dc.findMu.Unlock()
				close(busy)
			}, nil
		}
		select {
		case <-busy:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// getAtEpoch returns the cached ID of path unless the namespace has changed.
func (dc *DirCache) getAtEpoch(path string, epoch uint64) (pathID string, ok bool, err error) {
	dc.cacheMu.RLock()
	defer dc.cacheMu.RUnlock()
	if dc.epoch != epoch {
		return "", false, ErrNamespaceChanged
	}
	pathID, ok = dc.cache[path]
	return pathID, ok, nil
}

// findDir is FindDir below the root rootID, which was found.
//
// Call with a lock on mu unless pinRoot is set.
func (dc *DirCache) findDir(ctx context.Context, rootID, path string, create bool, epoch uint64) (pathID string, err error) {
	// If it is the root, then return it
	if path == "" {
		return rootID, dc.CheckNamespace(epoch)
	}

	// If it is in the cache then return it
	pathID, ok, err := dc.getAtEpoch(path, epoch)
	if err != nil || ok {
		return pathID, err
	}
	if dc.pinRoot {
		// A lookup holds its path and waits for the parent, never the reverse.
		done, err := dc.lookupPath(ctx, path)
		if err != nil {
			return "", err
		}
		defer done()
		pathID, ok, err = dc.getAtEpoch(path, epoch)
		if err != nil || ok {
			return pathID, err
		}
	}

	// Split the path into directory, leaf
	directory, leaf := SplitPath(path)

	// Recurse and find pathID for parent directory
	parentPathID, err := dc.findDir(ctx, rootID, directory, create, epoch)
	if err != nil {
		return "", err

	}

	// Find the leaf in parentPathID
	pathID, found, err := dc.fs.FindLeaf(ctx, parentPathID, leaf)
	if err != nil {
		return "", err
	}
	if err := dc.CheckNamespace(epoch); err != nil {
		return "", err
	}

	// If not found create the directory if required or return an error
	if !found {
		if create {
			pathID, err = dc.fs.CreateDir(ctx, parentPathID, leaf)
			if err != nil {
				return "", fmt.Errorf("failed to make directory: %w", err)
			}
		} else {
			return "", fs.ErrorDirNotFound
		}
	}

	if err := dc.PutAtEpoch(path, pathID, epoch); err != nil {
		return "", err
	}
	return pathID, nil
}

// FindPath finds the leaf and directoryID from a path
//
// If called with path == "" then it will return the ID of the parent
// directory of the root and the leaf name of the root in that
// directory. Note that it won't create the root directory in this
// case even if create is true.
//
// If create is set parent directories will be created if they don't exist
//
// It will call FindRoot if it hasn't been called already
func (dc *DirCache) FindPath(ctx context.Context, path string, create bool) (leaf, directoryID string, err error) {
	if path == "" {
		_, leaf = SplitPath(dc.root)
		directoryID, err = dc.RootParentID(ctx, create)
	} else {
		var directory string
		directory, leaf = SplitPath(path)
		directoryID, err = dc.FindDir(ctx, directory, create)
	}
	return leaf, directoryID, err
}

// FindRoot finds the root directory if not already found
//
// If successful this changes the root of the cache from the true root
// to the root specified by the path passed into New.
//
// Resets the root directory.
//
// If create is set it will make the directory if not found
func (dc *DirCache) FindRoot(ctx context.Context, create bool) error {
	epoch := dc.NamespaceEpoch()
	dc.mu.Lock()
	defer dc.mu.Unlock()
	return dc._findRoot(ctx, create, epoch)
}

// _findRoot finds the root directory if not already found
//
// Resets the root directory.
//
// If create is set it will make the directory if not found.
//
// Call with mu held
func (dc *DirCache) _findRoot(ctx context.Context, create bool, epoch uint64) error {
	if dc.foundRoot {
		return dc.CheckNamespace(epoch)
	}
	if create {
		dc.forgetAboveRoot()
	}
	rootID, err := dc.findDir(ctx, dc.rootID, dc.root, create, epoch)
	if err != nil {
		return err
	}
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	if dc.epoch != epoch {
		return ErrNamespaceChanged
	}
	dc.foundRoot = true
	dc.rootID = rootID

	// Find the parent of the root while we still have the root
	// directory tree cached
	rootParentPath, _ := SplitPath(dc.root)
	dc.rootParentID = dc.cache[rootParentPath]
	if dc.pinRoot {
		dc.mountRootID = rootID
		if rootParentPath != "" {
			dc.rootLineage = make(map[string]bool)
			for parent := rootParentPath; parent != ""; parent, _ = SplitPath(parent) {
				dc.rootLineage[dc.cache[parent]] = true
			}
		}
	}

	// Reset the tree based on dc.root
	dc.cache = map[string]string{"": rootID}
	dc.invCache = map[string]string{rootID: ""}
	return nil
}

// forgetAboveRoot drops the folders that an earlier lookup cached above a root
// that is not found. They can have moved since, so nothing is created in them
// before they are resolved again. Call with mu held.
func (dc *DirCache) forgetAboveRoot() {
	if !dc.pinRoot {
		return
	}
	dc.cacheMu.Lock()
	defer dc.cacheMu.Unlock()
	dc.cache = map[string]string{"": dc.trueRootID}
	dc.invCache = map[string]string{dc.trueRootID: ""}
}

// FoundRoot returns whether the root directory has been found yet
func (dc *DirCache) FoundRoot() bool {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	return dc.foundRoot
}

// RootID returns the ID of the root directory
//
// If create is set it will make the root directory if not found
func (dc *DirCache) RootID(ctx context.Context, create bool) (ID string, err error) {
	epoch := dc.NamespaceEpoch()
	dc.mu.Lock()
	defer dc.mu.Unlock()
	err = dc._findRoot(ctx, create, epoch)
	if err != nil {
		return "", err
	}
	return dc.rootID, nil
}

// RootParentID returns the ID of the parent of the root directory
//
// If create is set it will make the root parent directory if not found (but not the root)
func (dc *DirCache) RootParentID(ctx context.Context, create bool) (ID string, err error) {
	epoch := dc.NamespaceEpoch()
	dc.mu.Lock()
	defer dc.mu.Unlock()
	if !dc.foundRoot {
		if dc.root == "" {
			return "", errors.New("is root directory")
		}
		// Find the rootParentID without creating the root
		rootParent, _ := SplitPath(dc.root)
		if create {
			dc.forgetAboveRoot()
		}
		rootParentID, err := dc.findDir(ctx, dc.rootID, rootParent, create, epoch)
		if err != nil {
			return "", err
		}
		dc.rootParentID = rootParentID
	} else if dc.rootID == dc.trueRootID {
		return "", errors.New("is root directory")
	}
	return dc.rootParentID, dc.CheckNamespace(epoch)
}

// ResetRoot clears the cache and resets root discovery unless the root is pinned.
func (dc *DirCache) ResetRoot() {
	if dc.pinRoot {
		dc.InvalidateNamespace(nil)
		return
	}
	dc.mu.Lock()
	defer dc.mu.Unlock()
	dc.foundRoot = false
	dc.Flush()

	// Put the true root in
	dc.rootID = dc.trueRootID

	// Put the root directory in
	dc.Put("", dc.rootID)
}

// DirMove prepares to move the directory (srcDC, srcRoot, srcRemote)
// into the directory (dc, dstRoot, dstRemote)
//
// It does all the checking, creates intermediate directories and
// returns leafs and IDs ready for the move.
//
// This returns:
//
// - srcID - ID of the source directory
// - srcDirectoryID - ID of the parent of the source directory
// - srcLeaf - leaf name of the source directory
// - dstDirectoryID - ID of the parent of the destination directory
// - dstLeaf - leaf name of the destination directory
//
// These should be used to do the actual move then
// srcDC.FlushDir(srcRemote) should be called.
func (dc *DirCache) DirMove(
	ctx context.Context, srcDC *DirCache, srcRoot, srcRemote, dstRoot, dstRemote string) (srcID, srcDirectoryID, srcLeaf, dstDirectoryID, dstLeaf string, err error) {
	var (
		dstDC   = dc
		srcPath = path.Join(srcRoot, srcRemote)
		dstPath = path.Join(dstRoot, dstRemote)
	)

	// Refuse to move to or from the root
	if srcPath == "" || dstPath == "" {
		// fs.Debugf(src, "DirMove error: Can't move root")
		err = errors.New("can't move root directory")
		return
	}

	// Find ID of dst parent, creating subdirs if necessary
	dstLeaf, dstDirectoryID, err = dstDC.FindPath(ctx, dstRemote, true)
	if err != nil {
		return
	}

	// Check destination does not exist
	_, err = dstDC.FindDir(ctx, dstRemote, false)
	if err == fs.ErrorDirNotFound {
		// OK
	} else if err != nil {
		return
	} else {
		err = fs.ErrorDirExists
		return
	}

	// Find ID of src parent
	srcLeaf, srcDirectoryID, err = srcDC.FindPath(ctx, srcRemote, false)
	if err != nil {
		return
	}

	// Find ID of src
	srcID, err = srcDC.FindDir(ctx, srcRemote, false)
	if err != nil {
		return
	}

	return
}
