package vfs

import (
	"errors"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/list"
	"github.com/rclone/rclone/lib/dircache"
)

// dirNamespace tracks freshness without retaining directories or taking their locks.
// A Dir may take mu while holding Dir.mu, never the reverse.
type dirNamespace struct {
	mu     sync.Mutex
	epoch  uint64
	listed map[string]uint64 // path -> inode of the published listing
}

func (n *dirNamespace) invalidate(scope fs.ChangeScope) error {
	if !scope.All && len(scope.Parents) == 0 && len(scope.Subtrees) == 0 {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.epoch++
	if scope.All {
		clear(n.listed)
		return nil
	}
	for _, parent := range scope.Parents {
		delete(n.listed, parent)
	}
	for _, subtree := range scope.Subtrees {
		if subtree == "" {
			clear(n.listed)
			break
		}
		for remote := range n.listed {
			rest, matches := strings.CutPrefix(remote, subtree)
			if matches && (rest == "" || rest[0] == '/') {
				delete(n.listed, remote)
			}
		}
	}
	return nil
}

type dirRead struct {
	path  string
	epoch uint64
	done  chan struct{}
	err   error
}

var errDirReadInvalidated = errors.New("directory changed during read")

const maxDirReadRetries = 3

// retryDirRead reports whether a pure directory read crossed a namespace
// event and may be repeated against a fresh epoch.
func retryDirRead(err error) bool {
	return errors.Is(err, errDirReadInvalidated) || errors.Is(err, dircache.ErrNamespaceChanged)
}

// _readDirRetry reads the directory, repeating a read crossed by a namespace
// event at most maxDirReadRetries times in all. Call with d.mu held.
func (d *Dir) _readDirRetry() (err error) {
	for range maxDirReadRetries {
		if err = d._readDir(); !retryDirRead(err) {
			break
		}
	}
	return err
}

// _forgetListing removes this Dir's publication, without affecting a newer inode at the same path.
func (d *Dir) _forgetListing() {
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		if n.listed[d.path] == d.inode {
			delete(n.listed, d.path)
		}
		n.mu.Unlock()
	}
}

// _readState captures freshness and the origin epoch together, with Dir.mu held.
func (d *Dir) _readState(when time.Time) (age time.Duration, stale bool, epoch uint64) {
	age, stale = d._age(when)
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		epoch = n.epoch
		stale = stale || n.listed[d.path] != d.inode
		n.mu.Unlock()
	}
	return
}

// _beginReadPublication keeps a partially merged listing stale if an event wins the race.
func (d *Dir) _beginReadPublication(epoch uint64) error {
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		if epoch != n.epoch {
			n.mu.Unlock()
			return errDirReadInvalidated
		}
		if n.listed[d.path] == d.inode {
			delete(n.listed, d.path)
		}
		n.mu.Unlock()
	}
	d.read = time.Time{}
	return nil
}

// _publishRead commits freshness only if the origin read still belongs to this epoch.
func (d *Dir) _publishRead(when time.Time, epoch uint64) error {
	if n := d.vfs.namespace; n != nil {
		n.mu.Lock()
		if epoch != n.epoch {
			n.mu.Unlock()
			return errDirReadInvalidated
		}
		n.listed[d.path] = d.inode
		d.read = when
		n.mu.Unlock()
	} else {
		d.read = when
	}
	d.cleanupTimer.Reset(time.Duration(d.vfs.Opt.DirCacheTime * 2))
	return nil
}

// _addLocalNode installs a local-only entry which shadows anything the remote
// reports under the same leaf. Call with d.mu held.
func (d *Dir) _addLocalNode(leaf string, node Node) {
	if d.local == nil {
		d.local = make(map[string]struct{})
	}
	if d.virtual == nil {
		d.virtual = make(map[string]vState)
	}
	d.items[leaf] = node
	d.local[leaf] = struct{}{}
	if _, found := d.virtual[leaf]; !found {
		d.addVirtual(1)
	}
	if node.IsDir() {
		d.virtual[leaf] = vAddDir
	} else {
		d.virtual[leaf] = vAddFile
	}
}

func (d *Dir) _listSorted(dirPath string) (fs.DirEntries, error) {
	if d.vfs.namespace != nil {
		d.mu.Unlock()
		defer d.mu.Lock()
	}
	return list.DirSorted(d.vfs.ctx, d.f, false, dirPath)
}

// _localStatLocked resolves a locally held pending node when the origin cannot
// be listed. Call with d.mu held.
func (d *Dir) _localStatLocked(leaf string) (Node, bool) {
	node, ok := d.items[leaf]
	if !ok {
		return nil, false
	}
	if _, localOnly := d.local[leaf]; localOnly {
		return node, true
	}
	cache := d.vfs.cache
	if cache == nil {
		return nil, false
	}
	cachePath := path.Join(d.path, leaf)
	switch n := node.(type) {
	case *File:
		if cache.HeldItem(n.CachePath()) != "" || cache.DirtyItem(n.CachePath()) != nil {
			return node, true
		}
	case *Dir:
		if cache.HeldInTree(cachePath) {
			return node, true
		}
	}
	return nil, false
}
