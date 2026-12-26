package teldrive

import (
	"context"
	"sync"
)

// place is where an entry is found: the ID of its folder and its name there,
// as the server knows them.
type place struct{ parentID, name string }

func (f *Fs) place(directoryID, leaf string) place {
	return place{parentIDOrRoot(directoryID), f.opt.Enc.FromStandardName(leaf)}
}

// placeLocks keeps other requests away from an entry that is on its way.
//
// A move to another folder and another name takes two requests. Between them
// the entry is in the new folder with its old name, or in the old folder with
// its new name. An upload that completes at that place replaces the entry,
// which the server then deletes for good. So the requests that can put an entry
// at a place wait for the move, and the move waits for them. A lookup waits as
// well, or it takes the entry on its way for one that stays there.
//
// This works only within one process. Another client of the same server, such
// as a second rclone or the web page, can still replace an entry on its way.
type placeLocks struct {
	mu   sync.Mutex
	held map[place]chan struct{} // closed when the place is free again
}

// places serves all remotes, as several of them can be on one server. IDs of
// folders are unique; the top folders of two servers only wait needlessly.
var places = placeLocks{held: map[place]chan struct{}{}}

// lock takes all wanted places at once. While it waits it holds none of them,
// so calls never wait for each other.
func (l *placeLocks) lock(ctx context.Context, wanted ...place) (unlock func(), err error) {
	free := make(chan struct{})
	for {
		var busy chan struct{}
		l.mu.Lock()
		for _, p := range wanted {
			if busy = l.held[p]; busy != nil {
				break
			}
		}
		if busy == nil {
			for _, p := range wanted {
				l.held[p] = free
			}
			l.mu.Unlock()
			return func() {
				l.mu.Lock()
				defer l.mu.Unlock()
				for _, p := range wanted {
					delete(l.held, p)
				}
				close(free)
			}, nil
		}
		l.mu.Unlock()
		select {
		case <-busy:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
