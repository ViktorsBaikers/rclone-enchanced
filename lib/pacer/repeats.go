package pacer

import (
	"context"
	"sync"
	"time"
)

// repeatInterval is the time between two repeats of split pacers.
//
// 10 a second is little for a server in trouble, however many calls fail, and
// still gives each of 48 files a repeat within 5 s.
const repeatInterval = 100 * time.Millisecond

// repeats is the queue in which the calls of split pacers wait for a repeat.
type repeats struct {
	mu      sync.Mutex
	waiting []*repeat
	granted map[string]int // failed repeats of each key while others wait
	next    time.Time      // when the next repeat may start
	paused  time.Time      // no repeat before this, from Retry-After
	timer   *time.Timer
}

// repeat is a call that waits.
type repeat struct {
	key  string
	told bool          // the server told it to wait
	turn chan struct{} // closed when it may go
}

// wait blocks until the call for key, whose last error is err, may repeat, or
// ctx ends.
func (r *repeats) wait(ctx context.Context, key string, err error) error {
	_, told := IsRetryAfter(err)
	w := &repeat{key: key, told: told, turn: make(chan struct{})}
	r.mu.Lock()
	r.waiting = append(r.waiting, w)
	r._dispatch()
	r.mu.Unlock()
	select {
	case <-w.turn:
		return nil
	case <-ctx.Done():
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range r.waiting {
		if r.waiting[i] == w {
			r._remove(i)
			break
		}
	}
	return ctx.Err()
}

// answered notes the answer to a call for key.
func (r *repeats) answered(key string, repeated bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if repeated && err == nil {
		// The server is well for this key: let another one go at once, besides
		// those that the time lets go.
		delete(r.granted, key)
		if len(r.waiting) > 0 && !now.Before(r.paused) {
			r._grant()
		}
	}
	// Between two pauses at least one repeat goes, and answers to first tries do
	// not make a pause longer: new calls could else hold back repeats for ever.
	r._dispatch()
	if delay, ok := IsRetryAfter(err); ok && (repeated || !now.Before(r.paused)) {
		if until := now.Add(delay); until.After(r.paused) {
			r.paused = until
		}
	}
}

// _dispatch lets the next call go if it is time, and sets the timer for more.
//
// Call with the mutex held.
func (r *repeats) _dispatch() {
	for len(r.waiting) > 0 {
		now := time.Now()
		at := r.next
		if r.paused.After(at) {
			at = r.paused
		}
		if at.After(now) {
			if r.timer != nil {
				r.timer.Stop()
			}
			r.timer = time.AfterFunc(at.Sub(now), func() {
				r.mu.Lock()
				defer r.mu.Unlock()
				r._dispatch()
			})
			return
		}
		r.next = now.Add(repeatInterval)
		r._grant()
	}
}

// _grant lets the first call of the queue go.
//
// Call with the mutex held.
func (r *repeats) _grant() {
	// The key with the fewest repeats goes first, so a file that fails once
	// does not wait for those that always fail. Retry-After counts as one: the
	// next such answer stops all repeats again, so the others go before it.
	best, least := 0, 0
	for i, w := range r.waiting {
		n := r.granted[w.key]
		if w.told {
			n++
		}
		if i == 0 || n < least {
			best, least = i, n
		}
	}
	w := r.waiting[best]
	if r.granted == nil {
		r.granted = map[string]int{}
	}
	r.granted[w.key]++
	close(w.turn)
	r._remove(best)
}

// _remove takes the call at i out of the queue.
//
// Call with the mutex held.
func (r *repeats) _remove(i int) {
	r.waiting = append(r.waiting[:i], r.waiting[i+1:]...)
	if len(r.waiting) == 0 {
		clear(r.granted)
	}
}
