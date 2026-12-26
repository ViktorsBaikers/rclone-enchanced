package downloaders

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/asyncreader"
)

// feeds knows what arrives from the source for one downloader. The downloader
// itself sees it only in blocks of up to 1 MiB, which is too late to tell a
// slow source from one that does not answer.
type feeds struct {
	mu   sync.Mutex // leaf lock, also for each feed
	list []*feed
	busy int  // calls which wait for the source
	bad  bool // the last call failed or there was none, so the next one is due
	done bool // the downloader has ended

	writing atomic.Bool // the downloader has read bytes of a watched source and writes them
}

// watched is the source of a downloader without a buffer of its own, whose
// reads tell whether it waits for the source or for something else.
type watched struct {
	io.ReadCloser
	fds *feeds
}

// Read reads from the source
func (w watched) Read(p []byte) (int, error) {
	w.fds.writing.Store(false)
	n, err := w.ReadCloser.Read(p)
	w.fds.writing.Store(n > 0)
	return n, err
}

// feed is one reader of the source.
type feed struct {
	io.ReadCloser
	dl     *downloader
	start  int64     // offset of its first byte
	pos    int64     // offset of its next byte
	last   time.Time // when the last byte arrived
	closed bool
}

// call runs fn, which waits for the source, and notes its error.
func (fds *feeds) call(dls *Downloaders, fn func() error) error {
	fds.mu.Lock()
	fds.busy++
	fds.mu.Unlock()
	err := fn()
	bad := err != nil && err != io.EOF
	fds.mu.Lock()
	fds.busy--
	fds.bad = bad
	fds.mu.Unlock()
	if bad && !onlyCancelled(err) {
		dls.sourceErr.Store(&sourceError{err: err, at: time.Now()})
	}
	return err
}

// sourceError is an error of the source.
type sourceError struct {
	err error
	at  time.Time
}

// onlyCancelled reports whether err says no more than that we ended a call.
func onlyCancelled(err error) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if err == context.Canceled {
			return true
		}
	}
	return false
}

// arrived returns when the last byte arrived that the downloader can write
// next, as it has written all up to offset. Bytes behind a hole do not count.
func (fds *feeds) arrived(offset int64, parallel bool) (last time.Time) {
	fds.mu.Lock()
	defer fds.mu.Unlock()
	written := offset
	if fds.busy == 0 && !fds.bad && !fds.done {
		return time.Now() // it waits for something else, as --bwlimit
	}
	slices.SortFunc(fds.list, func(a, b *feed) int { return cmp.Compare(a.start, b.start) })
	for _, f := range fds.list {
		if f.start > offset {
			break
		}
		offset = max(offset, f.pos)
		if f.last.After(last) {
			last = f.last
		}
	}
	// Several streams hand over less than has arrived, so there only the
	// downloader knows. With one, a whole block is ready for it.
	elsewhere := offset-written >= asyncreader.BufferSize
	if parallel {
		elsewhere = fds.writing.Load()
	}
	if !fds.done && elsewhere {
		return time.Now() // it waits for the disk or --bwlimit
	}
	return last
}

// end notes that nothing more is read from the source.
func (fds *feeds) end() {
	fds.mu.Lock()
	fds.done = true
	fds.mu.Unlock()
}

// written forgets the closed feeds whose bytes are in the cache.
func (fds *feeds) written(offset int64) {
	fds.mu.Lock()
	defer fds.mu.Unlock()
	fds.list = slices.DeleteFunc(fds.list, func(f *feed) bool { return f.closed && f.pos <= offset })
}

// fedObject is the source of a downloader.
type fedObject struct {
	fs.Object
	dl *downloader
}

// Open opens the object
func (o *fedObject) Open(ctx context.Context, options ...fs.OpenOption) (rc io.ReadCloser, err error) {
	var start int64
	for _, option := range options {
		switch x := option.(type) {
		case *fs.RangeOption:
			start, _ = x.Decode(o.Size())
		case *fs.SeekOption:
			start = x.Offset
		}
	}
	fds := &o.dl.feeds
	err = fds.call(o.dl.dls, func() (err error) {
		rc, err = o.Object.Open(ctx, options...)
		return err
	})
	if err != nil {
		return nil, err
	}
	f := &feed{ReadCloser: rc, dl: o.dl, start: start, pos: start}
	fds.mu.Lock()
	fds.list = append(fds.list, f)
	fds.mu.Unlock()
	if rs, ok := rc.(fs.RangeSeeker); ok {
		return &seekableFeed{feed: f, rs: rs}, nil
	}
	return f, nil
}

// Read reads from the source
func (f *feed) Read(p []byte) (n int, err error) {
	fds := &f.dl.feeds
	err = fds.call(f.dl.dls, func() (err error) {
		n, err = f.ReadCloser.Read(p)
		return err
	})
	if n > 0 {
		fds.mu.Lock()
		f.pos += int64(n)
		f.last = time.Now()
		fds.mu.Unlock()
	}
	return n, err
}

// Close closes the reader
func (f *feed) Close() error {
	f.dl.feeds.mu.Lock()
	f.closed = true
	f.dl.feeds.mu.Unlock()
	return f.ReadCloser.Close()
}

// seekableFeed is a feed whose reader can seek.
type seekableFeed struct {
	*feed
	rs fs.RangeSeeker
}

// RangeSeek seeks the reader
func (f *seekableFeed) RangeSeek(ctx context.Context, offset int64, whence int, length int64) (n int64, err error) {
	fds := &f.dl.feeds
	err = fds.call(f.dl.dls, func() (err error) {
		n, err = f.rs.RangeSeek(ctx, offset, whence, length)
		return err
	})
	if err == nil {
		fds.mu.Lock()
		f.start, f.pos = n, n
		fds.mu.Unlock()
	}
	return n, err
}

// patientSource is a remote whose server may need long to get the bytes from
// the storage behind it.
type patientSource interface {
	// StillTries reports whether the server works, so that it is worth to wait
	// for a read. err is its last error, or nil. It is false if that is the
	// answer of the server.
	StillTries(ctx context.Context, err error) bool
}

// _askServer finds out whether the server works, for the readers who have
// waited for long. The answer comes later.
//
// Call with the mutex held
func (dls *Downloaders) _askServer(since time.Time) {
	if dls.patient == nil || time.Since(dls.asked) < askEvery {
		return
	}
	dls.asked = time.Now()
	last := dls.lastError(since)
	dls.wg.Go(func() {
		ctx, cancel := context.WithTimeout(dls.ctx, askTimeout)
		defer cancel()
		tries := dls.patient.StillTries(ctx, last)
		dls.mu.Lock()
		defer dls.mu.Unlock()
		if tries {
			dls.answered = time.Now()
		} else {
			dls.answered = time.Time{}
		}
	})
}

// lastError returns the last error of the source since then, or nil.
func (dls *Downloaders) lastError(since time.Time) error {
	if last := dls.sourceErr.Load(); last != nil && !last.at.Before(since) {
		return last.err
	}
	return nil
}

// stallError ends a waiter for which nothing arrives.
type stallError struct {
	since  time.Time     // when the last byte arrived
	waited time.Duration // since then
	ended  []*downloader // the downloaders it was waiting for
}

// Error returns the message without the last error of the source
func (e *stallError) Error() string {
	return fmt.Sprintf("no data from the source for %v", e.waited.Round(time.Second))
}

// wait lets the downloaders end, so that the next read starts a new one, and
// returns the error for the reader.
func (e *stallError) wait(dls *Downloaders) error {
	ended := make(chan struct{})
	go func() {
		for _, dl := range e.ended {
			dl.wg.Wait()
		}
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(time.Second):
	}
	last := dls.lastError(e.since)
	if last == nil {
		return e
	}
	// Not wrapped: it must not look like a cancelled upload or a missing file.
	return fmt.Errorf("%w, last error: %v", e, last)
}

// _failStalled ends the waiters and the downloaders for which no byte arrived
// for stallLimit. A younger waiter gets a new downloader in place of its own, and
// so does one whose server works, until patientLimit.
//
// Call with the mutex held
func (dls *Downloaders) _failStalled() {
	for _, dl := range dls.dls {
		_, offset := dl.getRange()
		if last := dl.feeds.arrived(offset, dls.parallel()); last.After(dl.last) {
			dl.last = last
		}
	}
	window := max(int64(fs.GetConfig(dls.ctx).BufferSize), minWindow)
	waiters := dls.waiters[:0]
	for _, w := range dls.waiters {
		missing := dls.item.FindMissing(w.r).Pos
		var serving []*downloader
		for _, dl := range dls.dls {
			// as in _ensureDownloader
			if start, offset := dl.getRange(); missing >= start && missing < offset+window {
				serving = append(serving, dl)
				if dl.last.After(w.since) {
					w.since = dl.last
				}
			}
		}
		waited := time.Since(w.since)
		if waited >= stallLimit-askTimeout-backgroundKickerInterval {
			dls._askServer(w.since)
		}
		if waited < stallLimit || waited < patientLimit && time.Since(dls.answered) < answerValid {
			waiters = append(waiters, w)
			continue
		}
		for _, dl := range serving {
			dl.cancel()
		}
		w.errChan <- &stallError{since: w.since, waited: waited, ended: serving}
	}
	dls.waiters = waiters
	for _, dl := range dls.dls {
		if min(time.Since(dl.started), time.Since(dl.last)) >= stallLimit {
			dl.cancel()
		}
	}
}
