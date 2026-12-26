// Package downloaders provides utilities for the VFS layer
package downloaders

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/asyncreader"
	"github.com/rclone/rclone/fs/chunkedreader"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/rclone/rclone/vfs/vfscommon"
)

// FIXME implement max downloaders

const (
	// max number of bytes a reader should skip over before closing it
	maxSkipBytes = 1024 * 1024
	// time between background kicks of waiters to pick up errors
	backgroundKickerInterval = 5 * time.Second
	// retryBaseDelay and retryMaxDelay bound retries after a source failure.
	retryBaseDelay = 100 * time.Millisecond
	retryMaxDelay  = 2 * time.Second
	// how long Close waits for a source that hangs before cancelling it
	closeTimeout = 5 * time.Second
	// how long a reader waits without a new byte before it gets an error.
	// Without this a source that does not answer holds the reader for hours
	stallLimit = 60 * time.Second
	// The same while the server works and has not refused the read: the storage
	// behind it may need longer. TelDrive itself tries for about 80 s, or 40 s with
	// download-stream-bots 1
	patientLimit = 180 * time.Second
	// how often to ask such a server, how long it may take to answer, and how
	// long that counts
	askEvery    = 10 * time.Second
	askTimeout  = 10 * time.Second
	answerValid = 25 * time.Second
	// If a downloader is within this range or --buffer-size
	// whichever is the larger, we will reuse the downloader
	minWindow = 1024 * 1024
	// Read ahead this many times what was read without a break, within the
	// limits of --buffer-size and --vfs-read-ahead
	readAheadFactor = 4
	// A downloader nobody has read from for this long makes room for a reader
	// who waits elsewhere in the file. Players pause for seconds between bursts.
	makeRoomAfter = 5 * time.Second
	// The same with at least half of --vfs-read-ahead in hand, enough for a break
	// of the line.
	makeRoomFullAfter = time.Second
	// A read that waited for slowRead and then worked is named in the log, for
	// each opened film at most once in slowReadEvery
	slowRead      = 10 * time.Second
	slowReadEvery = time.Minute
)

// ErrClosed is returned to a waiter whose range had not arrived when the
// downloaders were closed.
var ErrClosed = errors.New("vfs cache: downloaders closed")

// Item is the interface that an item to download must obey
type Item interface {
	// FindMissing adjusts r returning a new ranges.Range which only
	// contains the range which needs to be downloaded. This could be
	// empty - check with IsEmpty. It also adjust this to make sure it is
	// not larger than the file.
	FindMissing(r ranges.Range) (outr ranges.Range)

	// HasRange returns true if the current ranges entirely include range
	HasRange(r ranges.Range) bool

	// RunStart returns the start of the present bytes which reach
	// up to pos without a hole, or pos if there are none.
	RunStart(pos int64) int64

	// WriteAtNoOverwrite writes b to the file, but will not overwrite
	// already present ranges.
	//
	// This is used by the downloader to write bytes to the file
	//
	// It returns n the total bytes processed and skipped the number of
	// bytes which were processed but not actually written to the file.
	WriteAtNoOverwrite(b []byte, off int64) (n int, skipped int, err error)
}

// Downloaders is a number of downloader~s and a queue of waiters
// waiting for segments to be downloaded to a file.
type Downloaders struct {
	// Write once - no locking required
	ctx    context.Context
	cancel context.CancelFunc
	item   Item
	opt    *vfscommon.Options
	src    fs.Object // source object
	remote string
	wg     sync.WaitGroup

	sourceErr atomic.Pointer[sourceError] // last error of src
	patient   patientSource               // nil if src has no such server

	// Read write
	mu         sync.Mutex
	dls        []*downloader
	waiters    []waiter
	errorCount int   // number of consecutive errors
	lastErr    error // last error received
	retryTimer *time.Timer
	retryReady bool
	closing    bool
	lostLogged bool      // has logged that the content of the file is lost
	slowLogged time.Time // when logSlow has logged
	asked      time.Time // when the server was last asked whether it works
	answered   time.Time // when it last said so
}

// waiter is a range we are waiting for and a channel to signal when
// the range is found
type waiter struct {
	r       ranges.Range
	errChan chan<- error
	since   time.Time // when its last byte arrived, or when it started to wait
}

// aheadLimiter is a source which asks for more than was read from it.
type aheadLimiter interface {
	// Limit ends asking ahead of the reads at offset
	Limit(offset int64)
	// Asked returns the end of what has been asked for
	Asked() int64
}

// downloader represents a running download for part of a file.
type downloader struct {
	last time.Time // when the last byte arrived that it can write, protected by dls.mu

	// Write once
	started time.Time
	ctx     context.Context    // for reading the source
	cancel  context.CancelFunc // ends reading at once
	feeds   feeds              // what arrives from the source
	dls     *Downloaders       // parent structure
	quit    chan struct{}      // close to quit the downloader
	wg      sync.WaitGroup     // to keep track of downloader goroutine
	kick    chan struct{}      // kick the downloader when needed

	// Read write
	mu        sync.Mutex
	start     int64     // start offset
	offset    int64     // current offset
	maxOffset int64     // maximum offset we are reading to
	wanted    time.Time // when somebody last read here
	read      int64     // end of that read
	paused    bool      // by the last close of the file
	again     bool      // read from after that: somebody opens the file for each piece
	tr        *accounting.Transfer
	in        *accounting.Account // input we are reading from
	ahead     aheadLimiter        // source if it reads ahead with several streams
	skipped   int64               // number of bytes we have skipped sequentially
	writeErr  error               // cache write error from dl.Write, protected by mu
	_closed   bool                // set to true if downloader is closed
	stop      bool                // set to true if we have called _stop()
}

// New makes a downloader for item
func New(ctx context.Context, item Item, opt *vfscommon.Options, remote string, src fs.Object) (dls *Downloaders) {
	if src == nil {
		panic("internal error: newDownloaders called with nil src object")
	}
	ctx, cancel := context.WithCancel(ctx)
	dls = &Downloaders{
		ctx:    ctx,
		cancel: cancel,
		item:   item,
		opt:    opt,
		src:    src,
		remote: remote,
	}
	dls.patient, _ = fs.UnWrapObject(src).Fs().(patientSource)
	dls.wg.Go(func() {
		ticker := time.NewTicker(backgroundKickerInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				err := dls.kickWaiters()
				if err != nil {
					dls.logError("failed to kick waiters", err)
				}
			case <-ctx.Done():
				_ = dls.kickWaiters() // in a pause before a retry nobody else ends them
				return
			}
		}
	})

	return dls
}

// Accumulate errors for this downloader
//
// It should be called with
//
//	n bytes downloaded
//	err is error from download
//
// call with lock held
func (dls *Downloaders) _countErrors(n int64, err error) {
	if err == nil && n != 0 {
		if dls.errorCount != 0 {
			fs.Infof(dls.src, "vfs cache: downloader: resetting error count to 0")
			dls.errorCount = 0
			dls.lastErr = nil
		}
		return
	}
	if err != nil {
		//if err != syscall.ENOSPC {
		dls.errorCount++
		//}
		dls.lastErr = err
		fs.Infof(dls.src, "vfs cache: downloader: error count now %d: %v", dls.errorCount, err)
	}
}

// _contentLost fails the waiters for the byte at offset. The error says nothing
// about other parts of the file, so it does not count for their waiters.
//
// call with lock held
func (dls *Downloaders) _contentLost(offset int64, err error) {
	if !dls.lostLogged {
		dls.lostLogged = true
		fs.Errorf(dls.src, "vfs cache: %v", err)
	}
	dls.waiters = slices.DeleteFunc(dls.waiters, func(w waiter) bool {
		lost := w.r.Pos <= offset && offset < w.r.End()
		if lost {
			w.errChan <- err
		}
		return lost
	})
}

// logError logs err, but only for debugging if the content of the file is lost:
// _contentLost has logged that, and each read of the file fails with it. Nor is
// it an error that a download ends because we stop.
func (dls *Downloaders) logError(what string, err error) {
	if errors.Is(err, fs.ErrorContentLost) || dls.ctx.Err() != nil && onlyCancelled(err) {
		fs.Debugf(dls.src, "vfs cache: %s: %v", what, err)
	} else {
		fs.Errorf(dls.src, "vfs cache: %s: %v", what, err)
	}
}

// countErrorsFor ignores a late failure from a downloader that was already
// removed by Close or by a fresh Download, so it cannot poison that work.
func (dls *Downloaders) countErrorsFor(dl *downloader, n int64, err error) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	if errors.Is(err, fs.ErrorContentLost) {
		_, offset := dl.getRange()
		dls._contentLost(offset, err) // is true for each downloader
		return
	}
	for _, active := range dls.dls {
		if active == dl {
			dls._countErrors(n, err)
			return
		}
	}
}

// Make a new downloader, starting it to download r
//
// call with lock held
func (dls *Downloaders) _newDownloader(r ranges.Range, read int64) (dl *downloader, err error) {
	// defer log.Trace(dls.src, "r=%v", r)("err=%v", &err)

	dl = &downloader{
		kick:      make(chan struct{}, 1),
		quit:      make(chan struct{}),
		dls:       dls,
		feeds:     feeds{bad: true},
		start:     r.Pos,
		offset:    r.Pos,
		maxOffset: r.End(),
		started:   time.Now(),
		wanted:    time.Now(),
		read:      read,
	}

	err = dl.open(dl.offset)
	if err != nil {
		_ = dl.close(err)
		return nil, fmt.Errorf("failed to open downloader: %w", err)
	}

	dls.dls = append(dls.dls, dl)

	dl.wg.Go(func() {
		n, err := dl.download()
		dl.feeds.end()
		if dl.ctx.Err() != nil && dl.dls.ctx.Err() == nil {
			n, err = 0, nil // we gave up, the source did not fail
		}
		dl.dls.countErrorsFor(dl, n, err) // only finds dl until it is closed
		_ = dl.close(err)
		if err != nil {
			dl.dls.logError("failed to download", err)
		}
		err = dl.dls.kickWaiters()
		if err != nil {
			dl.dls.logError("failed to kick waiters", err)
		}
	})

	return dl, nil
}

// _removeClosed() removes any downloaders which are closed.
//
// Call with the mutex held
func (dls *Downloaders) _removeClosed() {
	newDownloaders := dls.dls[:0]
	for _, dl := range dls.dls {
		if !dl.closed() {
			newDownloaders = append(newDownloaders, dl)
		}
	}
	dls.dls = newDownloaders
}

// Close all running downloaders and return any unfulfilled waiters
// with inErr, or with ErrClosed if it is nil: their range is a hole.
func (dls *Downloaders) Close(inErr error) (err error) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	dls.closing = true
	if dls.retryTimer != nil {
		dls.retryTimer.Stop()
		dls.retryTimer = nil
	}
	dls.retryReady = false
	dls._removeClosed()
	defer time.AfterFunc(closeTimeout, dls.cancel).Stop()
	for _, dl := range dls.dls {
		dls.mu.Unlock()
		closeErr := dl.stopAndClose(inErr)
		dls.mu.Lock()
		if closeErr != nil && err == nil {
			err = closeErr
		}
	}
	dls.cancel()
	// dls may have entered the periodical (every 5 seconds) kickWaiters() call
	// unlock the mutex to allow it to finish so that we can get its dls.wg.Done()
	dls.mu.Unlock()
	dls.wg.Wait()
	dls.mu.Lock()
	dls.dls = nil
	dls._dispatchWaiters()
	if inErr == nil {
		inErr = ErrClosed
	}
	dls._closeWaiters(inErr)
	return err
}

// Download the range passed in returning when it has been downloaded
// with an error from the downloading go routine.
func (dls *Downloaders) Download(r ranges.Range) (err error) {
	// defer log.Trace(dls.src, "r=%+v", r)("err=%v", &err)

	dls.mu.Lock()
	if dls.closing {
		dls.mu.Unlock()
		return ErrClosed
	}
	if err := dls.ctx.Err(); err != nil {
		dls._resetErrorsLocked()
		dls.mu.Unlock()
		return err
	}
	dls._removeClosed()
	if len(dls.waiters) == 0 && len(dls.dls) == 0 {
		dls._resetErrorsLocked()
	}

	errChan := make(chan error, 1)
	waiter := waiter{
		r:       r,
		errChan: errChan,
		since:   time.Now(),
	}

	err = dls._ensureDownloader(r)
	if err != nil {
		dls.mu.Unlock()
		return err
	}

	dls.waiters = append(dls.waiters, waiter)
	dls._dispatchWaiters() // the range may have arrived meanwhile
	dls.mu.Unlock()
	err = <-errChan
	if waited := time.Since(waiter.since); err == nil && waited >= slowRead {
		dls.logSlow(r.Pos, waited)
	}
	if stall, ok := err.(*stallError); ok {
		return stall.wait(dls)
	}
	return err
}

// logSlow names a read that made a player stand still. Those which fail are
// logged as errors.
func (dls *Downloaders) logSlow(pos int64, waited time.Duration) {
	dls.mu.Lock()
	quiet := time.Since(dls.slowLogged) < slowReadEvery
	if !quiet {
		dls.slowLogged = time.Now()
	}
	dls.mu.Unlock()
	if quiet {
		return
	}
	cause := ""
	if last := dls.sourceErr.Load(); last != nil && time.Since(last.at) < waited {
		cause = fmt.Sprintf(", last error: %v", last.err)
	}
	fs.Logf(dls.src, "vfs cache: a read at %v waited %v for the source%s", fs.SizeSuffix(pos), waited.Round(time.Second/10), cause)
}

// close any waiters with the error passed in
//
// call with lock held
func (dls *Downloaders) _closeWaiters(err error) {
	for _, waiter := range dls.waiters {
		waiter.errChan <- err
	}
	dls.waiters = nil
}

// readAhead returns how much to read after r.
//
// It grows with the cached bytes that reach up to r without a hole, so that a
// short look into a file, as of a media scanner, does not download the whole
// --vfs-read-ahead. They outlive a downloader, so a pause changes nothing.
func (dls *Downloaders) readAhead(r ranges.Range) int64 {
	least, streams := int64(0), int64(0)
	if dls.parallel() {
		streams = int64(dls.opt.ChunkStreams) * int64(dls.opt.ChunkSize)
		least = max(int64(fs.GetConfig(dls.ctx).BufferSize), streams)
	}
	// Once more, as streams which wait for the reader are too late
	most := least + streams + max(int64(dls.opt.ReadAhead), 0)
	return min(most, max(least, readAheadFactor*(r.End()-dls.item.RunStart(r.Pos))))
}

// parallel reports whether the source is read with several streams. They buffer
// in memory, so --buffer-size counts as read ahead instead of a buffer of its
// own, which would go on reading after the wanted range.
func (dls *Downloaders) parallel() bool {
	return dls.opt.ChunkStreams > 1
}

// ensure a downloader is running for the range if required.  If one isn't found
// then it starts it.
//
// call with lock held
func (dls *Downloaders) _ensureDownloader(r ranges.Range) (err error) {
	// defer log.Trace(dls.src, "r=%v", r)("err=%v", &err)

	// The window includes potentially unread data in the buffer
	window := int64(fs.GetConfig(dls.ctx).BufferSize)

	read := r.End()
	// Increase the read range by the read ahead if set
	r.Size += dls.readAhead(r)

	// We may be reopening a downloader after a failure here or
	// doing a tentative prefetch so check to see that we haven't
	// read some stuff already.
	//
	// Clip r to stuff which needs downloading
	r = dls.item.FindMissing(r)

	// If the range is entirely present then we only need to start a
	// downloader if the window isn't full.
	startNew := true
	if r.IsEmpty() {
		// Make a new range which includes the window
		rWindow := r
		rWindow.Size += window

		// Clip rWindow to stuff which needs downloading
		rWindowClipped := dls.item.FindMissing(rWindow)

		// If rWindowClipped is empty then don't start a new downloader
		// if there isn't an existing one as there is no data within the
		// window which needs downloading. We do want to kick an
		// existing one though to stop it timing out.
		if rWindowClipped.IsEmpty() {
			// Don't start any more downloaders
			startNew = false
			// Start downloading at the start of the unread window
			// This likely has been downloaded already but it will
			// kick the downloader
			r.Pos = rWindow.End()
		} else {
			// Start downloading at the start of the unread window
			r.Pos = rWindowClipped.Pos
		}
		// But don't write anything for the moment
		r.Size = 0
	}

	// If buffer size is less than minWindow then make it that
	if window < minWindow {
		window = minWindow
	}

	var dl *downloader
	// Look through downloaders to find one in range
	// If there isn't one then start a new one
	dls._removeClosed()
	for _, dl = range dls.dls {
		start, offset := dl.getRange()

		// The downloader's offset to offset+window is the gap
		// in which we would like to reuse this
		// downloader. The downloader will never reach before
		// start and offset+windows is too far away - we'd
		// rather start another downloader.
		// fs.Debugf(nil, "r=%v start=%d, offset=%d, found=%v", r, start, offset, r.Pos >= start && r.Pos < offset+window)
		if r.Pos >= start && r.Pos < offset+window {
			// Found downloader which will soon have our data
			dl.setRange(r, read)
			return nil
		}
	}
	if !startNew {
		return nil
	}
	// Size can be 0 here if file shrinks - no need to download
	if r.Size == 0 {
		return nil
	}
	// Downloader not found so start a new one
	_, err = dls._newDownloader(r, read)
	if err != nil {
		dls._countErrors(0, err)
		return fmt.Errorf("failed to start downloader: %w", err)
	}
	return err
}

// EnsureDownloader makes sure a downloader is running for the range
// passed in.  If one isn't found then it starts it.
//
// It does not wait for the range to be downloaded
func (dls *Downloaders) EnsureDownloader(r ranges.Range) (err error) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	if dls.closing {
		return ErrClosed
	}
	if err := dls.ctx.Err(); err != nil {
		dls._resetErrorsLocked()
		return err
	}
	dls._removeClosed()
	if len(dls.waiters) == 0 && len(dls.dls) == 0 {
		dls._resetErrorsLocked()
	}
	return dls._ensureDownloader(r)
}

// _dispatchWaiters() sends any waiters which have completed back to
// their callers.
//
// Call with the mutex held
func (dls *Downloaders) _dispatchWaiters() {
	if len(dls.waiters) == 0 {
		return
	}

	newWaiters := dls.waiters[:0]
	for _, waiter := range dls.waiters {
		// Clip the size against the actual size in case it has shrunk
		r := waiter.r
		r.Clip(dls.src.Size())
		// Wake the waiter if its data has arrived, or if there is nothing
		// left to download for it. _ensureDownloader starts a downloader
		// only when FindMissing is non empty, so a waiter with nothing
		// missing would otherwise never be woken by anything.
		if dls.item.HasRange(r) || dls.item.FindMissing(waiter.r).IsEmpty() {
			waiter.errChan <- nil
		} else {
			newWaiters = append(newWaiters, waiter)
		}
	}
	dls.waiters = newWaiters
}

func isPermanentDownloadError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, fs.ErrorObjectNotFound) ||
		errors.Is(err, fs.ErrorContentLost) ||
		errors.Is(err, fs.ErrorPermissionDenied) ||
		errors.Is(err, fs.ErrorDirNotFound) ||
		errors.Is(err, fs.ErrorIsFile) ||
		errors.Is(err, fs.ErrorNotAFile) ||
		fserrors.IsFatalError(err)
}

func (dls *Downloaders) _scheduleRetryLocked() {
	if dls.retryTimer != nil || dls.closing || dls.ctx.Err() != nil {
		return
	}
	delay := retryBaseDelay
	for i := 1; i < dls.errorCount && delay < retryMaxDelay; i++ {
		delay *= 2
	}
	if delay > retryMaxDelay {
		delay = retryMaxDelay
	}
	dls.retryTimer = time.AfterFunc(delay, func() {
		dls.mu.Lock()
		if dls.closing || dls.ctx.Err() != nil {
			dls.retryTimer = nil
			dls.mu.Unlock()
			return
		}
		dls.retryTimer = nil
		dls.retryReady = true
		dls.mu.Unlock()
		if err := dls.kickWaiters(); err != nil {
			dls.logError("retry kick waiters failed", err)
		}
	})
}

// Stop retry state and clear the accumulated error after waiters have been
// failed. Otherwise a stale permanent error would fail fresh downloads.
//
// Call with the mutex held
func (dls *Downloaders) _resetErrorsLocked() {
	if dls.retryTimer != nil {
		dls.retryTimer.Stop()
		dls.retryTimer = nil
	}
	dls.retryReady = false
	dls.errorCount = 0
	dls.lastErr = nil
}

// _terminalErrorLocked returns the error which must terminate waiters, if any.
//
// Call with the mutex held.
func (dls *Downloaders) _terminalErrorLocked() error {
	lastErr := dls.lastErr
	if lastErr == nil {
		return nil
	}
	if isPermanentDownloadError(lastErr) {
		dls.logError("permanent download error", lastErr)
		dls._closeWaiters(lastErr)
		dls._resetErrorsLocked()
		return lastErr
	}
	if fserrors.IsErrNoSpace(lastErr) {
		fs.Errorf(dls.src, "vfs cache: cache is out of space %d/%d: last error: %v", dls.errorCount, dls.opt.DownloaderMaxErrors, lastErr)
		dls._closeWaiters(lastErr)
		dls._resetErrorsLocked()
		return lastErr
	}
	if dls.errorCount > dls.opt.DownloaderMaxErrors {
		fs.Errorf(dls.src, "vfs cache: too many errors %d/%d: last error: %v", dls.errorCount, dls.opt.DownloaderMaxErrors, lastErr)
		dls._closeWaiters(lastErr)
		dls._resetErrorsLocked()
		return lastErr
	}
	return nil
}

// Send any waiters which have completed back to their callers and make sure
// there is a downloader appropriate for each waiter
func (dls *Downloaders) kickWaiters() (err error) {
	defer vfscommon.RecoverPanic(dls.src, &err)
	dls.mu.Lock()
	defer dls.mu.Unlock()

	if dls.closing {
		return nil
	}

	dls._dispatchWaiters()

	if len(dls.waiters) == 0 {
		dls._failStalled() // so that the next reader does not join a dead one
		dls._resetErrorsLocked()
		return nil
	}
	if ctxErr := dls.ctx.Err(); ctxErr != nil {
		dls._closeWaiters(ctxErr)
		dls._resetErrorsLocked()
		return ctxErr
	}
	if terminal := dls._terminalErrorLocked(); terminal != nil {
		return terminal
	}
	dls._failStalled()
	dls._removeClosed()
	if len(dls.waiters) == 0 {
		dls._resetErrorsLocked()
		return nil
	}
	if dls.errorCount > 0 && !dls.retryReady {
		dls._scheduleRetryLocked()
		return nil
	}
	dls.retryReady = false

	// Make sure each waiter has a downloader
	// This is an O(waiters*Downloaders) algorithm
	// However the number of waiters and the number of downloaders
	// are both expected to be small.
	ensureFailed := false
	for _, waiter := range dls.waiters {
		err = dls._ensureDownloader(waiter.r)
		if err != nil {
			ensureFailed = true
			// Failures here will be retried by background kicker
			dls.logError("restart download failed", err)
		}
	}
	for _, dl := range dls.dls {
		dl.makeRoom()
	}
	if terminal := dls._terminalErrorLocked(); terminal != nil {
		return terminal
	}
	if ensureFailed {
		dls._scheduleRetryLocked()
	}

	return nil
}

// Write writes len(p) bytes from p to the underlying data stream. It
// returns the number of bytes written from p (0 <= n <= len(p)) and
// any error encountered that caused the write to stop early. Write
// must return a non-nil error if it returns n < len(p). Write must
// not modify the slice data, even temporarily.
//
// Implementations must not retain p.
func (dl *downloader) Write(p []byte) (n int, err error) {
	// Several streams ask for more with the next read, so wait before it. A
	// buffer has read on already, there p waits with it.
	parallel := dl.dls.parallel()
	if !parallel {
		dl.waitForReader()
	}
	n, err = dl.write(p)
	if parallel && err == nil {
		dl.waitForReader()
	}
	dl.mu.Lock()
	defer dl.mu.Unlock()

	// If running without a async buffer then stop now as
	// StopBuffering has no effect if the Account wasn't buffered
	// so we need to stop manually now rather than wait for the
	// AsyncReader to stop.
	if dl.stop && !dl.in.HasBuffer() {
		err = asyncreader.ErrorStreamAbandoned
	}
	return n, err
}

// waitForReader waits if we have reached wantedEnd until
// - we are quitting
// - we get kicked
// - timeout happens
func (dl *downloader) waitForReader() {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	for dl.offset >= dl.wantedEnd() && dl.offset < dl.dls.src.Size() {
		var timeout = time.NewTimer(time.Duration(dl.dls.opt.DownloaderIdleTime))
		dl.mu.Unlock()
		select {
		case <-dl.quit:
			dl.mu.Lock()
			timeout.Stop()
			return
		case <-dl.kick:
			dl.mu.Lock()
			timeout.Stop()
		case <-timeout.C:
			// stop any future reading
			dl.mu.Lock()
			if !dl.stop {
				fs.Debugf(dl.dls.src, "vfs cache: stopping download thread as it timed out")
				dl._stop()
			}
			return
		}
	}
}

// wantedEnd returns maxOffset, or the end of what the streams have asked for
// already, which would be thrown away and asked for again.
//
// Call with the mutex held
func (dl *downloader) wantedEnd() int64 {
	if dl.ahead == nil {
		return dl.maxOffset
	}
	return max(dl.maxOffset, dl.ahead.Asked())
}

// write writes p to the item and wakes those who wait for it.
func (dl *downloader) write(p []byte) (n int, err error) {
	// defer log.Trace(dl.dls.src, "p_len=%d", len(p))("n=%d, err=%v", &n, &err)

	// Kick the waiters on exit if some characters received
	//
	// Only logs kickWaiters failures rather than returning them as this
	// Write's own error: kickWaiters can return the downloaders' stale
	// accumulated lastErr, which would otherwise fail this write (even
	// when it succeeded) and get wrapped again by download(), growing
	// unboundedly on every subsequent call while lastErr stays set.
	defer func() {
		if n <= 0 {
			return
		}
		if waitErr := dl.dls.kickWaiters(); waitErr != nil {
			dl.dls.logError("download write: failed to kick waiters", waitErr)
		}
	}()

	dl.mu.Lock()
	offset := dl.offset
	dl.mu.Unlock()
	// Without the lock, as readers need it for the parts that are cached, too.
	n, skipped, err := dl.dls.item.WriteAtNoOverwrite(p, offset)
	dl.mu.Lock()
	defer dl.mu.Unlock()
	if err != nil {
		dl.writeErr = err
	}
	if skipped == n {
		dl.skipped += int64(skipped)
	} else {
		dl.skipped = 0
	}
	dl.offset += int64(n)
	dl.feeds.written(dl.offset)

	// Kill this downloader if skipped too many bytes
	if !dl.stop && dl.skipped > maxSkipBytes {
		fs.Debugf(dl.dls.src, "vfs cache: stopping download thread as it has skipped %d bytes", dl.skipped)
		dl._stop()
	}
	return n, err
}

// open the file from offset
//
// should be called on a fresh downloader
func (dl *downloader) open(offset int64) (err error) {
	// defer log.Trace(dl.dls.src, "offset=%d", offset)("err=%v", &err)
	dl.tr = accounting.Stats(dl.dls.ctx).NewTransfer(dl.dls.src, nil)

	size := dl.dls.src.Size()
	if size < 0 {
		// FIXME should just completely download these
		return errors.New("can't open unknown sized file")
	}

	// FIXME hashType needs to ignore when --no-checksum is set too? Which is a VFS flag.
	// var rangeOption *fs.RangeOption
	// if offset > 0 {
	// 	rangeOption = &fs.RangeOption{Start: offset, End: size - 1}
	// }
	// in0, err := operations.NewReOpen(dl.dls.ctx, dl.dls.src, ci.LowLevelRetries, dl.dls.item.c.hashOption, rangeOption)

	dl.ctx, dl.cancel = context.WithCancel(dl.dls.ctx)
	in0 := chunkedreader.New(dl.ctx, &fedObject{Object: dl.dls.src, dl: dl}, int64(dl.dls.opt.ChunkSize), int64(dl.dls.opt.ChunkSizeLimit), dl.dls.opt.ChunkStreams)
	_, err = in0.Seek(offset, 0)
	if err != nil {
		dl.cancel()
		return fmt.Errorf("vfs reader: failed to open source file: %w", err)
	}
	src := io.ReadCloser(in0)
	if dl.dls.parallel() {
		src = watched{ReadCloser: in0, fds: &dl.feeds}
	}
	dl.in = dl.tr.Account(dl.dls.ctx, src) // account the transfer
	if ahead, ok := in0.(aheadLimiter); ok {
		dl.ahead = ahead
		ahead.Limit(dl.maxOffset)
	}
	if !dl.dls.parallel() {
		dl.in.WithBuffer()
	}

	dl.offset = offset

	// FIXME set mod time
	// FIXME check checksums

	return nil
}

// close the downloader
func (dl *downloader) close(inErr error) (err error) {
	// defer log.Trace(dl.dls.src, "inErr=%v", err)("err=%v", &err)
	defer vfscommon.RecoverPanic(dl.dls.src, &err)
	checkErr := func(e error) {
		if e == nil || errors.Is(err, asyncreader.ErrorStreamAbandoned) {
			return
		}
		err = e
	}
	dl.mu.Lock()
	defer dl.mu.Unlock()
	// Mark closed and detach the reader and transfer before closing them:
	// closing the reader runs backend code, and if that panics the recover
	// above must not leave the downloader locked or looking still open.
	dl._closed = true
	in, tr := dl.in, dl.tr
	dl.in, dl.tr = nil, nil
	if in != nil {
		dl.cancel()
		checkErr(in.Close())
	}
	if tr != nil {
		tr.Done(dl.dls.ctx, inErr)
	}
	return err
}

// closed returns true if the downloader has been closed already
func (dl *downloader) closed() bool {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl._closed
}

// stop the downloader if running
//
// Call with the mutex held. It is released while the source ends.
func (dl *downloader) _stop() {
	// defer log.Trace(dl.dls.src, "")("")

	// exit if have already called _stop
	if dl.stop {
		return
	}
	dl.stop = true

	// Signal quit now to unblock the downloader
	close(dl.quit)

	// stop the downloader by stopping the async reader buffering
	// any more input. This causes all the stuff in the async
	// buffer (which can be many MiB) to be written to the disk
	// before exiting.
	if in := dl.in; in != nil {
		// This waits for the source, which may hang, while closed and
		// getRange need the mutex, so the cached part would hang too.
		dl.mu.Unlock()
		defer time.AfterFunc(closeTimeout, dl.cancel).Stop()
		in.StopBuffering()
		dl.mu.Lock()
	}
}

// stop the downloader if running then close it with the error passed in
func (dl *downloader) stopAndClose(inErr error) (err error) {
	// Stop the downloader by closing its input
	dl.mu.Lock()
	dl._stop()
	dl.mu.Unlock()
	// wait for downloader to finish...
	// do this without mutex as asyncreader
	// calls back into Write() which needs the lock
	dl.wg.Wait()
	return dl.close(inErr)
}

// Start downloading to the local file starting at offset until maxOffset.
func (dl *downloader) download() (n int64, err error) {
	defer vfscommon.RecoverPanic(dl.dls.src, &err)
	// defer log.Trace(dl.dls.src, "")("err=%v", &err)
	n, err = dl.in.WriteTo(dl)
	if err != nil && !errors.Is(err, asyncreader.ErrorStreamAbandoned) {
		dl.mu.Lock()
		writeErr := dl.writeErr
		dl.mu.Unlock()
		if writeErr != nil {
			return n, fmt.Errorf("vfs reader: failed to write to cache file: %w", err)
		}
		return n, fmt.Errorf("vfs reader: failed to read source: %w", err)
	}

	return n, nil
}

// setRange makes sure the downloader is downloading the range passed in
func (dl *downloader) setRange(r ranges.Range, read int64) {
	// defer log.Trace(dl.dls.src, "r=%v", r)("")
	dl.mu.Lock()
	dl.wanted, dl.read = time.Now(), read
	dl.again, dl.paused = dl.again || dl.paused, false
	maxOffset := r.End()
	if maxOffset > dl.maxOffset {
		dl.maxOffset = maxOffset
		if dl.ahead != nil {
			dl.ahead.Limit(maxOffset)
		}
	}
	dl.mu.Unlock()
	// fs.Debugf(dl.dls.src, "kicking downloader with maxOffset %d", maxOffset)
	select {
	case dl.kick <- struct{}{}:
	default:
	}
}

// makeRoom ends the read ahead if nobody reads here any more, as after a jump:
// on a full line it takes its share from a reader who waits.
func (dl *downloader) makeRoom() {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	after := makeRoomAfter
	if half := int64(dl.dls.opt.ReadAhead) / 2; half > 0 && dl.offset-dl.read >= half {
		after = makeRoomFullAfter
	}
	if time.Since(dl.wanted) >= after {
		dl._endReadAhead(0)
	}
}

// Pause ends the read ahead, as nobody has had the file open since closed. A place
// that was read from again after a pause keeps it: the NFS server, for one, opens
// the file for each read.
//
// Call it without the lock of the item, which a running write needs.
func (dls *Downloaders) Pause(closed time.Time) {
	dls.mu.Lock()
	defer dls.mu.Unlock()
	for _, dl := range dls.dls {
		dl.mu.Lock()
		if !dl.wanted.After(closed) && !dl.again { // else a reader is back already
			dl.paused = true
			waited := int64(0) // else nothing wakes dl for a read that waits already
			for _, w := range dls.waiters {
				if w.r.Pos < dl.maxOffset {
					waited = max(waited, w.r.End())
				}
			}
			dl._endReadAhead(waited)
		}
		dl.mu.Unlock()
	}
}

// _endReadAhead asks for nothing more after least. What the streams have asked
// for already is kept, and the next read here goes on.
//
// Call with the mutex held
func (dl *downloader) _endReadAhead(least int64) {
	end := max(dl.offset, least)
	if dl.ahead != nil {
		end = max(end, dl.ahead.Asked())
		dl.ahead.Limit(end)
	}
	dl.maxOffset = min(dl.maxOffset, end)
}

// get the current range this downloader is working on
func (dl *downloader) getRange() (start, offset int64) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return dl.start, dl.offset
}
