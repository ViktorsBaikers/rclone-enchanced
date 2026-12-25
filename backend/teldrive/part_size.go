package teldrive

import (
	"sync"
	"time"

	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
)

const (
	// minSplitSize is the smallest part that a file is split into to keep all
	// streams busy. A bot sends one in 8 s: Telegram allows it about 20 messages
	// a minute in one channel.
	minSplitSize = int64(128 * fs.Mebi)

	// partSlotsIdle is how long an upload that sends nothing holds its slots.
	partSlotsIdle = time.Minute
)

// partSizeFor returns the part size, at most limit, for size bytes sent in
// slots streams.
func partSizeFor(size, limit int64, slots int) int64 {
	if size <= 0 || slots <= 1 {
		return limit
	}
	n := int64(slots)
	rounds := (size-1)/(limit*n) + 1
	part := (size-1)/(rounds*n) + 1
	part = max((part+tdhash.BlockSize-1)/tdhash.BlockSize*tdhash.BlockSize, minSplitSize)
	if part >= limit || longestStream(size, part, n) > longestStream(size, limit, n)/10*9 {
		return limit
	}
	return part
}

// longestStream returns the bytes of the stream that ends last.
func longestStream(size, part, slots int64) int64 {
	last := (size - 1) / part
	if last%slots == 0 {
		return size - last*part + last/slots*part
	}
	return (last/slots + 1) * part
}

// partSlots counts the streams of the running uploads of a remote. Each bot has
// its own limit: when every file of --transfers is split for all streams, they
// are not faster together, and Telegram refuses many more requests.
type partSlots struct {
	mu   sync.Mutex
	held map[*uploadAdmission]*heldSlots
	used map[string]struct{} // open sessions of files of a mount that this run of rclone sends to
}

type heldSlots struct {
	reserved, sending int
	last              time.Time
}

// hold returns the entry of the upload. The caller holds p.mu.
func (p *partSlots) hold(upload *uploadAdmission) *heldSlots {
	if p.held == nil {
		p.held = make(map[*uploadAdmission]*heldSlots)
	}
	held := p.held[upload]
	if held == nil {
		held = new(heldSlots)
		p.held[upload] = held
	}
	held.last = time.Now()
	return held
}

// reserve returns the part size of a new upload that can use slots streams, and
// holds those that it will use. It is made for the streams that the others leave
// free, or for an equal share of all if parts of the full size use less than that.
func (p *partSlots) reserve(upload *uploadAdmission, size, limit int64, slots int) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	free, running := slots, 1
	for other, held := range p.held {
		if held.sending == 0 && time.Since(held.last) > partSlotsIdle {
			delete(p.held, other) // it failed before its first part
		} else if other != upload {
			free -= max(held.reserved, held.sending)
			running++
		}
	}
	if share := slots / running; size > 0 && (size-1)/limit+1 < int64(share) {
		free = max(free, share)
	}
	part := partSizeFor(size, limit, free)
	parts := int64(slots)
	if size >= 0 {
		parts = min(parts, max(size-1, 0)/part+1)
	}
	p.hold(upload).reserved = int(parts)
	return part
}

// firstUse notes that this run of rclone sends to the session uploadID, and
// reports whether it has not done so before.
func (p *partSlots) firstUse(uploadID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.used == nil {
		p.used = make(map[string]struct{})
	}
	_, found := p.used[uploadID]
	p.used[uploadID] = struct{}{}
	return !found
}

// forget undoes firstUse when all parts of the session are stored.
func (p *partSlots) forget(uploadID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.used, uploadID)
}

// smallerPart returns a new part size for the session of info if an earlier run
// of rclone ended before one part of it was stored, or 0. A part that was cut off
// is sent again from its start, so parts that take longer than the time between
// two restarts would never let the file arrive.
func (p *partSlots) smallerPart(admission *uploadAdmission, info *uploadInfo) int64 {
	if admission.store == nil || !p.firstUse(info.uploadID) || info.completed || len(info.storedParts) > 0 {
		return 0
	}
	sent := min(info.chunkSize, info.expectedSize)
	part := max((sent/2+tdhash.BlockSize-1)/tdhash.BlockSize*tdhash.BlockSize, minSplitSize)
	if part >= sent {
		return 0
	}
	p.forget(info.uploadID) // it ends
	return part
}

// use counts a part that is sent until the returned function is called.
func (p *partSlots) use(upload *uploadAdmission) func() {
	p.mu.Lock()
	defer p.mu.Unlock()
	held := p.hold(upload)
	held.sending++
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		held.sending--
		held.last = time.Now()
	}
}

// release gives back the slots of an upload that sent its last part.
func (p *partSlots) release(upload *uploadAdmission) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.held, upload)
}
