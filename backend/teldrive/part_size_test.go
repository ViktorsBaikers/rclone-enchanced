package teldrive

import (
	"bytes"
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/backend/teldrive/api"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const mib = int64(fs.Mebi)

func TestPartSizeFor(t *testing.T) {
	for _, tc := range []struct {
		size, limit int64
		slots       int
		want        int64
	}{
		{-1, 512, 16, 512}, {0, 512, 16, 512}, // unknown, empty
		{100, 512, 16, 512}, {128, 512, 16, 512}, {140, 512, 16, 512}, // one part more would gain less than 10 %
		{300, 512, 16, 128}, {1024, 512, 16, 128}, {2048, 512, 16, 128}, {3072, 512, 16, 192},
		{5120, 512, 16, 320}, {7680, 512, 16, 512}, {8192, 512, 16, 512},
		{8192 + 16, 512, 16, 512}, // the last part alone takes less time than two rounds of smaller ones
		{8192 + 512, 512, 16, 272}, {20480, 512, 16, 432}, {40960, 512, 16, 512}, {1 << 20, 512, 16, 512},
		{2048, 512, 8, 256}, {2048, 512, 4, 512}, {2048, 512, 3, 352},
		{2048, 512, 1, 512}, {2048, 512, 0, 512}, {2048, 512, -5, 512},
		{2048, 64, 16, 64}, {2048, 1984, 16, 128}, {5120, 1984, 4, 1280},
	} {
		assert.Equal(t, tc.want*mib, partSizeFor(tc.size*mib, tc.limit*mib, tc.slots), "%+v", tc)
	}
	assert.Equal(t, 512*mib, partSizeFor(-1, 512*mib, 16))
	for _, limit := range []int64{64, 128, 144, 512, 1984} {
		for _, slots := range []int{1, 2, 3, 4, 8, 16, 48} {
			for size := int64(1); size < 3<<40; size = size*21/20 + 12345 {
				part, n := partSizeFor(size, limit*mib, slots), int64(slots)
				require.LessOrEqual(t, part, limit*mib)
				require.Zero(t, part%tdhash.BlockSize)
				if part == limit*mib {
					continue
				}
				require.GreaterOrEqual(t, part, minSplitSize)
				require.LessOrEqual(t, longestStream(size, part, n), longestStream(size, limit*mib, n)/10*9)
				require.Less(t, (size-1)/part, (size-1)/(limit*mib)+n, "at most one more part for each stream")
			}
		}
	}
}

func TestPartSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size, limit, slots = 2048 * mib, 512 * mib, 16
		p := new(partSlots)
		uploads := make([]*uploadAdmission, 6)
		for i := range uploads {
			uploads[i] = new(uploadAdmission)
		}
		assert.Equal(t, 128*mib, p.reserve(uploads[0], size, limit, slots))
		assert.Equal(t, 128*mib, p.reserve(uploads[0], size, limit, slots), "an upload does not count itself")
		// Three more at the same time get an equal share of the slots each.
		assert.Equal(t, 256*mib, p.reserve(uploads[1], size, limit, slots))
		assert.Equal(t, 416*mib, p.reserve(uploads[2], size, limit, slots))
		assert.Equal(t, limit, p.reserve(uploads[3], size, limit, slots))
		assert.Equal(t, limit, p.reserve(new(uploadAdmission), 5120*mib, limit, slots), "it uses more than its share already")
		clear(p.held)
		for _, held := range uploads[1:4] {
			p.reserve(held, size, limit, 4)
		}
		assert.Equal(t, limit, p.reserve(uploads[4], size, limit, slots), "the next one of --transfers 4 is sent as before")
		for _, other := range uploads[1:4] {
			p.release(other)
		}
		assert.Equal(t, 176*mib, p.reserve(uploads[5], size, limit, slots), "12 slots are free")

		sent := p.use(uploads[4])
		time.Sleep(2 * partSlotsIdle)
		assert.Equal(t, 176*mib, p.reserve(uploads[0], size, limit, slots), "a slow upload keeps its slots, one that failed does not")
		sent()
		assert.Len(t, p.held, 2)
	})
}

// partSizes returns the sizes in MiB of the parts of the last upload.
func (s *wrapServer) partSizes(t *testing.T) (sizes []int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	session := s.sessions[s.order[len(s.order)-1]]
	assert.Equal(t, "completed", session.State)
	for part := 1; part <= len(session.parts); part++ {
		sizes = append(sizes, int64(len(session.parts[part]))/mib)
	}
	return sizes
}

func TestUploadPartSizes(t *testing.T) {
	data := make([]byte, 320*mib)
	for i := range data {
		data[i] = byte(i >> 20)
	}
	remote := func(ctx context.Context, s *wrapServer, chunkSize int64, concurrency int) *Fs {
		s.preferred = true
		f := s.plain(ctx, "", false)
		f.opt.ChunkSize, f.opt.UploadConcurrency = fs.SizeSuffix(chunkSize*mib), concurrency
		return f
	}
	split := []int64{128, 128, 64}
	for _, tc := range []struct {
		name  string
		setup func(ci *fs.ConfigInfo, f *Fs)
		want  []int64
	}{
		{name: "plain", want: split},
		{name: "encrypted", setup: func(_ *fs.ConfigInfo, f *Fs) { f.opt.EncryptFiles = true }, want: split},
		{name: "guarded", setup: func(_ *fs.ConfigInfo, f *Fs) { f.opt.GuardedUpload = true }, want: split},
		{name: "one stream", setup: func(ci *fs.ConfigInfo, _ *Fs) { ci.MultiThreadStreams = 0 }, want: []int64{320}},
		{name: "concurrency 1", setup: func(_ *fs.ConfigInfo, f *Fs) { f.opt.UploadConcurrency = 1 }, want: []int64{320}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			ci := fs.GetConfig(ctx)
			ci.MultiThreadCutoff, ci.LowLevelRetries = 1, 1
			f := remote(ctx, s, 512, 4)
			if tc.setup != nil {
				tc.setup(ci, f)
			}
			_, err := operations.Copy(ctx, f, nil, "film", wrapSource(ctx, t, data))
			require.NoError(t, err)
			assert.Equal(t, tc.want, s.partSizes(t))
			assert.Empty(t, f.partSlots.held)
		})
	}
	t.Run("unknown size", func(t *testing.T) {
		ctx, s := wrapContext(t), newWrapServer(t)
		f := remote(ctx, s, 256, 2)
		_, err := operations.Rcat(ctx, f, "film", io.NopCloser(bytes.NewReader(data)), time.Unix(1000, 0), nil)
		require.NoError(t, err)
		assert.Equal(t, []int64{256, 64}, s.partSizes(t))
	})
	type options struct {
		chunkSize   int64
		concurrency int
	}
	for _, tc := range []struct {
		name          string
		first, second options
		want          []int64
	}{
		{"begun by an older rclone", options{256, 1}, options{512, 4}, []int64{256, 64}},
		{"other concurrency", options{512, 4}, options{512, 2}, split},
		{"smaller chunk size", options{512, 4}, options{64, 4}, split},
	} {
		t.Run("resume/"+tc.name, func(t *testing.T) {
			ctx, s := wrapContext(t), newWrapServer(t)
			ci := fs.GetConfig(ctx)
			ci.MultiThreadCutoff, ci.LowLevelRetries = 1, 1
			src := wrapSource(ctx, t, data)
			s.failPart = func(_, part int) bool { return part == len(tc.want) }
			_, err := operations.Copy(ctx, remote(ctx, s, tc.first.chunkSize, tc.first.concurrency), nil, "film", src)
			require.Error(t, err)
			s.failPart = nil

			ctx = wrapContext(t) // another process
			ci = fs.GetConfig(ctx)
			ci.MultiThreadCutoff, ci.LowLevelRetries = 1, 1
			_, err = operations.Copy(ctx, remote(ctx, s, tc.second.chunkSize, tc.second.concurrency), nil, "film", src)
			require.NoError(t, err)
			assert.Len(t, s.order, 1, "the session goes on")
			assert.Positive(t, s.resumed)
			assert.Equal(t, tc.want, s.partSizes(t))
		})
	}
}

// The journal of the mount keeps the part size that the first attempt asked
// for, so the create request is the same when it is sent again.
func TestJournalKeepsPartSize(t *testing.T) {
	ctx := b2CommandContext(t)
	x := newB2AdmissionFixture(t, ctx)
	source := b2AdmissionSource()
	for _, tc := range []struct {
		size int64
		ok   bool
	}{
		{int64(x.o.fs.opt.ChunkSize), true}, // as an older rclone wrote it
		{tdhash.BlockSize, true},
		{0, false}, {tdhash.BlockSize + 1, false}, {int64(x.o.fs.opt.ChunkSize) + tdhash.BlockSize, false},
	} {
		store := &b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: "f9f8e89b-154d-4246-a105-d78873d105e6"}}
		ctx := fs.WithUploadAdmissionStore(ctx, store)
		first, err := x.o.fs.selectUploadAdmission(ctx, "upload", source, "file.txt", "file.txt", [32]byte{})
		require.NoError(t, err)
		require.NoError(t, first.FreezeRequest(ctx, api.UploadCreateRequest{Name: "file.txt", Size: 4, ModTime: source.ModTime(ctx),
			MimeType: "text/plain", ConflictPolicy: "replace", PreferredPartSize: tc.size}))
		again, err := b2FreshAdmissionObject(x.o, "", "file.txt").fs.selectUploadAdmission(ctx, "upload", source, "file.txt", "file.txt", [32]byte{})
		if !tc.ok {
			require.ErrorIs(t, err, errAdmissionConflict, "%d", tc.size)
			continue
		}
		require.NoError(t, err, "%d", tc.size)
		assert.Equal(t, tc.size, again.snapshot().request.PreferredPartSize)
	}
}

// A mount that is restarted more often than one part takes gets smaller parts,
// or the file would never arrive.
func TestRestartBeforeFirstPart(t *testing.T) {
	data := make([]byte, 320*mib)
	for _, tc := range []struct {
		name    string
		chunk   int64
		stored  int // parts before the restart
		restart bool
		want    []int64
		orders  int
	}{
		{"nothing stored", 512, 0, true, []int64{160, 160}, 2},
		{"nothing of several parts stored", 256, 0, true, []int64{128, 128, 64}, 2},
		{"one part stored", 256, 1, true, []int64{256, 64}, 1},
		{"the smallest already", 128, 0, true, []int64{128, 128, 64}, 1},
		{"a mere retry", 512, 0, false, []int64{320}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, s := journalContext(t), newWrapServer(t)
			s.preferred = true
			ci := fs.GetConfig(ctx)
			ci.MultiThreadStreams, ci.LowLevelRetries = 0, 1
			src := wrapSource(ctx, t, data)
			start := func() *Fs {
				f := s.plain(ctx, "", false)
				f.opt.ChunkSize = fs.SizeSuffix(tc.chunk * mib)
				return f
			}
			f := start()
			s.failPart = func(_, part int) bool { return part > tc.stored }
			_, err := operations.Copy(ctx, f, nil, "film", src)
			require.Error(t, err)
			if tc.restart {
				f = start()
			}
			s.failPart = nil
			_, err = operations.Copy(ctx, f, nil, "film", src)
			require.NoError(t, err)
			assert.Equal(t, tc.want, s.partSizes(t))
			assert.Len(t, s.order, tc.orders)
			assert.Len(t, s.stored, 1)
			assert.Empty(t, f.partSlots.used)
		})
	}
}
