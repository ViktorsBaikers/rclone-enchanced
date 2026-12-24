package downloaders

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// If the connection dies inside a block, that is silence and no wait for the
// disk. The bytes which have arrived are handed out at once all the same, up to
// the last whole 64 KiB of a block and all of a range.
func TestSilentConnectionInABlock(t *testing.T) {
	const from = 4*mib - 300000 // the first range is shorter than a block
	for name, test := range map[string]struct {
		dies   int64 // the range whose connection dies
		after  int64
		here   ranges.Range // has arrived
		wanted ranges.Range // has not all, empty if there is no such thing
	}{
		"before the end of a block":       {4 * mib, mib - 1000, ranges.Range{Pos: from, Size: 1200000}, ranges.Range{Pos: from, Size: 300000 + mib}},
		"after all bytes, without an end": {from, 300000, ranges.Range{Pos: from, Size: 300000}, ranges.Range{}},
	} {
		t.Run(name, func(t *testing.T) {
			_ = pool.Global()
			synctest.Test(t, func(t *testing.T) {
				_, dls := newScripted(t, 64*mib, 4, func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
					if start == test.dies {
						in = io.MultiReader(io.LimitReader(in, test.after), silence(ctx))
					}
					return io.NopCloser(in), nil
				})
				defer func() { require.NoError(t, dls.Close(nil)) }()
				began := time.Now()
				require.NoError(t, waitFor(t, download(dls, test.here), 24*time.Hour, "read"))
				assert.Zero(t, time.Since(began), "bytes which have arrived")
				if test.wanted.IsEmpty() {
					return
				}
				require.Error(t, waitFor(t, download(dls, test.wanted), 24*time.Hour, "read"))
				assert.LessOrEqual(t, time.Since(began), stallLimit+backgroundKickerInterval)
			})
		})
	}
}

// Nor is less than a block a silent source, if all of it is here and waits for
// --bwlimit or the disk.
func TestSlowWriteOfTheLastBlockIsNoStall(t *testing.T) {
	_ = pool.Global()
	for _, streams := range []int{0, 4} {
		t.Run(fmt.Sprintf("%d streams", streams), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				accounting.TokenBucket.SetBwLimit(fs.BwPair{Tx: 4 * 1024, Rx: 4 * 1024})
				defer accounting.TokenBucket.SetBwLimit(fs.BwPair{Tx: -1, Rx: -1})
				const size = 1900 * 1024 // the rest waits for the first block
				_, dls := newScripted(t, size, streams, func(_ context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
					return io.NopCloser(in), nil
				})
				defer func() { require.NoError(t, dls.Close(nil)) }()
				require.NoError(t, waitFor(t, download(dls, ranges.Range{Pos: 0, Size: size}), time.Hour, "read"))
			})
		})
	}
}

// A downloader has nothing to write before its first read and after a failed one,
// so a source which refuses again and again does not start the minute anew.
func TestFailedReadIsNoWaitForTheDisk(t *testing.T) {
	fds := &feeds{bad: true}
	assert.Zero(t, fds.arrived(0, true), "before the first read")
	boom := errors.New("boom")
	for _, read := range []struct {
		n   int
		err error
	}{{1, nil}, {0, boom}, {1, boom}, {0, io.EOF}, {1, io.EOF}} {
		w := watched{ReadCloser: io.NopCloser(readerFunc(func([]byte) (int, error) { return read.n, read.err })), fds: fds}
		_, _ = w.Read(make([]byte, 1))
		assert.Equal(t, read.n == 0, fds.arrived(0, true).IsZero(), "after %d bytes and %v", read.n, read.err)
	}

	synctest.Test(t, func(t *testing.T) {
		_, dls := newScripted(t, 8*mib, 4, func(ctx context.Context, _ int64, _ io.Reader) (io.ReadCloser, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		dls.mu.Lock()
		dl, err := dls._newDownloader(ranges.Range{Pos: 0, Size: 1}, 1)
		require.NoError(t, err)
		assert.Zero(t, dl.feeds.arrived(0, true), "a new downloader")
		dls.mu.Unlock()
		require.NoError(t, dls.Close(nil))
	})
}

// Wherever connections die, each read ends.
func TestEachReadEnds(t *testing.T) {
	_ = pool.Global()
	for _, streams := range []int{0, 4} {
		for seed := range int64(10) {
			t.Run(fmt.Sprintf("%d streams/%d", streams, seed), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opens := rand.New(rand.NewSource(seed)) // used by one Open at a time
					turn := make(chan struct{}, 1)
					_, dls := newScripted(t, 64*mib, streams, func(ctx context.Context, _ int64, in io.Reader) (io.ReadCloser, error) {
						turn <- struct{}{}
						dies, after := opens.Intn(3) == 0, opens.Int63n(5)*mib
						if opens.Intn(2) == 0 {
							after += opens.Int63n(mib)
						} else {
							after = max(0, after-opens.Int63n(40000))
						}
						<-turn
						if dies {
							in = io.MultiReader(io.LimitReader(in, after), silence(ctx))
						}
						return io.NopCloser(in), nil
					})
					defer func() { require.NoError(t, dls.Close(nil)) }()
					dls.opt.ReadAhead = 16 * mib
					done := make(chan struct{})
					for reader := range int64(3) {
						go func() {
							defer func() { done <- struct{}{} }()
							rnd := rand.New(rand.NewSource(seed<<8 + reader))
							pos := rnd.Int63n(48 * mib)
							for range 8 {
								size := 1 + rnd.Int63n(2*mib)
								_ = dls.Download(ranges.Range{Pos: pos, Size: size})
								pos += size
								time.Sleep(time.Duration(rnd.Int63n(int64(8 * time.Second))))
							}
						}()
					}
					for range 3 {
						waitFor(t, done, 5*time.Hour, "reads")
					}
				})
			})
		}
	}
}
