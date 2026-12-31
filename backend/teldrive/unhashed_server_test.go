package teldrive

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/object"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A server with uploads.hashing-enabled off gets the checksums from rclone, so
// each way to upload works and is checked as well as with the setting on.
func TestUnhashedServer(t *testing.T) {
	for name, newContext := range map[string]func(*testing.T) context.Context{"command": wrapContext, "mount": journalContext} {
		for _, streams := range []int{0, 4} {
			for _, unhashed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/streams=%d/unhashed=%t", name, streams, unhashed), func(t *testing.T) {
					ctx, s, c := newContext(t), newWrapServer(t), newChangedSource(t)
					ci := fs.GetConfig(ctx)
					ci.MultiThreadStreams, ci.MultiThreadCutoff = streams, 1
					s.unhashed = unhashed
					f := s.plain(ctx, "", false)
					require.NoError(t, c.upload(ctx, f))
					requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
					assert.NotContains(t, s.states(), "open")
					if unhashed {
						assert.Equal(t, []string{"aborted", "completed"}, s.states())
						assert.Equal(t, 4, s.sums)
					} else {
						assert.Equal(t, []string{"completed"}, s.states())
						assert.Zero(t, s.sums) // a server that calculates them costs no second read
					}
				})
			}
		}
	}
}

// The source of these uploads can be read only once.
func TestUnhashedServerStreams(t *testing.T) {
	data := newChangedSource(t).data
	for _, size := range []int64{-1, int64(len(data))} {
		for _, seekable := range []bool{false, true} {
			for _, setting := range []string{"on", "off", "switched off"} {
				t.Run(fmt.Sprintf("size=%d/seekable=%t/%s", size, seekable, setting), func(t *testing.T) {
					ctx, s := wrapContext(t), newWrapServer(t)
					f := s.plain(ctx, "", false)
					want := map[string][]byte{"film": data}
					put := func(name string) error {
						var in io.Reader = bytes.NewReader(data)
						if !seekable {
							in = io.MultiReader(in)
						}
						_, err := f.Put(ctx, in, object.NewStaticObjectInfo(name, time.Unix(1000, 0), size, true, nil, nil))
						return err
					}
					if setting == "switched off" {
						require.NoError(t, put("before"))
						want["before"] = data
					}
					s.unhashed = setting != "on"
					err := put("film")
					if setting == "switched off" && size >= 0 && !seekable { // the caller has to read the source again
						require.ErrorIs(t, err, errPartUnchecked)
						assert.True(t, fserrors.IsRetryError(err))
						err = put("film")
					}
					require.NoError(t, err)
					requireWrapped(ctx, t, f, want)
					assert.NotContains(t, s.states(), "open")
				})
			}
		}
	}
}

// A server that ignores the checksums of the client cannot be used. This ends
// the command, and no upload stays open.
func TestUnhashedServerWithoutPartChecksums(t *testing.T) {
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
	s.unhashed, s.deafSums = true, true
	err := c.upload(ctx, s.plain(ctx, "", false))
	require.ErrorIs(t, err, errPartUnchecked)
	assert.True(t, fserrors.IsFatalError(err))
	assert.Equal(t, []string{"aborted", "aborted"}, s.states())
}

// An open upload with parts without checksums, left by an earlier rclone, does
// not block its file.
func TestUncheckedPartsAreSentAgain(t *testing.T) {
	for name, newContext := range map[string]func(*testing.T) context.Context{"command": wrapContext, "mount": journalContext} {
		for _, another := range []bool{false, true} {
			for _, streams := range []int{0, 4} {
				t.Run(fmt.Sprintf("%s/another=%t/streams=%d", name, another, streams), func(t *testing.T) {
					ctx, s, c := newContext(t), newWrapServer(t), newChangedSource(t)
					f := s.plain(ctx, "", false)
					c.interrupted(ctx, s, f)
					for part := range s.sessions[s.order[0]].parts {
						s.sessions[s.order[0]].bare[part] = true
					}
					if another {
						ctx = newContext(t)
						f = s.plain(ctx, "", false)
					}
					ci := fs.GetConfig(ctx)
					ci.MultiThreadStreams, ci.MultiThreadCutoff = streams, 1
					require.NoError(t, c.upload(ctx, f))
					assert.Equal(t, []string{"aborted", "completed"}, s.states())
					requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
				})
			}
		}
	}
}
