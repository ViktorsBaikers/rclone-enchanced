package teldrive

import (
	"context"
	"fmt"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A server with uploads.hashing-enabled off stores parts without checksums. The
// error names the setting, no upload stays open, and with the setting on again
// the file is sent.
func TestUnhashedServerIsNamed(t *testing.T) {
	for name, newContext := range map[string]func(*testing.T) context.Context{"command": wrapContext, "mount": journalContext} {
		for _, streams := range []int{0, 4} {
			for _, another := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/streams=%d/another=%t", name, streams, another), func(t *testing.T) {
					ctx, s, c := newContext(t), newWrapServer(t), newChangedSource(t)
					ci := fs.GetConfig(ctx)
					ci.MultiThreadStreams, ci.MultiThreadCutoff = streams, 1
					s.unhashed = true
					f := s.plain(ctx, "", false)
					for range 2 {
						err := c.upload(ctx, f)
						require.ErrorContains(t, err, "uploads.hashing-enabled")
						assert.True(t, fserrors.IsFatalError(err))
						assert.NotContains(t, s.states(), "open")
					}
					s.mu.Lock()
					s.unhashed = false
					s.mu.Unlock()
					if another && name == "command" {
						ctx = wrapContext(t)
						f = s.plain(ctx, "", false)
					}
					require.NoError(t, c.upload(ctx, f))
					requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
				})
			}
		}
	}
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
