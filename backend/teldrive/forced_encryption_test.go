package teldrive

import (
	"context"
	"fmt"
	"testing"

	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A server with uploads.encryption-required answers a plain request with an
// encrypted session. An interrupted upload goes on in that session.
func TestForcedEncryptionResumes(t *testing.T) {
	for name, newContext := range map[string]func(*testing.T) context.Context{"command": wrapContext, "mount": journalContext} {
		for _, guarded := range []bool{false, true} {
			for _, another := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/guarded=%t/another=%t", name, guarded, another), func(t *testing.T) {
					ctx, s, c := newContext(t), newWrapServer(t), newChangedSource(t)
					s.encrypts = true
					f := s.plain(ctx, "", guarded)
					fs.GetConfig(ctx).MultiThreadStreams = 0
					s.failPart = func(_, part int) bool { return part == 4 }
					require.ErrorContains(t, c.upload(ctx, f), "503") // the retries do not hide the reason
					s.acceptParts()
					want := []string{"completed"}
					if another {
						if name == "command" {
							ctx = wrapContext(t)
							if guarded { // never takes over the session of another command
								want = []string{"open", "completed"}
							}
						}
						f = s.plain(ctx, "", guarded)
					}
					require.NoError(t, c.upload(ctx, f))
					assert.Equal(t, want, s.states())
					assert.True(t, s.sessions[s.order[len(s.order)-1]].Encryption)
					requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
				})
			}
		}
	}
}

// A plain session is not good for an upload that has to be encrypted.
func TestPlainSessionIsNotUsedForEncryption(t *testing.T) {
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
	c.interrupted(ctx, s, s.plain(ctx, "", false))
	ctx = wrapContext(t)
	f := s.plain(ctx, "", false)
	f.opt.EncryptFiles = true
	require.NoError(t, c.upload(ctx, f))
	assert.Equal(t, []string{"open", "completed"}, s.states())
	assert.True(t, s.sessions[s.order[1]].Encryption)
}
