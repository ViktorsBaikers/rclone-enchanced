package vfs

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The cached version of a file does not become that of a newer one on the
// remote when that is renamed.
func TestRenameOfFileChangedOnRemote(t *testing.T) {
	ctx := context.Background()
	for _, fast := range []bool{false, true} {
		for _, op := range []string{"rename", "modtime"} {
			t.Run(fmt.Sprintf("%s, fast %v", op, fast), func(t *testing.T) {
				r, _, v := newHookVFS(t)
				v = restartVFS(t, v, func(opt *vfscommon.Options) { opt.FastFingerprint = fast })
				putRemote(t, r, "f", "old contents")
				assert.Equal(t, "old contents", mustRead(t, v, "f"))
				r.WriteObject(ctx, "f", "new contents", time.Now().Add(-time.Minute))
				v.FlushDirCache()
				name := "f"
				if op == "rename" {
					name = "g"
					require.NoError(t, v.Rename("f", name))
				} else {
					require.NoError(t, v.Chtimes(name, time.Now(), time.Now()))
				}
				assert.Equal(t, "new contents", mustRead(t, v, name))
			})
		}
	}
}
