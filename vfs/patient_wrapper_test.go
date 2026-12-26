package vfs

import (
	"context"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/backend/crypt"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/lib/atexit"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/random"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// patientFs is a remote whose server works while it gives no bytes.
type patientFs struct {
	*outageFs
	asked atomic.Int32
}

func (f *patientFs) StillTries(context.Context, error) bool {
	f.asked.Add(1)
	return true
}

type patientObject struct {
	fs.Object
	f *patientFs
}

func (o *patientObject) Fs() fs.Info { return o.f }

func (f *patientFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	o, err := f.outageFs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &patientObject{o, f}, nil
}

func (f *patientFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	entries, err := f.outageFs.List(ctx, dir)
	for i, entry := range entries {
		if o, ok := entry.(fs.Object); ok {
			entries[i] = &patientObject{o, f}
		}
	}
	return entries, err
}

// A read waits for a working server also if the remote is wrapped in another one.
func TestReadWaitsThroughWrapper(t *testing.T) {
	// What lives as long as the process must not belong to the test bubble.
	_ = pool.Global()
	atexit.Unregister(atexit.Register(func() {}))
	for _, wrapped := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "crypt"}[wrapped], func(t *testing.T) {
			r := fstest.NewRun(t)
			base := &patientFs{outageFs: &outageFs{Fs: r.Fremote}}
			var f fs.Fs = base
			if wrapped {
				cache.Put("patient:", base)
				t.Cleanup(cache.Clear)
				var err error
				f, err = crypt.NewFs(t.Context(), "secret", "", configmap.Simple{"remote": "patient:", "filename_encryption": "off", "filename_encoding": "base32", "suffix": ".bin", "directory_name_encryption": "false", "password": obscure.MustObscure("fixture")})
				require.NoError(t, err)
			}
			contents := random.String(1 << 20)
			_, err := f.Put(t.Context(), strings.NewReader(contents), object.NewStaticObjectInfo("film", time.Now(), int64(len(contents)), true, nil, nil))
			require.NoError(t, err)
			synctest.Test(t, func(t *testing.T) {
				opt := vfscommon.Opt
				opt.CacheMode, opt.HandleCaching = vfscommon.CacheModeFull, 0
				v := New(t.Context(), f, &opt)
				defer cleanupVFS(t, v)
				h, err := v.OpenFile("film", os.O_RDONLY, 0)
				require.NoError(t, err)
				base.mute.Store(true)
				time.AfterFunc(83*time.Second, func() { base.mute.Store(false) })
				got := make([]byte, len(contents))
				n, err := h.ReadAt(got, 0)
				if err == io.EOF {
					err = nil
				}
				require.NoError(t, err)
				assert.Equal(t, contents, string(got[:n]))
				assert.Positive(t, base.asked.Load())
				require.NoError(t, h.Close())
			})
		})
	}
}
