package teldrive

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/log"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Reading a film whose content is gone from Telegram fails at once and does not
// look as if the film was deleted. It costs one request for each part of it, and
// one line in the log for each time it is opened.
func TestReadLostContent(t *testing.T) {
	film := bytes.Repeat([]byte("f"), 3*tdhash.BlockSize)
	for _, mode := range []vfscommon.CacheMode{vfscommon.CacheModeOff, vfscommon.CacheModeFull} {
		for _, part := range []bool{false, true} {
			t.Run(mode.String()+"/"+map[bool]string{false: "all", true: "part"}[part], func(t *testing.T) {
				ctx, s := wrapContext(t), newWrapServer(t)
				s.put("film", 1000, film)
				s.lost = func(block int64) bool { return !part || block == 1 }
				opt := vfscommon.Opt
				opt.CacheMode, opt.ChunkSize, opt.ReadAhead = mode, tdhash.BlockSize, 0
				opt.HandleCaching = 0
				v := vfs.New(ctx, s.plain(ctx, "", false), &opt)
				defer func() { assert.NoError(t, v.CleanUp()) }()
				defer v.Shutdown()
				var mu sync.Mutex
				var lines []string
				log.Handler.SetOutput(func(level slog.Level, text string) {
					if level >= slog.LevelError {
						mu.Lock()
						defer mu.Unlock()
						lines = append(lines, text)
					}
				})
				defer log.Handler.ResetOutput()
				requests := func() (n int) {
					s.mu.Lock()
					defer s.mu.Unlock()
					for _, request := range s.requests {
						if strings.Contains(request, "/content") {
							n++
						}
					}
					return n
				}
				first := 0
				for opening := range 2 {
					fh, err := v.OpenFile("film", os.O_RDONLY, 0)
					require.NoError(t, err)
					buf := make([]byte, 100)
					started := time.Now()
					var readers sync.WaitGroup
					for i := range int64(20) {
						readers.Go(func() {
							_, err := fh.ReadAt(make([]byte, 100), tdhash.BlockSize+i*200000)
							assert.ErrorIs(t, err, fs.ErrorContentLost)
							assert.NotErrorIs(t, err, fs.ErrorObjectNotFound)
						})
					}
					readers.Wait()
					assert.Less(t, time.Since(started), 2*time.Second)
					for _, block := range []int64{0, 2} {
						_, err = fh.ReadAt(buf, block*tdhash.BlockSize)
						if part {
							assert.NoError(t, err)
							assert.Equal(t, film[:100], buf)
						} else {
							assert.ErrorIs(t, err, fs.ErrorContentLost)
						}
					}
					require.NoError(t, fh.Close())
					mu.Lock()
					assert.Len(t, lines, opening+1, "%s", lines)
					mu.Unlock()
					if opening == 0 {
						first = requests() // the readers that began at the same time may each have asked
						assert.LessOrEqual(t, first, 9)
					} else if !part {
						assert.Equal(t, first, requests())
					}
				}
				_, err := v.Stat("film")
				assert.NoError(t, err)
				_, err = v.Stat("other")
				assert.ErrorIs(t, err, vfs.ENOENT)
			})
		}
	}
}

// The answer is not taken for one about another version of the file or for ever.
func TestLostContentIsAskedAgain(t *testing.T) {
	requests := 0
	o := newUploadTestObject(t, func(w http.ResponseWriter, _ *http.Request) {
		requests++
		if requests < 4 {
			apiErrorReply(w, http.StatusGone, "content_unavailable")
			return
		}
		_, _ = io.WriteString(w, "data")
	})
	o.id, o.size = "one", 4
	open := func() error {
		in, err := o.Open(t.Context())
		if err == nil {
			err = in.Close()
		}
		return err
	}
	for range 3 {
		require.ErrorIs(t, open(), fs.ErrorContentLost)
	}
	require.Equal(t, 1, requests)
	o.id = "two"
	require.ErrorIs(t, open(), fs.ErrorContentLost)
	require.Equal(t, 2, requests)
	o.lost[0] = lostBlock{id: "two", until: time.Now()}
	require.ErrorIs(t, open(), fs.ErrorContentLost)
	require.Equal(t, 3, requests)
	o.id = "three"
	require.NoError(t, open())
}
