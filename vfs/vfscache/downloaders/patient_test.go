package downloaders

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/pool"
	"github.com/rclone/rclone/lib/ranges"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scriptedServer is the remote of a file, and tries as long as works says.
type scriptedServer struct {
	fs.Info
	works func(ctx context.Context, err error) bool
}

func (s *scriptedServer) StillTries(ctx context.Context, err error) bool { return s.works(ctx, err) }

type servedObject struct {
	*scriptedObject
	server *scriptedServer
}

func (o *servedObject) Fs() fs.Info { return o.server }

// While the server works, a read waits for three minutes for bytes, over a new
// connection each minute. As soon as it does not, a minute is the limit.
func TestReadWaitsForAWorkingServer(t *testing.T) {
	_ = pool.Global()
	always := func(context.Context, error) bool { return true }
	refused := errors.New("refused")
	for name, test := range map[string]struct {
		here     time.Duration // the server has the bytes from then on
		first    bool          // only the first connections are silent
		half     bool          // some bytes come before that
		refuse   bool          // the server answers with an error every 10 s, too seldom for the limit of errors
		works    func(ctx context.Context, err error) bool
		min, max time.Duration
		ok       bool
	}{
		"after 83 s":             {here: 83 * time.Second, works: always, min: 83 * time.Second, max: 85 * time.Second, ok: true},
		"after 83 s in a block":  {here: 83 * time.Second, half: true, works: always, min: 83 * time.Second, max: 85 * time.Second, ok: true},
		"dead first connections": {first: true, works: always, min: stallLimit, max: stallLimit + backgroundKickerInterval + time.Second, ok: true},
		"never":                  {here: time.Hour, works: always, min: patientLimit, max: patientLimit + backgroundKickerInterval},
		"server dies after 100 s": {here: time.Hour, works: func() func(context.Context, error) bool {
			var began time.Time
			return func(context.Context, error) bool {
				if began.IsZero() {
					began = time.Now() // about 45 s after the read
				}
				return time.Since(began) < 55*time.Second
			}
		}(), min: 100 * time.Second, max: 100*time.Second + askEvery + 2*backgroundKickerInterval},
		"server does not answer": {here: 83 * time.Second, works: func(ctx context.Context, _ error) bool {
			<-ctx.Done()
			return false
		}, min: stallLimit, max: stallLimit + backgroundKickerInterval},
		"server refuses": {here: 83 * time.Second, refuse: true, works: func(_ context.Context, err error) bool {
			return !errors.Is(err, refused)
		}, min: stallLimit, max: stallLimit + backgroundKickerInterval},
	} {
		for _, streams := range []int{0, 4} {
			t.Run(fmt.Sprintf("%s/%d streams", name, streams), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					began := time.Now()
					item, dls := newScripted(t, 64*mib, streams, nil)
					require.NoError(t, dls.Close(nil))
					src := &servedObject{dls.src.(*scriptedObject), &scriptedServer{works: test.works}}
					src.open = func(ctx context.Context, start int64, in io.Reader) (io.ReadCloser, error) {
						opened := time.Now()
						if test.refuse {
							select {
							case <-time.After(10 * time.Second):
								return nil, refused
							case <-ctx.Done():
								return nil, ctx.Err()
							}
						}
						late := readerFunc(func(p []byte) (int, error) {
							wait := time.Until(began.Add(test.here))
							if test.first && opened.Sub(began) < time.Second {
								wait = time.Hour
							}
							select {
							case <-time.After(wait):
								return in.Read(p)
							case <-ctx.Done():
								return 0, ctx.Err()
							}
						})
						if test.half && start == 0 {
							return io.NopCloser(io.MultiReader(io.LimitReader(in, mib/2), late)), nil
						}
						return io.NopCloser(late), nil
					}
					dls = New(t.Context(), item, dls.opt, "film", src)
					defer func() { require.NoError(t, dls.Close(nil)) }()
					r := ranges.Range{Pos: 0, Size: mib}
					err := waitFor(t, download(dls, r), 24*time.Hour, "read")
					assert.Equal(t, test.ok, err == nil, "%v", err)
					assert.Equal(t, test.ok, item.HasRange(r))
					assert.GreaterOrEqual(t, time.Since(began), test.min, "%v", err)
					assert.LessOrEqual(t, time.Since(began), test.max, "%v", err)
				})
			})
		}
	}
}
