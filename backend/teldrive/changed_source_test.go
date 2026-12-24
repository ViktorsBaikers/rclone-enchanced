package teldrive

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rclone/rclone/backend/teldrive/tdhash"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// changedSource is a local file of three full parts and a small one. Its
// changes keep the size and the time.
type changedSource struct {
	t    *testing.T
	name string
	mu   sync.Mutex
	data []byte
}

func newChangedSource(t *testing.T) *changedSource {
	c := &changedSource{t: t, name: filepath.Join(t.TempDir(), "source"), data: make([]byte, 3*tdhash.BlockSize+5)}
	c.change(1, "first content")
	return c
}

// change writes text at the start of a part and returns the whole content.
func (c *changedSource) change(part int, text string) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data = slices.Clone(c.data)
	copy(c.data[(part-1)*tdhash.BlockSize:], text)
	require.NoError(c.t, os.WriteFile(c.name, c.data, 0o600))
	require.NoError(c.t, os.Chtimes(c.name, time.Unix(1000, 0), time.Unix(1000, 0)))
	return c.data
}

func (c *changedSource) object(ctx context.Context) fs.Object {
	f, err := fs.NewFs(ctx, filepath.Dir(c.name))
	require.NoError(c.t, err)
	o, err := f.NewObject(ctx, filepath.Base(c.name))
	require.NoError(c.t, err)
	return o
}

func (c *changedSource) upload(ctx context.Context, f *Fs) error {
	_, err := operations.Copy(ctx, f, nil, "film", c.object(ctx))
	return err
}

// interrupted uploads all parts but the last one, in one stream.
func (c *changedSource) interrupted(ctx context.Context, s *wrapServer, f *Fs) {
	c.t.Helper()
	ci := fs.GetConfig(ctx)
	streams := ci.MultiThreadStreams
	ci.MultiThreadStreams = 0
	s.failPart = func(_, part int) bool { return part == 4 }
	require.Error(c.t, c.upload(ctx, f))
	s.failPart, ci.MultiThreadStreams = nil, streams
	require.Equal(c.t, []string{"open"}, s.states())
	require.Len(c.t, s.sessions[s.order[0]].parts, 3)
}

func (s *wrapServer) states() (states []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.order {
		states = append(states, s.sessions[id].State)
	}
	return states
}

func (s *wrapServer) requested(prefix string) (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, request := range s.requests {
		if strings.HasPrefix(request, prefix) {
			n++
		}
	}
	return n
}

// A file that changed but kept its size and time is uploaded, although an
// earlier attempt stored parts of its old content.
func TestChangedSourceReplacesSession(t *testing.T) {
	for _, part := range []int{1, 3} {
		for _, streams := range []int{0, 4} {
			for _, encrypt := range []bool{false, true} {
				for _, another := range []bool{false, true} {
					t.Run(fmt.Sprintf("part=%d/streams=%d/encrypted=%t/another command=%t", part, streams, encrypt, another), func(t *testing.T) {
						logs, previous := &b4LogCapture{}, slog.Default().Handler()
						fs.SetLogger(logs)
						t.Cleanup(func() { fs.SetLogger(previous) })
						ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
						f := s.plain(ctx, "", false)
						f.opt.EncryptFiles = encrypt
						c.interrupted(ctx, s, f)
						data := c.change(part, "CHANGED")
						if another {
							ctx = wrapContext(t)
							f = s.plain(ctx, "", false)
							f.opt.EncryptFiles = encrypt
						}
						fs.GetConfig(ctx).MultiThreadStreams, fs.GetConfig(ctx).MultiThreadCutoff = streams, 1
						require.NoError(t, c.upload(ctx, f))
						assert.Equal(t, []string{"aborted", "completed"}, s.states())
						assert.Equal(t, 1, s.requested("DELETE "))
						assert.Equal(t, 1, s.dones)
						assert.Equal(t, 2, s.requested("POST /api/v1/uploads")-s.dones)
						assert.Equal(t, encrypt, s.sessions[s.order[1]].Encryption)
						requireWrapped(ctx, t, f, map[string][]byte{"film": data})
						lines := slices.DeleteFunc(logs.messages(), func(m string) bool { return !strings.Contains(m, "all parts are sent again") })
						require.Len(t, lines, 1)
						assert.Contains(t, lines[0], fmt.Sprintf("upload session %s ended because its part %d differs from the source", s.order[0], part))
						assert.NotContains(t, lines[0], "film")
					})
				}
			}
		}
	}
}

// The server refuses the parts of the other streams as soon as the session ends,
// which can be before the stream that ended it gets the answer.
func TestChangedSourceWhileOthersSend(t *testing.T) {
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
	f := s.plain(ctx, "", false)
	c.interrupted(ctx, s, f)
	data := c.change(1, "CHANGED")
	fs.GetConfig(ctx).MultiThreadStreams, fs.GetConfig(ctx).MultiThreadCutoff = 4, 1
	sending, ended := make(chan struct{}), make(chan struct{})
	send, end := sync.OnceFunc(func() { close(sending) }), sync.OnceFunc(func() { close(ended) })
	s.onPart = func(session, part int) {
		if session == 1 && part == 4 {
			send()
			<-ended
		}
	}
	s.onDelete = func(int) int {
		s.mu.Unlock()
		defer s.mu.Lock()
		<-sending
		return 0
	}
	s.afterDelete = func() {
		end()
		time.Sleep(100 * time.Millisecond)
	}
	require.NoError(t, c.upload(ctx, f))
	assert.Equal(t, []string{"aborted", "completed"}, s.states())
	requireWrapped(ctx, t, f, map[string][]byte{"film": data})
}

// A file that changes during every attempt ends one session per attempt and is
// not published. The upload works as soon as the file stays as it is.
func TestSourceThatKeepsChanging(t *testing.T) {
	for _, streams := range []int{0, 4} {
		t.Run(fmt.Sprintf("streams=%d", streams), func(t *testing.T) {
			ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
			ci := fs.GetConfig(ctx)
			ci.LowLevelRetries, ci.MultiThreadStreams, ci.MultiThreadCutoff = 5, streams, 1
			f := s.plain(ctx, "", false)
			f.partPacer.SetRetries(1)
			var changes int
			var stored atomic.Int32 // the last session that has the other parts
			s.onPart = func(session, part int) {
				if part != 4 {
					return
				}
				// The last part fails when the others are stored, and later when one of
				// them has ended the session.
				again := stored.Swap(int32(session)) == int32(session)
				for ctx.Err() == nil {
					s.mu.Lock()
					first := s.sessions[s.order[session-1]]
					ready := first.State != "open" || !again && len(first.parts) == 3
					s.mu.Unlock()
					if ready {
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
			s.failPart = func(session, part int) bool {
				if part != 4 || s.sessions[s.order[session-1]].State != "open" { // the next attempt may read already
					return false
				}
				changes++
				c.change(1, fmt.Sprintf("CHANGE %d", changes))
				return true
			}
			require.Error(t, c.upload(ctx, f))
			states := s.states()
			assert.LessOrEqual(t, len(states), 5)
			assert.GreaterOrEqual(t, len(states), 2)
			assert.NotContains(t, states[:len(states)-1], "open")
			ended := len(slices.DeleteFunc(slices.Clone(states), func(state string) bool { return state != "aborted" }))
			assert.Equal(t, ended, s.requested("DELETE "))
			assert.Zero(t, s.dones)

			s.failPart = nil
			data := c.change(1, "LAST")
			require.NoError(t, c.upload(ctx, f))
			requireWrapped(ctx, t, f, map[string][]byte{"film": data})
			assert.NotContains(t, s.states(), "open")
		})
	}
}

// failingSource fails three bytes after each start, as a bad connection does.
type failingSource struct{ fs.Object }

func (o failingSource) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	in, err := o.Object.Open(ctx, options...)
	if err != nil {
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{io.MultiReader(io.LimitReader(in, 3), readerFunc(func([]byte) (int, error) {
		return 0, errors.New("connection cut")
	})), in}, nil
}

// Only a comparison that found a difference ends a session. One that failed
// keeps the parts, and they are used later.
func TestFailedCheckKeepsSession(t *testing.T) {
	for _, streams := range []int{0, 4} {
		for _, tc := range []string{"source", "session", "parts", "abort", "completed meanwhile"} {
			t.Run(fmt.Sprintf("%s/streams=%d", tc, streams), func(t *testing.T) {
				ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
				ci := fs.GetConfig(ctx)
				ci.MultiThreadStreams, ci.MultiThreadCutoff = streams, 1
				f := s.plain(ctx, "", false)
				c.interrupted(ctx, s, f)
				f.pacer = fs.NewPacer(ctx, pacer.NewDefault(pacer.MinSleep(time.Millisecond), pacer.MaxSleep(time.Millisecond)))
				src, data := c.object(ctx), c.data
				switch tc {
				case "source":
					src = failingSource{src}
				case "session", "parts":
					s.failGet = tc
				case "abort":
					s.onDelete = func(int) int { return 503 }
				case "completed meanwhile":
					s.onDelete = func(session int) int {
						s.sessions[s.order[session-1]].State = "completed"
						return 0
					}
				}
				if tc != "source" {
					data = c.change(1, "CHANGED")
					src = c.object(ctx)
				}
				_, err := operations.Copy(ctx, f, nil, "film", src)
				require.Error(t, err)
				assert.Len(t, s.order, 1)
				assert.Zero(t, s.dones)
				if tc == "completed meanwhile" {
					return
				}
				assert.Equal(t, []string{"open"}, s.states())
				if tc != "abort" {
					assert.Zero(t, s.requested("DELETE "))
				}
				s.failGet, s.onDelete = "", nil
				require.NoError(t, c.upload(ctx, f))
				requireWrapped(ctx, t, f, map[string][]byte{"film": data})
				if tc == "source" {
					assert.Equal(t, []string{"completed"}, s.states())
				}
			})
		}
	}
}

// A completion without an answer can still store the file, so its session stays.
func TestChangedSourceAfterUnknownCompletion(t *testing.T) {
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
	f := s.plain(ctx, "", false)
	s.dropDone = func(int) bool { return true }
	require.Error(t, c.upload(ctx, f))
	dones := s.dones
	c.change(1, "CHANGED")
	require.ErrorContains(t, c.upload(ctx, f), "does not match source")
	assert.Equal(t, []string{"open"}, s.states())
	assert.Zero(t, s.requested("DELETE "))
	assert.Equal(t, dones, s.dones)
}

// The guarded upload never replaces its session by itself.
func TestChangedSourceGuarded(t *testing.T) {
	ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
	f := s.plain(ctx, "", true)
	c.interrupted(ctx, s, f)
	c.change(1, "CHANGED")
	for range 2 {
		require.Error(t, c.upload(ctx, f))
	}
	assert.Equal(t, []string{"open"}, s.states())
	assert.Zero(t, s.requested("DELETE "))
	assert.Zero(t, s.dones)
}

// A second rclone finds the session of a running upload, whose file has changed
// since. It ends that session once; the first one goes on with its own, and they
// do not end the sessions of each other in turn.
func TestChangedSourceTwoClients(t *testing.T) {
	for _, streams := range []int{0, 4} {
		t.Run(fmt.Sprintf("streams=%d", streams), func(t *testing.T) {
			s, c := newWrapServer(t), newChangedSource(t)
			client := func(command uint64) (context.Context, *Fs) {
				ctx := wrapContext(t)
				fs.GetConfig(ctx).CommandRunID = command // a process has one command, and the other client none
				fs.GetConfig(ctx).MultiThreadStreams, fs.GetConfig(ctx).MultiThreadCutoff = streams, 1
				return ctx, s.plain(ctx, "", false)
			}
			stored, ended := make(chan struct{}), make(chan struct{})
			var once, last sync.Once
			s.onPart = func(session, part int) {
				if session == 1 && part == 4 {
					once.Do(func() { close(stored) })
					<-ended
				}
			}
			t.Cleanup(func() { last.Do(func() { close(ended) }) })
			first := make(chan error)
			go func() {
				ctx, f := client(fs.NewCommandRunID())
				var err error
				for range 3 { // --retries
					if err = c.upload(ctx, f); err == nil {
						break
					}
				}
				first <- err
			}()
			<-stored
			if streams != 0 { // the other parts come at the same time
				require.Eventually(t, func() bool {
					s.mu.Lock()
					defer s.mu.Unlock()
					return len(s.sessions[s.order[0]].parts) == 3
				}, 10*time.Second, time.Millisecond)
			}
			data := c.change(1, "CHANGED")
			ctx, f := client(0)
			require.NoError(t, c.upload(ctx, f))
			last.Do(func() { close(ended) })
			require.NoError(t, <-first)
			assert.Equal(t, []string{"aborted", "completed", "completed"}, s.states())
			assert.LessOrEqual(t, s.requested("DELETE "), 2)
			requireWrapped(ctx, t, f, map[string][]byte{"film": data})
		})
	}
}

// A completion of the old content that still ran wins against the end of its
// session. The file is replaced once by its new content; if that is the same,
// the completion counts as the result.
func TestChangedSourceAfterOldCompletion(t *testing.T) {
	for _, streams := range []int{0, 4} {
		for _, journal := range []bool{false, true} {
			for _, same := range []bool{false, true} {
				t.Run(fmt.Sprintf("streams=%d/journal=%t/same content=%t", streams, journal, same), func(t *testing.T) {
					ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
					if journal {
						ctx = fs.WithUploadAdmissionStore(ctx, &reformattingJournal{b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}}})
					}
					f := s.plain(ctx, "", false)
					c.interrupted(ctx, s, f)
					fs.GetConfig(ctx).MultiThreadStreams, fs.GetConfig(ctx).MultiThreadCutoff = streams, 1
					old := c.data
					complete := func(int) int {
						session := s.sessions[s.order[0]]
						if session.State == "open" {
							session.parts[4] = old[3*tdhash.BlockSize:]
							session.State, session.FileId = "completed", s.store("", "film", session.ModTime, old).Id
						}
						return 0
					}
					data := old
					if same {
						complete(1)
					} else {
						s.onDelete = complete
						data = c.change(1, "CHANGED")
						require.Error(t, c.upload(ctx, f))
					}
					require.NoError(t, c.upload(ctx, f))
					requireWrapped(ctx, t, f, map[string][]byte{"film": data})
					if same {
						assert.Equal(t, []string{"completed"}, s.states())
						assert.Len(t, s.stored, 1)
						assert.Zero(t, s.requested("DELETE "))
					} else {
						assert.Equal(t, []string{"completed", "completed"}, s.states())
						assert.Len(t, s.stored, 2)
						assert.Equal(t, 1, s.requested("DELETE "))
					}
				})
			}
		}
	}
}

// The session can end just before its completion. The next pass of the command
// begins a new one, because the server says that the old one has no file.
func TestRetryPassAfterRefusedCompletion(t *testing.T) {
	for _, tc := range []struct {
		state string
		lost  bool // the answer to the completion
		want  bool
	}{
		{state: "aborted", want: true},
		{state: "aborted", lost: true, want: true},
		{state: "expired", lost: true, want: true},
		{state: "overdue", want: true},
		{state: "overdue", lost: true}, // the completion could still be running
	} {
		t.Run(fmt.Sprintf("%s/lost=%t", tc.state, tc.lost), func(t *testing.T) {
			ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
			f, src := s.plain(ctx, "", false), c.object(ctx).Fs().(fs.Fs)
			end := func(session int) {
				if session == 1 {
					s.mu.Lock()
					s.sessions[s.order[0]].State = tc.state
					s.mu.Unlock()
				}
			}
			s.beforeDone = end
			if tc.lost {
				s.dropDone = func(session int) bool { return session == 1 }
			}
			require.Error(t, retryPass(ctx, f, src))
			end(1)
			s.failPart = func(_, part int) bool { return part == 4 }
			require.Error(t, retryPass(ctx, f, src))
			s.failPart = nil
			err := retryPass(ctx, f, src)
			if !tc.want {
				require.Error(t, err)
				assert.Len(t, s.order, 1)
				assert.Empty(t, s.stored)
				return
			}
			require.NoError(t, err)
			assert.Len(t, s.order, 2)
			assert.Len(t, s.stored, 1)
			requireWrapped(ctx, t, f, map[string][]byte{"source": c.data})
		})
	}
}

// A late refusal of a completion does not count for the session that follows.
func TestCompletionsOfReplacedSession(t *testing.T) {
	ctx := context.Background()
	a := &uploadAdmission{key: "key", uploadID: "first"}
	a.addCompletes("first", 1)
	require.NoError(t, a.restart(ctx, "first"))
	assert.False(t, a.completing())
	a.uploadID = "second"
	a.addCompletes("second", 1)
	a.addCompletes("first", -1)
	assert.True(t, a.completing())
	require.NoError(t, a.restart(ctx, "first"))
	assert.Equal(t, "second", a.uploadID)
}

// The answer to the creation was lost, and the session ended before rclone sent
// the same key again.
func TestCreationOfEndedSession(t *testing.T) {
	for _, state := range []string{"aborted", "expired", "overdue"} {
		for _, journal := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/journal=%t", state, journal), func(t *testing.T) {
				ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
				if journal {
					ctx = fs.WithUploadAdmissionStore(ctx, &reformattingJournal{b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}}})
				}
				f := s.plain(ctx, "", false)
				s.loseNew = func(string) bool { return true }
				require.Error(t, c.upload(ctx, f))
				require.Len(t, s.order, 1)
				s.loseNew = nil
				s.sessions[s.order[0]].State = state
				require.NoError(t, c.upload(ctx, f))
				assert.Equal(t, []string{state, "completed"}, s.states())
				requireWrapped(ctx, t, f, map[string][]byte{"film": c.data})
			})
		}
	}
}

// The next pass of a command goes on although its session has ended meanwhile:
// it was never completed, so the destination is as before.
func TestRetryPassAfterEndedSession(t *testing.T) {
	for _, state := range []string{"aborted", "expired"} {
		t.Run(state, func(t *testing.T) {
			ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
			f, src := s.plain(ctx, "", false), c.object(ctx).Fs().(fs.Fs)
			s.failPart = func(_, part int) bool { return part == 4 }
			require.Error(t, retryPass(ctx, f, src))
			s.failPart = nil
			s.sessions[s.order[0]].State = state
			require.NoError(t, retryPass(ctx, f, src))
			assert.Equal(t, 1, s.dones)
			requireWrapped(ctx, t, f, map[string][]byte{"source": c.data})
		})
	}
}

// reformattingJournal refuses another request for the same session, and like the
// cache compares the bytes, which are not the same in its file and in its memory.
type reformattingJournal struct{ b2AdmissionJournal }

func (j *reformattingJournal) StoreUploadAdmission(ctx context.Context, state fs.UploadAdmissionState) error {
	previous, err := j.LoadUploadAdmission(ctx)
	if err != nil {
		return err
	}
	restart := state.Ended != "" && state.Ended == cmp.Or(previous.UploadID, previous.RequestKey) && state.UploadID == ""
	if len(previous.Request) != 0 && string(previous.Request) != string(state.Request) && !restart {
		return errors.New("conflicting upload admission")
	}
	if state.Request, err = json.Marshal(state.Request); err != nil {
		return err
	}
	return j.b2AdmissionJournal.StoreUploadAdmission(ctx, state)
}

// The journal of the write-back keeps the session over all attempts, so the
// upload needs a new one also when the old one has ended without this client.
func TestJournalReplacesEndedSession(t *testing.T) {
	for _, tc := range []string{"changed", "aborted", "expired", "overdue", "journal lost the end"} {
		t.Run(tc, func(t *testing.T) {
			ctx, s, c := wrapContext(t), newWrapServer(t), newChangedSource(t)
			store := &reformattingJournal{b2AdmissionJournal{state: fs.UploadAdmissionState{Generation: uuid.NewString()}}}
			ctx = fs.WithUploadAdmissionStore(ctx, store)
			f := s.plain(ctx, "", false)
			c.interrupted(ctx, s, f)
			var file bytes.Buffer
			require.NoError(t, json.Indent(&file, store.state.Request, "", "\t"))
			store.state.Request = file.Bytes() // rclone started again
			old := store.state
			require.Equal(t, s.order[0], old.UploadID)
			data := c.data
			switch tc {
			case "aborted", "expired", "overdue":
				s.sessions[s.order[0]].State = tc
			default:
				data = c.change(1, "CHANGED")
			}
			if tc == "journal lost the end" {
				s.onDelete = func(int) int {
					store.mu.Lock()
					defer store.mu.Unlock()
					store.err = errors.New("disk full")
					return 0
				}
				require.Error(t, c.upload(ctx, f))
				require.Equal(t, []string{"aborted"}, s.states())
				require.Equal(t, old, store.state)
				s.onDelete, store.err = nil, nil
			}
			require.NoError(t, c.upload(ctx, f))
			requireWrapped(ctx, t, f, map[string][]byte{"film": data})
			require.Len(t, s.order, 2)
			assert.Equal(t, s.order[1], store.state.UploadID)
			assert.NotEqual(t, old.RequestKey, store.state.RequestKey)
			assert.JSONEq(t, string(old.Request), string(store.state.Request))
			assert.Equal(t, 1, s.dones)
		})
	}
}
