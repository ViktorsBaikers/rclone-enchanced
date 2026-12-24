package pacer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestCallRetryAfter(t *testing.T) {
	const delay = 30 * time.Second
	for _, test := range []struct {
		name  string
		call  func(p *Pacer, fn Paced) error
		retry time.Duration // when the first retry starts
		next  time.Duration // how long the following two calls take
	}{
		// Call must keep its behaviour for every backend that uses it.
		{"Call", (*Pacer).Call, 10 * time.Millisecond, delay},
		{"CallRetryAfter", func(p *Pacer, fn Paced) error { return p.CallRetryAfter(context.Background(), fn) }, delay, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer time.Sleep(10 * time.Minute) // let the token refill
				p := New(MaxConnectionsOption(1))
				start := time.Now()
				var starts []time.Duration
				assert.NoError(t, test.call(p, func() (bool, error) {
					starts = append(starts, time.Since(start))
					if len(starts) == 1 {
						return true, RetryAfterError(nil, delay)
					}
					return false, nil
				}))
				assert.Equal(t, []time.Duration{0, test.retry}, starts)
				start = time.Now()
				for range 2 {
					assert.NoError(t, test.call(p, func() (bool, error) { return false, nil }))
				}
				assert.GreaterOrEqual(t, time.Since(start), test.next)
				assert.Less(t, time.Since(start), 2*test.next+100*time.Millisecond)
			})
		})
	}
}

func TestCallRetryAfterLastTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(time.Minute)
		p := New(RetriesOption(2))
		start, busy := time.Now(), errors.New("busy")
		err := p.CallRetryAfter(context.Background(), func() (bool, error) { return true, RetryAfterError(busy, 5*time.Second) })
		assert.ErrorIs(t, err, busy)
		assert.Equal(t, 5*time.Second, time.Since(start)) // no wait after the last try
	})
}

// A call whose wait was cancelled gives its connection back.
func TestCallRetryAfterCancelledWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(time.Minute)
		p := New(MaxConnectionsOption(1), RetriesOption(3))
		for range 3 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err := p.CallRetryAfter(ctx, func() (bool, error) { return true, RetryAfterError(nil, 30*time.Second) })
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			cancel()
		}
		assert.NoError(t, p.CallRetryAfter(context.Background(), func() (bool, error) { return false, nil }))
	})
}

// A call which waits for its turn, or for a connection, ends with its context.
func TestCallRetryAfterCancelledInQueue(t *testing.T) {
	for _, test := range []struct {
		name    string
		options []Option
	}{
		{"turn", []Option{CalculatorOption(NewDefault(MinSleep(time.Minute)))}},
		{"connection", []Option{MaxConnectionsOption(1)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer time.Sleep(10 * time.Minute)
				p := New(test.options...)
				release := make(chan struct{})
				defer close(release)
				go func() {
					_ = p.CallRetryAfter(context.Background(), func() (bool, error) { <-release; return false, nil })
				}()
				synctest.Wait()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				err := p.CallRetryAfter(ctx, func() (bool, error) { t.Error("called"); return false, nil })
				assert.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Equal(t, time.Second, time.Since(start))
			})
		})
	}
}

// The error of a cancelled call names the reason for which it was waiting.
func TestCallRetryAfterCancelledKeepsReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(time.Minute)
		busy := errors.New("busy")
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := New().CallRetryAfter(ctx, func() (bool, error) { return true, RetryAfterError(busy, 30*time.Second) })
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.ErrorIs(t, err, busy)
	})
}

// Split pacers back off on their own and share the connections.
func TestSplit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(10 * time.Minute)
		p := New(MaxConnectionsOption(1), RetriesOption(5))
		tries := 0
		go func() {
			_ = p.Split("a").CallRetryAfter(context.Background(), func() (bool, error) { tries++; return true, errors.New("bad") })
		}()
		time.Sleep(100 * time.Millisecond) // the bad call waits 80 ms, then 160 ms
		start := time.Now()
		release := make(chan struct{})
		go func() {
			_ = p.Split("b").CallRetryAfter(context.Background(), func() (bool, error) { <-release; return false, nil })
		}()
		synctest.Wait()
		assert.Zero(t, time.Since(start))
		calls := 0
		go func() {
			_ = p.Split("b").CallRetryAfter(context.Background(), func() (bool, error) { calls++; return false, nil })
		}()
		synctest.Wait()
		assert.Zero(t, calls, "more calls than connections")
		close(release)
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, 1, calls)
		assert.Equal(t, 5, tries)
	})
}

// split starts a call for key on a split pacer. fn gets the number of the try.
func split(p *Pacer, key string, fn func(try int) (bool, error)) <-chan time.Duration {
	done := make(chan time.Duration, 1)
	start := time.Now()
	go func() {
		try := 0
		_ = p.Split(key).CallRetryAfter(context.Background(), func() (bool, error) { try++; return fn(try) })
		done <- time.Since(start)
	}()
	return done
}

func failOnce(try int) (bool, error) {
	if try == 1 {
		return true, errors.New("bad")
	}
	return false, nil
}

// However many calls fail, their repeats together keep to one rate, and a call
// for a file that has not repeated much does not queue behind the others.
func TestSplitLimitsRepeats(t *testing.T) {
	bad := errors.New("bad")
	for _, files := range []int{12, 48, 128} {
		t.Run(fmt.Sprint(files), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer time.Sleep(time.Hour)
				p := New(RetriesOption(10))
				var first, repeats atomic.Int32
				for i := range files * 4 {
					split(p, fmt.Sprint(i/4), func(try int) (bool, error) {
						if try == 1 {
							first.Add(1)
						} else {
							repeats.Add(1)
						}
						return true, bad
					})
				}
				synctest.Wait()
				assert.EqualValues(t, files*4, first.Load(), "a first try is free")
				time.Sleep(20 * time.Second)
				assert.InDelta(t, 200, repeats.Load(), 5)
				for i := range 4 { // four streams of a good file, each fails once
					waited := <-split(p, "good", failOnce)
					assert.Less(t, waited, 300*time.Millisecond, "stream %d", i)
				}
			})
		})
	}
}

// Once the server is well again, nobody waits for the rate of the repeats.
func TestSplitRepeatsRecoverQuickly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(time.Hour)
		p := New(RetriesOption(100))
		start := time.Now()
		var calls []<-chan time.Duration
		for i := range 512 {
			calls = append(calls, split(p, fmt.Sprint(i/4), func(int) (bool, error) {
				if time.Since(start) < 20*time.Second {
					return true, errors.New("bad")
				}
				time.Sleep(50 * time.Millisecond)
				return false, nil
			}))
		}
		for _, call := range calls {
			assert.Less(t, <-call, 26*time.Second)
		}
	})
}

// A Retry-After holds back the repeats of all calls, but not for ever if others
// go on asking, and no first try.
func TestSplitSharesRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(time.Hour)
		p := New(RetriesOption(3))
		busy := func(int) (bool, error) { return true, RetryAfterError(errors.New("busy"), 5*time.Second) }
		split(p, "busy", busy)
		synctest.Wait()
		waited := split(p, "good", failOnce)
		for i := range 20 {
			time.Sleep(time.Second)
			split(p, fmt.Sprint(i), busy)
		}
		took := <-waited
		assert.GreaterOrEqual(t, took, 5*time.Second)
		assert.Less(t, took, 6*time.Second)
		assert.Less(t, <-split(p, "first", func(int) (bool, error) { return false, nil }), 20*time.Millisecond)
	})
}

// Files that are told to wait again and again do not use up the repeats
// between two pauses.
func TestSplitRepeatsBesideRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(48 * time.Hour)
		p := New(RetriesOption(100))
		for i := range 48 * 4 {
			split(p, fmt.Sprint(i/4), func(int) (bool, error) {
				time.Sleep(150 * time.Millisecond)
				return true, RetryAfterError(errors.New("busy"), 5*time.Second)
			})
		}
		var good []<-chan time.Duration
		for i := range 30 {
			time.Sleep(time.Second)
			good = append(good, split(p, fmt.Sprint("good", i), func(try int) (bool, error) {
				time.Sleep(150 * time.Millisecond)
				return failOnce(try)
			}))
		}
		for _, waited := range good {
			assert.Less(t, <-waited, 7*time.Second)
		}
	})
}

// A call that ends while it waits for its repeat leaves the queue.
func TestSplitCancelledRepeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer time.Sleep(time.Hour)
		p := New(RetriesOption(2))
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		for i := range 100 {
			wg.Go(func() {
				err := p.Split(fmt.Sprint(i)).CallRetryAfter(ctx, func() (bool, error) { return true, errors.New("bad") })
				assert.ErrorContains(t, err, "bad")
			})
		}
		time.Sleep(time.Second)
		start := time.Now()
		cancel()
		wg.Wait()
		assert.Zero(t, time.Since(start))
		assert.Less(t, <-split(p, "good", failOnce), 300*time.Millisecond)
		assert.Empty(t, p.repeats.waiting)
		assert.Empty(t, p.repeats.granted)
	})
}
