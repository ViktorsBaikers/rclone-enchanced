package pacer

import (
	"context"
	"errors"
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
			_ = p.Split().CallRetryAfter(context.Background(), func() (bool, error) { tries++; return true, errors.New("bad") })
		}()
		time.Sleep(100 * time.Millisecond) // the bad call waits 80 ms, then 160 ms
		start := time.Now()
		release := make(chan struct{})
		go func() {
			_ = p.Split().CallRetryAfter(context.Background(), func() (bool, error) { <-release; return false, nil })
		}()
		synctest.Wait()
		assert.Zero(t, time.Since(start))
		calls := 0
		go func() {
			_ = p.Split().CallRetryAfter(context.Background(), func() (bool, error) { calls++; return false, nil })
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
