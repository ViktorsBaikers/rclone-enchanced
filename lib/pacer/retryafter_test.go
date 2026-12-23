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
