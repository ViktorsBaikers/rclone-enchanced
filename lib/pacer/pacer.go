// Package pacer makes pacing and retrying API calls easy
package pacer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rclone/rclone/lib/caller"
	liberrors "github.com/rclone/rclone/lib/errors"
)

// State represents the public Pacer state that will be passed to the
// configured Calculator
type State struct {
	SleepTime          time.Duration // current time to sleep before adding the pacer token back
	ConsecutiveRetries int           // number of consecutive retries, will be 0 when the last invoker call returned false
	LastError          error         // the error returned by the last invoker call or nil
}

// Calculator is a generic calculation function for a Pacer.
type Calculator interface {
	// Calculate takes the current Pacer state and returns the sleep time after which
	// the next Pacer call will be done.
	Calculate(state State) time.Duration
}

// Pacer is the primary type of the pacer package. It allows to retry calls
// with a configurable delay in between.
type Pacer struct {
	pacerOptions
	mu         sync.Mutex    // Protecting read/writes
	pacer      chan struct{} // To pace the operations
	connTokens chan struct{} // Connection tokens
	state      State
	repeats    *repeats // shared with the split pacers
	key        string   // set in a split pacer: whom its calls are for
}
type pacerOptions struct {
	maxConnections int         // Maximum number of concurrent connections
	retries        int         // Max number of retries
	calculator     Calculator  // switchable pacing algorithm - call with mu held
	invoker        InvokerFunc // wrapper function used to invoke the target function
}

// InvokerFunc is the signature of the wrapper function used to invoke the
// target function in Pacer.
type InvokerFunc func(try, tries int, f Paced) (bool, error)

// Option can be used in New to configure the Pacer.
type Option func(*pacerOptions)

// CalculatorOption sets a Calculator for the new Pacer.
func CalculatorOption(c Calculator) Option {
	return func(p *pacerOptions) { p.calculator = c }
}

// RetriesOption sets the retries number for the new Pacer.
func RetriesOption(retries int) Option {
	return func(p *pacerOptions) { p.retries = retries }
}

// MaxConnectionsOption sets the maximum connections number for the new Pacer.
func MaxConnectionsOption(maxConnections int) Option {
	return func(p *pacerOptions) { p.maxConnections = maxConnections }
}

// InvokerOption sets an InvokerFunc for the new Pacer.
func InvokerOption(invoker InvokerFunc) Option {
	return func(p *pacerOptions) { p.invoker = invoker }
}

// Paced is a function which is called by the Call and CallNoRetry
// methods.  It should return a boolean, true if it would like to be
// retried, and an error.  This error may be returned or returned
// wrapped in a RetryError.
type Paced func() (bool, error)

// New returns a Pacer with sensible defaults.
func New(options ...Option) *Pacer {
	opts := pacerOptions{
		maxConnections: 0,
		retries:        3,
	}
	for _, o := range options {
		o(&opts)
	}
	p := &Pacer{
		pacerOptions: opts,
		pacer:        make(chan struct{}, 1),
		repeats:      &repeats{},
	}
	if p.calculator == nil {
		p.SetCalculator(nil)
	}
	p.state.SleepTime = p.calculator.Calculate(p.state)
	if p.invoker == nil {
		p.invoker = invoke
	}
	p.SetMaxConnections(p.maxConnections)

	// Put the first pacing token in
	p.pacer <- struct{}{}

	return p
}

// Split returns a Pacer for calls for key, such as the ID of a file. It starts
// with a pacing state of its own, so its retries do not slow down the first
// tries of others, but shares the connections of p.
//
// All split pacers of p share one rate for their repeats, and the Retry-After
// of a RetryAfterError. The key with the fewest repeats goes first.
func (p *Pacer) Split(key string) *Pacer {
	p.mu.Lock()
	defer p.mu.Unlock()
	q := &Pacer{
		pacerOptions: p.pacerOptions,
		pacer:        make(chan struct{}, 1),
		connTokens:   p.connTokens,
		repeats:      p.repeats,
		key:          key,
	}
	q.state.SleepTime = q.calculator.Calculate(q.state)
	q.pacer <- struct{}{}
	return q
}

// SetMaxConnections sets the maximum number of concurrent connections.
// Setting the value to 0 will allow unlimited number of connections.
// Should not be changed once you have started calling the pacer.
// By default this will be 0.
func (p *Pacer) SetMaxConnections(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.maxConnections = n
	if n <= 0 {
		p.connTokens = nil
	} else {
		p.connTokens = make(chan struct{}, n)
		for range n {
			p.connTokens <- struct{}{}
		}
	}
}

// SetRetries sets the max number of retries for Call
func (p *Pacer) SetRetries(retries int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.retries = retries
}

// SetCalculator sets the pacing algorithm. Don't modify the Calculator object
// afterwards, use the ModifyCalculator method when needed.
//
// It will choose the default algorithm if nil is passed in.
func (p *Pacer) SetCalculator(c Calculator) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c == nil {
		c = NewDefault()
	}
	p.calculator = c
}

// ModifyCalculator calls the given function with the currently configured
// Calculator and the Pacer lock held.
func (p *Pacer) ModifyCalculator(f func(Calculator)) {
	p.mu.Lock()
	f(p.calculator)
	p.mu.Unlock()
}

// Start a call to the API
//
// This must be called as a pair with endCall.
//
// This waits for the pacer token
func (p *Pacer) beginCall(limitConnections bool) {
	_ = p.beginCallContext(context.Background(), limitConnections, false, nil)
}

// take waits for a token, or returns the error of ctx if that ends first.
func take(ctx context.Context, tokens <-chan struct{}) error {
	select {
	case <-tokens:
		return nil
	default:
	}
	select {
	case <-tokens:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// beginCallContext is beginCall which ends with ctx. If it returns an error
// it must not be paired with endCall. last is the error of the try before, if
// this is a repeat.
func (p *Pacer) beginCallContext(ctx context.Context, limitConnections, repeated bool, last error) error {
	// pacer starts with a token in and whenever we take one out
	// XXX ms later we put another in.  We could do this with a
	// Ticker more accurately, but then we'd have to work out how
	// not to run it when it wasn't needed

	p.mu.Lock()
	sleepTime := p.state.SleepTime
	p.mu.Unlock()

	if sleepTime > 0 {
		if err := take(ctx, p.pacer); err != nil {
			return err
		}

		// Re-read the sleep time as it may be stale
		// after waiting for the pacer token
		p.mu.Lock()
		sleepTime = p.state.SleepTime
		p.mu.Unlock()

		// Restart the timer
		go func(t time.Duration) {
			time.Sleep(t)
			p.pacer <- struct{}{}
		}(sleepTime)
	}

	if repeated && p.key != "" {
		if err := p.repeats.wait(ctx, p.key, last); err != nil {
			return err
		}
	}
	if limitConnections {
		return take(ctx, p.connTokens)
	}
	return nil
}

// endCall implements the pacing algorithm
//
// This should calculate a new sleepTime.  It takes a boolean as to
// whether the operation should be retried or not.
func (p *Pacer) endCall(retry bool, err error, limitConnections bool) {
	if limitConnections {
		p.connTokens <- struct{}{}
	}
	p.mu.Lock()
	if retry {
		p.state.ConsecutiveRetries++
	} else {
		p.state.ConsecutiveRetries = 0
	}
	p.state.LastError = err
	p.state.SleepTime = p.calculator.Calculate(p.state)
	p.mu.Unlock()
}

// call implements Call but with settable retries
//
// This detects the pacer being called reentrantly.
//
// This looks for Pacer.callContext in the call stack and returns true if it
// is found.
//
// Ideally we would do this by passing a context about but there are
// an awful lot of Pacer calls!
//
// This is only needed when p.maxConnections > 0 which isn't a common
// configuration so adding a bit of extra slowdown here is not a
// problem.
//
// If wait is set it is called before a retry with the delay of a
// RetryAfterError, holding neither the pacer nor a connection token, and
// the calculator doesn't see that error. An error from wait ends the call, and
// so does the end of ctx while the call waits for its turn.
func (p *Pacer) callContext(ctx context.Context, fn Paced, retries int, wait func(time.Duration) error) (err error) {
	var retry bool
	limitConnections := false
	if p.maxConnections > 0 && !caller.Present("(*Pacer).callContext") {
		limitConnections = true
	}
	ended := func(ctxErr error) error {
		if err == nil {
			return ctxErr
		}
		return fmt.Errorf("%w, last error: %w", ctxErr, err)
	}
	for i := 1; i <= retries; i++ {
		if ctxErr := p.beginCallContext(ctx, limitConnections, i > 1, err); ctxErr != nil {
			return ended(ctxErr)
		}
		retry, err = p.invoker(i, retries, fn)
		if p.key != "" {
			p.repeats.answered(p.key, i > 1, err)
		}
		paceErr := err
		retryAfter, isRetryAfter := time.Duration(0), false
		if wait != nil {
			if retryAfter, isRetryAfter = IsRetryAfter(err); isRetryAfter {
				paceErr = nil
			}
		}
		p.endCall(retry, paceErr, limitConnections)
		if !retry {
			break
		}
		if isRetryAfter && i < retries {
			if waitErr := wait(retryAfter); waitErr != nil {
				return ended(waitErr)
			}
		}
	}
	return err
}

func (p *Pacer) call(fn Paced, retries int, wait func(time.Duration) error) (err error) {
	return p.callContext(context.Background(), fn, retries, wait)
}

// Call paces the remote operations to not exceed the limits and retry
// on rate limit exceeded
//
// This calls fn, expecting it to return a retry flag and an
// error. This error may be returned wrapped in a RetryError if the
// number of retries is exceeded.
func (p *Pacer) Call(fn Paced) (err error) {
	p.mu.Lock()
	retries := p.retries
	p.mu.Unlock()
	return p.call(fn, retries, nil)
}

// CallRetryAfter is Call for backends whose errors carry RetryAfterError:
// each retry starts no earlier than that delay after the response. Only the
// throttled call waits; for other calls the pacer backs off as it does after
// any other retried error. There is no wait after the last try. If ctx is done
// during a wait, also for its turn or a connection, its error is returned
// together with the last error of fn.
func (p *Pacer) CallRetryAfter(ctx context.Context, fn Paced) error {
	p.mu.Lock()
	retries := p.retries
	p.mu.Unlock()
	return p.callContext(ctx, fn, retries, func(delay time.Duration) error {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	})
}

// CallNoRetry paces the remote operations to not exceed the limits
// and return a retry error on rate limit exceeded
//
// This calls fn and wraps the output in a RetryError if it would like
// it to be retried
func (p *Pacer) CallNoRetry(fn Paced) error {
	return p.call(fn, 1, nil)
}

func invoke(try, tries int, f Paced) (bool, error) {
	return f()
}

type retryAfterError struct {
	error
	retryAfter time.Duration
}

func (r *retryAfterError) Error() string {
	return fmt.Sprintf("%v: trying again in %v", r.error, r.retryAfter)
}

func (r *retryAfterError) Cause() error {
	return r.error
}

func (r *retryAfterError) Unwrap() error {
	return r.error
}

// RetryAfterError returns a wrapped error that can be used by Calculator implementations
func RetryAfterError(err error, retryAfter time.Duration) error {
	if err == nil {
		err = errors.New("too many requests")
	}
	return &retryAfterError{
		error:      err,
		retryAfter: retryAfter,
	}
}

// IsRetryAfter returns true if the error or any of it's Cause's is an error
// returned by RetryAfterError. It also returns the associated Duration if possible.
func IsRetryAfter(err error) (retryAfter time.Duration, isRetryAfter bool) {
	liberrors.Walk(err, func(err error) bool {
		if r, ok := err.(*retryAfterError); ok {
			retryAfter, isRetryAfter = r.retryAfter, true
			return true
		}
		return false
	})
	return
}
