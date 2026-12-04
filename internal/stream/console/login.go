package console

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
)

// loginWait is the console's credentials: the checkout's, with a
// RefreshToken that returns only once a probe call with the new token
// succeeded. livestream calls RefreshToken after a 401 and stops a stream
// for good at a second 401 in a row, so it must never get a token that
// isn't proven: while the login is expired the transcript streams, the
// host's calls and its heartbeat all wait here, and resume with the same
// seqs once `entire login` worked. Concurrent callers share one wait; each
// caller's context still ends its own wait (Stop, the end's bound).
type loginWait struct {
	inner livestream.Credentials
	// probe calls entire-api with token, as given (no refresh): nil once the
	// server takes it, livestream.ErrTokenRefused for a 401.
	probe func(ctx context.Context, token string) error
	// delay is the wait before probe n (1-based): the stream's retry delay.
	delay func(n int) time.Duration
	clock clock
	// expired tells the host the login stopped working, noLogin when there
	// is no login at all (never logged in, or logged out) rather than one
	// the server refused; back that it works again (both from the wait's
	// goroutine).
	expired func(noLogin bool)
	back    func()
	ctx     context.Context // the wrapper's life: the shared wait's
	// joined, when set (tests), runs as a caller joins the wait.
	joined func()

	mu   sync.Mutex
	wait *sharedWait
}

type sharedWait struct {
	done chan struct{}
	err  error
}

var _ livestream.Credentials = (*loginWait)(nil)

func (w *loginWait) Token(ctx context.Context) (string, error) {
	return w.inner.Token(ctx) //nolint:wrapcheck // the checkout's own
}

func (w *loginWait) Target(ctx context.Context) (string, string, error) {
	return w.inner.Target(ctx) //nolint:wrapcheck // as above
}

func (w *loginWait) RefreshTarget(ctx context.Context) error {
	return w.inner.RefreshTarget(ctx) //nolint:wrapcheck // as above
}

// RefreshToken drops the cached token and returns once a fresh one works:
// a probe with it succeeded. Callers share one wait.
func (w *loginWait) RefreshToken(ctx context.Context) error {
	w.mu.Lock()
	sw := w.wait
	if sw == nil {
		sw = &sharedWait{done: make(chan struct{})}
		w.wait = sw
		go w.run(sw)
	}
	w.mu.Unlock()
	if w.joined != nil {
		w.joined()
	}
	select {
	case <-sw.done:
		return sw.err
	case <-ctx.Done():
		return fmt.Errorf("wait for the login: %w", ctx.Err())
	}
}

func (w *loginWait) run(sw *sharedWait) {
	err := w.waitForLogin()
	w.mu.Lock()
	w.wait = nil
	w.mu.Unlock()
	sw.err = err
	close(sw.done)
}

// waitForLogin refreshes and probes the token until the server takes it,
// paced by delay. The first time the login itself fails (no token, or the
// server refused it) it tells expired; when it works again after that,
// back. The network failing is not the login: it waits without a word.
func (w *loginWait) waitForLogin() error {
	said := false
	for n := 1; ; n++ {
		login, err := w.try()
		if err == nil {
			if said {
				w.back()
			}
			return nil
		}
		if w.ctx.Err() != nil {
			return fmt.Errorf("wait for the login: %w", w.ctx.Err())
		}
		if login && !said {
			said = true
			w.expired(errors.Is(err, entireapi.ErrNotLoggedIn))
		}
		select {
		case <-w.clock.After(w.delay(n)):
		case <-w.ctx.Done():
			return fmt.Errorf("wait for the login: %w", w.ctx.Err())
		}
	}
}

// try refreshes the token and probes it; login is whether a failure is
// the login's (no token, or refused) rather than the network's.
func (w *loginWait) try() (login bool, err error) {
	if err := w.inner.RefreshToken(w.ctx); err != nil {
		return true, err //nolint:wrapcheck // only classified
	}
	token, err := w.inner.Token(w.ctx)
	if err != nil {
		return true, err //nolint:wrapcheck // as above
	}
	err = w.probe(w.ctx, token)
	return errors.Is(err, livestream.ErrTokenRefused), err
}
