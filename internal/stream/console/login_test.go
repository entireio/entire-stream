package console

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
)

// loginCreds is a checkout's credentials whose token the test switches, as
// `entire login` would.
type loginCreds struct {
	mu        sync.Mutex
	token     string
	refreshes int
}

func (c *loginCreds) Token(context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token == "" {
		return "", fmt.Errorf("%w (exit status 1); run 'entire login', then start again", entireapi.ErrNotLoggedIn) // as entireapi says it
	}
	return c.token, nil
}

func (c *loginCreds) Target(context.Context) (string, string, error) {
	return "http://api", "repo", nil
}
func (c *loginCreds) RefreshTarget(context.Context) error { return nil }

func (c *loginCreds) RefreshToken(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshes++
	return nil
}

func (c *loginCreds) set(token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.token = token
}

// loginRig is a loginWait whose probe takes only "good" (or fails as
// netErr says), recording the tokens probed and the notices.
type loginRig struct {
	w      *loginWait
	creds  *loginCreds
	clock  *fakeClock
	mu     sync.Mutex
	probed []string
	said   []string
	netErr error
}

func newLoginRig(t *testing.T, token string) *loginRig {
	t.Helper()
	r := &loginRig{creds: &loginCreds{token: token}, clock: newFakeClock()}
	r.w = &loginWait{inner: r.creds, clock: r.clock, ctx: t.Context(),
		delay: func(n int) time.Duration { return time.Duration(n) * time.Second },
		probe: func(_ context.Context, token string) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.probed = append(r.probed, token)
			switch {
			case r.netErr != nil:
				return r.netErr
			case token != "good":
				return livestream.ErrTokenRefused
			}
			return nil
		},
		expired: func(noLogin bool) {
			if noLogin {
				r.note("no login")
			} else {
				r.note("expired")
			}
		},
		back: func() { r.note("back") },
	}
	return r
}

func (r *loginRig) note(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.said = append(r.said, s)
}

func (r *loginRig) got() (probed, said string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return fmt.Sprint(r.probed), fmt.Sprint(r.said)
}

// While the login is expired, every caller waits on one shared wait, told
// once; the wait returns only once a probe with the new token succeeded.
func TestLoginWaitReturnsOnlyAProvenToken(t *testing.T) {
	t.Parallel()
	r := newLoginRig(t, "stale")
	joined := make(chan struct{}, 2)
	r.w.joined = func() { joined <- struct{}{} }
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- r.w.RefreshToken(t.Context()) }()
	}
	<-joined
	<-joined
	r.clock.WaitForWaiters(t, 1) // the stale token was refused: it waits
	select {
	case err := <-results:
		t.Fatalf("returned with a refused token: %v", err)
	default:
	}
	r.creds.set("good") // entire login
	r.clock.Advance(time.Second)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if probed, said := r.got(); probed != "[stale good]" || said != "[expired back]" {
		t.Fatalf("probed %s, said %s (one shared wait: each token probed once)", probed, said)
	}
}

// No login at all (logged out) is told apart from a token the server
// refused, and the wait still returns once a login works.
func TestLoginWaitTellsNoLogin(t *testing.T) {
	t.Parallel()
	r := newLoginRig(t, "")
	done := make(chan error, 1)
	go func() { done <- r.w.RefreshToken(t.Context()) }()
	r.clock.WaitForWaiters(t, 1)
	r.creds.set("good")
	r.clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if probed, said := r.got(); probed != "[good]" || said != "[no login back]" {
		t.Fatalf("probed %s, said %s", probed, said)
	}
}

// A caller whose context ends stops waiting; the others go on waiting.
func TestLoginWaitHonoursEachCallersContext(t *testing.T) {
	t.Parallel()
	r := newLoginRig(t, "")
	ctx, cancel := context.WithCancel(t.Context())
	first := make(chan error, 1)
	go func() { first <- r.w.RefreshToken(ctx) }()
	r.clock.WaitForWaiters(t, 1)
	second := make(chan error, 1)
	go func() { second <- r.w.RefreshToken(t.Context()) }()
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled caller: %v", err)
	}
	r.creds.set("good")
	r.clock.Advance(time.Second)
	if err := <-second; err != nil {
		t.Fatalf("second caller: %v", err)
	}
}

// The network failing is not the login: no notice, the probe is retried.
func TestLoginWaitNetworkIsNotTheLogin(t *testing.T) {
	t.Parallel()
	r := newLoginRig(t, "good")
	r.netErr = errors.New("send request: connection refused")
	done := make(chan error, 1)
	go func() { done <- r.w.RefreshToken(t.Context()) }()
	r.clock.WaitForWaiters(t, 1)
	r.mu.Lock()
	r.netErr = nil
	r.mu.Unlock()
	r.clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if probed, said := r.got(); probed != "[good good]" || said != "[]" {
		t.Fatalf("probed %s, said %s", probed, said)
	}
}
