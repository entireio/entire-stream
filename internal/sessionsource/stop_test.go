package sessionsource

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// neverOpens is a transcript whose open always fails, as one an agent keeps
// renaming over (Windows) or that is not there yet.
func neverOpens(t *testing.T) Transcript {
	t.Helper()
	tr := fileTranscript(writeTemp(t, readFixture(t, fixtures[0])))
	tr.Open = func() (*os.File, error) { return nil, errors.New("session.jsonl changed while opening") }
	return tr
}

// resetInBackground starts s.ResetTo(1), which waits for the transcript, and
// returns its result's channel once it has failed to open a few times.
func resetInBackground(s *source) <-chan error {
	done := make(chan error, 1)
	go func() { done <- s.ResetTo(1) }()
	time.Sleep(3 * openRetry)
	return done
}

// waitReturn waits a moment for ResetTo's result: it must not wait out s.wait.
func waitReturn(t *testing.T, what string, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Second):
		t.Fatalf("%s: ResetTo still waits for the transcript", what)
		return nil
	}
}

// A ResetTo waiting for a transcript it can't open gives up at once when the
// session stops (abort), and doesn't hold up close meanwhile.
func TestResetToWaitStopsWithTheSession(t *testing.T) {
	t.Parallel()
	s := newTestSource(t, neverOpens(t))
	s.wait = time.Minute
	done := resetInBackground(s)
	s.abort()
	if err := waitReturn(t, "aborted", done); !errors.Is(err, errStopped) || !errors.Is(err, livestream.ErrStopped) {
		t.Fatalf("ResetTo after abort: %v, want errStopped, a livestream.ErrStopped", err)
	}

	s = newTestSource(t, neverOpens(t))
	s.wait = time.Minute
	done = resetInBackground(s)
	closed := make(chan struct{})
	go func() { s.close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("close waited for ResetTo's wait")
	}
	if err := waitReturn(t, "closed", done); !errors.Is(err, errStopped) {
		t.Fatalf("ResetTo after close: %v, want errStopped", err)
	}
}

// staticCredentials is a token and a target that are never used: the
// stream is not started.
type staticCredentials struct{}

func (staticCredentials) Token(context.Context) (string, error) { return "tok", nil }
func (staticCredentials) Target(context.Context) (string, string, error) {
	return "http://127.0.0.1:1", "repo", nil
}
func (staticCredentials) RefreshToken(context.Context) error  { return nil }
func (staticCredentials) RefreshTarget(context.Context) error { return nil }

// Start, while the client reads the transcript from the start and it can't
// be opened, returns soon after its context ends, not after the wait.
func TestStartStopsWaitingWhenCancelled(t *testing.T) {
	t.Parallel()
	client := livestream.NewClient(livestream.Config{Credentials: staticCredentials{}, StateDir: t.TempDir()})
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(3*openRetry, cancel)
	start := time.Now()
	_, err := NewStarter(client, Options{}).Start(ctx, neverOpens(t))
	if err == nil {
		t.Fatal("Start succeeded with a transcript that can't be opened")
	}
	if d := time.Since(start); d >= rewriteWait {
		t.Fatalf("Start returned after %v, waiting out the open's %v", d, rewriteWait)
	}
}
