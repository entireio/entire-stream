package agentrun

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func fired(c <-chan struct{}, within time.Duration) bool {
	select {
	case <-c:
		return true
	case <-time.After(within):
		return false
	}
}

// A request `entire stream stop` writes reaches the attach watching the
// session: close and stop each fire once, and the file is consumed.
// stateRepo is a checkout with its stream state folder, as an attach makes.
func stateRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repo, StreamsDir), 0o700); err != nil {
		t.Fatal(err)
	}
	return repo
}

func TestRequests(t *testing.T) {
	repo := stateRepo(t)
	const id = "f6f6f6f6-f6f6-4f6f-8f6f-f6f6f6f6f6f6"
	closing, stopping := watchRequests(t.Context(), repo, id, 10*time.Millisecond)
	if fired(closing, 50*time.Millisecond) || fired(stopping, 0) {
		t.Fatal("fired with no request")
	}
	if err := sendRequest(repo, id, requestClose); err != nil {
		t.Fatal(err)
	}
	if !fired(closing, 2*time.Second) {
		t.Fatal("close request not seen")
	}
	path, err := requestPath(repo, id)
	if err != nil {
		t.Fatal(err)
	}
	waitGone := func() {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if _, err := os.Stat(path); os.IsNotExist(err) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("request file not consumed")
			}
		}
	}
	waitGone()
	if err := sendRequest(repo, id, requestStop); err != nil {
		t.Fatal(err)
	}
	if !fired(stopping, 2*time.Second) {
		t.Fatal("stop request not seen")
	}
	waitGone()
}

// A request left by an earlier attach (one that exited before reading it)
// is cleared before a new attach watches, so it can't stop it at once.
func TestStaleRequestCleared(t *testing.T) {
	repo := stateRepo(t)
	const id = "a7a7a7a7-a7a7-4a7a-8a7a-a7a7a7a7a7a7"
	if err := sendRequest(repo, id, requestStop); err != nil {
		t.Fatal(err)
	}
	clearRequest(repo, id)
	_, stopping := watchRequests(t.Context(), repo, id, 10*time.Millisecond)
	if fired(stopping, 100*time.Millisecond) {
		t.Fatal("a stale request stopped the new attach")
	}
}

// An ID that can't be a file name is refused, never written as a path.
func TestRequestRefusesABadID(t *testing.T) {
	repo := stateRepo(t)
	if err := sendRequest(repo, "../x", requestStop); err == nil {
		t.Fatal("a bad ID was taken")
	}
	if matches, _ := filepath.Glob(filepath.Join(repo, StreamsDir, "*")); len(matches) != 0 { //nolint:errcheck // pattern is fine
		t.Fatalf("wrote %v", matches)
	}
}
