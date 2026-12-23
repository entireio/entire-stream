package agentrun

import (
	"context"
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
	closing, stopping := watchRequests(t.Context(), repo, id, "run-1", 10*time.Millisecond)
	if fired(closing, 50*time.Millisecond) || fired(stopping, 0) {
		t.Fatal("fired with no request")
	}
	if err := sendRequest(repo, id, "run-1", requestClose); err != nil {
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
	if err := sendRequest(repo, id, "run-1", requestStop); err != nil {
		t.Fatal(err)
	}
	if !fired(stopping, 2*time.Second) {
		t.Fatal("stop request not seen")
	}
	waitGone()
}

// A request names the run of the attach it is for (from the session lock's
// record): one for an earlier attach of the session is ignored and removed,
// never acted on, and one for this run counts even if it was written before
// this attach began to look (a stop right after the attach claimed the
// session, before it watched).
func TestRequestsForThisRunOnly(t *testing.T) {
	repo := stateRepo(t)
	const id = "a7a7a7a7-a7a7-4a7a-8a7a-a7a7a7a7a7a7"
	if err := sendRequest(repo, id, "run-old", requestStop); err != nil {
		t.Fatal(err)
	}
	// One attach watches a session at a time: this one's watch ends before
	// the next attach's below.
	ctx, cancel := context.WithCancel(t.Context())
	_, stopping := watchRequests(ctx, repo, id, "run-new", 10*time.Millisecond)
	if fired(stopping, 100*time.Millisecond) {
		t.Fatal("an earlier attach's request stopped this one")
	}
	if path, _ := requestPath(repo, id); fileExists(path) { //nolint:errcheck // the ID is fine
		t.Fatal("an earlier attach's request was left")
	}
	cancel()
	time.Sleep(50 * time.Millisecond) // its watch has seen ctx end
	if err := sendRequest(repo, id, "run-early", requestClose); err != nil {
		t.Fatal(err)
	}
	closing, _ := watchRequests(t.Context(), repo, id, "run-early", 10*time.Millisecond)
	if !fired(closing, 2*time.Second) {
		t.Fatal("a request written before the attach looked was lost")
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// An ID that can't be a file name is refused, never written as a path.
func TestRequestRefusesABadID(t *testing.T) {
	repo := stateRepo(t)
	if err := sendRequest(repo, "../x", "run-1", requestStop); err == nil {
		t.Fatal("a bad ID was taken")
	}
	if matches, _ := filepath.Glob(filepath.Join(repo, StreamsDir, "*")); len(matches) != 0 { //nolint:errcheck // pattern is fine
		t.Fatalf("wrote %v", matches)
	}
}
