package agentrun

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// A failed git call's error says what git printed, not only its exit
// status, and what to do; not "resolve checkout", which its callers say.
func TestResolveCheckoutQuotesGitsError(t *testing.T) {
	dir := t.TempDir()
	// git looks no further up than the temporary folder: not in a checkout.
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(dir))
	_, err := ResolveCheckout(t.Context(), dir)
	if err == nil || !strings.Contains(err.Error(), "not a git repository") || !strings.HasPrefix(err.Error(), "run inside a git repository: ") {
		t.Fatalf("ResolveCheckout = %v, want what to do and git's own message", err)
	}
}

// gitInit makes a fresh checkout, with git's user and system configuration
// out of the way.
func gitInit(t *testing.T) string {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	dir := t.TempDir()
	if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("git init: %s %v", out, err)
	}
	return dir
}

// Runs started together in a fresh checkout all find the state directory
// not ignored yet: each waits for the others' lock instead of failing, and
// the rule is added once.
func TestConcurrentRunsAddTheExclusionOnce(t *testing.T) {
	dir := gitInit(t)
	const runs = 10
	errs := make(chan error, runs)
	var wg sync.WaitGroup
	for range runs {
		wg.Go(func() {
			co, err := ResolveCheckout(t.Context(), dir)
			if err == nil {
				err = co.ensureExcluded(t.Context(), StreamsDir+"/session.json", ExcludeRule, "# Live stream state (entire-stream)")
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("a run failed: %v", err)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, ".git", "info", "exclude"))
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(data), "\n"+ExcludeRule+"\n"); n != 1 {
		t.Errorf("info/exclude has the rule %d times, want once:\n%s", n, data)
	}
	if _, err := os.Stat(filepath.Join(dir, ".git", "info", excludeLock)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the lock is left behind: %v", err)
	}
}

// A lock nobody releases (a run killed while holding it) fails the run once
// the wait is over, naming the lock to remove.
func TestStaleExcludeLockFailsAfterTheWait(t *testing.T) {
	dir := gitInit(t)
	lock := filepath.Join(dir, ".git", "info", excludeLock)
	if err := os.MkdirAll(filepath.Dir(lock), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lock, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	defer func(w time.Duration) { lockWait = w }(lockWait)
	lockWait = 200 * time.Millisecond
	co, err := ResolveCheckout(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = co.ensureExcluded(t.Context(), StreamsDir+"/session.json", ExcludeRule, "# Live stream state (entire-stream)")
	if err == nil || !strings.Contains(err.Error(), "stale lock") || !strings.Contains(err.Error(), excludeLock) {
		t.Fatalf("ensureExcluded with a stale lock = %v, want an error naming the lock", err)
	}
	if d := time.Since(start); d < lockWait {
		t.Errorf("gave up after %v, before the %v wait", d, lockWait)
	}
}
