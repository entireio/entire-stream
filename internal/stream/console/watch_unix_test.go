//go:build unix

package console

import "testing"

// A watcher that can't start is an error for startWatcher to say, not a
// silent loss of the backstop.
func TestLaunchWatcherReportsAFailure(t *testing.T) {
	t.Parallel()
	if err := launchWatcher("/nonexistent/entire-stream", 12345); err == nil {
		t.Fatal("a watcher that can't start reported nothing")
	}
}
