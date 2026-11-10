package streamcmd

import (
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	// notifyEvery is the least time between two desktop notifications.
	notifyEvery = time.Minute
	// notifyTimeout bounds running the notifier.
	notifyTimeout = 5 * time.Second
	// notifyTitle is every desktop notification's title.
	notifyTitle = "Entire: also editing"
)

// desktop shows heads-up lines as desktop notifications, at most one per
// notifyEvery: lines that come sooner wait and are counted in the next
// one. The text is passed to the notifier as arguments, never as code.
type desktop struct {
	goos   string
	run    func(ctx context.Context, name string, args ...string) error
	now    func() time.Time
	report func(string)

	mu      sync.Mutex
	last    time.Time
	waiting []string
	failed  bool // a failure was reported
}

// newDesktop is the desktop of this system; nil where there is no
// notifier (neither macOS nor Linux).
func newDesktop(report func(string)) *desktop {
	if _, _, ok := notifyCommand(runtime.GOOS, "", ""); !ok {
		return nil
	}
	return &desktop{goos: runtime.GOOS, run: notifyRun, now: time.Now, report: report}
}

// show queues lines and shows them now unless one was shown within
// notifyEvery.
func (d *desktop) show(ctx context.Context, lines ...string) {
	d.mu.Lock()
	d.waiting = append(d.waiting, lines...)
	d.mu.Unlock()
	d.flush(ctx)
}

// flush shows the waiting lines, if notifyEvery has passed: the first, and
// how many more. Cancelling ctx stops the notifier (the run is ending: its
// waiting lines are dropped, they are in the status log).
func (d *desktop) flush(ctx context.Context) {
	d.mu.Lock()
	if ctx.Err() != nil || len(d.waiting) == 0 || (!d.last.IsZero() && d.now().Sub(d.last) < notifyEvery) {
		d.mu.Unlock()
		return
	}
	body := d.waiting[0]
	if more := len(d.waiting) - 1; more > 0 {
		body += fmt.Sprintf(" (and %d more)", more)
	}
	d.waiting, d.last = nil, d.now()
	d.mu.Unlock()
	name, args, _ := notifyCommand(d.goos, notifyTitle, body)
	runCtx, cancel := context.WithTimeout(ctx, notifyTimeout)
	defer cancel()
	// A notifier stopped because the run ends is no failure.
	if err := d.run(runCtx, name, args...); err != nil && ctx.Err() == nil {
		d.mu.Lock()
		failed := d.failed
		d.failed = true
		d.mu.Unlock()
		if !failed {
			d.report(fmt.Sprintf("heads-up: cannot show a desktop notification (%s): %v", name, err))
		}
	}
}

// notifyCommand is the notifier of goos and its arguments: macOS runs an
// AppleScript that reads the title and body from its arguments (argv), so
// neither is ever read as script; Linux runs notify-send. ok is false
// elsewhere.
func notifyCommand(goos, title, body string) (name string, args []string, ok bool) {
	switch goos {
	case "darwin":
		return "osascript", []string{
			"-e", "on run argv",
			"-e", "display notification (item 2 of argv) with title (item 1 of argv)",
			"-e", "end run",
			title, body,
		}, true
	case "linux":
		// notify-send's body is markup: <, > and & are escaped.
		return "notify-send", []string{"--app-name=Entire", "--", title, markup.Replace(body)}, true
	}
	return "", nil, false
}

// notifyRun runs the notifier (a variable: tests never show one).
var notifyRun = runNotifier

// markup escapes text for a notification body that reads markup.
var markup = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

func runNotifier(ctx context.Context, name string, args ...string) error {
	if err := exec.CommandContext(ctx, name, args...).Run(); err != nil { //nolint:gosec // a fixed notifier; the text is its arguments
		return fmt.Errorf("run %s: %w", name, err)
	}
	return nil
}
