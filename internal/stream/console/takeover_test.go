package console

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// registerAPI answers host/register from a script: each call the next
// error (nil: accepted), the last repeating.
type registerAPI struct {
	fakeAPI

	answers []error
	calls   int
}

func (a *registerAPI) RegisterHost(context.Context, string, livestream.HostRegister) (livestream.HostRegistration, error) {
	err := a.answers[min(a.calls, len(a.answers)-1)]
	a.calls++
	return livestream.HostRegistration{}, err
}

func runningOn(machine string) error {
	return &livestream.HostError{StatusCode: 409, Code: livestream.CodeAlreadyRunning, Machine: machine}
}

// stepClock is a clock whose waits pass at once, moving it on: takeover
// runs in the test's goroutine.
type stepClock struct{ now time.Time }

func (c *stepClock) Now() time.Time { return c.now }

func (c *stepClock) After(d time.Duration) <-chan time.Time {
	c.now = c.now.Add(d)
	ch := make(chan time.Time, 1)
	ch <- c.now
	return ch
}

// takeoverRig runs takeover, 5 s between registrations, and returns its
// result, the registrations and the time it waited.
func takeoverRig(t *testing.T, answers ...error) (registered bool, f *Failure, calls int, waited time.Duration) {
	t.Helper()
	api := &registerAPI{answers: answers}
	c := &stepClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	start := c.now
	registered, f, err := takeover(t.Context(), api, c, func(int) time.Duration { return 5 * time.Second }, c.now.Add(24*time.Hour), testSession,
		livestream.HostRegister{HostID: testHostID, Machine: testMachine})
	if err != nil {
		t.Fatal(err)
	}
	return registered, f, api.calls, c.now.Sub(start)
}

// A crashed host on this machine: registering again until entire-api marks
// it offline, then the session is this host's.
func TestTakeoverWaitsForTheCrashedHost(t *testing.T) {
	t.Parallel()
	registered, f, calls, waited := takeoverRig(t, runningOn(testMachine), runningOn(testMachine), nil)
	if !registered || f != nil || calls != 3 || waited != 15*time.Second {
		t.Fatalf("registered %v, refusal %+v, %d calls in %s", registered, f, calls, waited)
	}
}

// Another machine's host is no crash: refused at once.
func TestTakeoverStopsAtAnotherMachine(t *testing.T) {
	t.Parallel()
	registered, f, calls, _ := takeoverRig(t, runningOn(testOther))
	if registered || f == nil || f.Machine != testOther || calls != 1 {
		t.Fatalf("registered %v, refusal %+v, %d calls", registered, f, calls)
	}
}

// The wait is bounded: a host entire-api never lets go of is refused.
func TestTakeoverIsBounded(t *testing.T) {
	t.Parallel()
	registered, f, _, waited := takeoverRig(t, runningOn(testMachine))
	if registered || f == nil || f.Kind != FailAlreadyRunning || waited < takeoverWait || waited > takeoverWait+5*time.Second {
		t.Fatalf("registered %v, refusal %+v after %s", registered, f, waited)
	}
}

// The takeover ends by the limit it is given (the command's wait for the
// handshake, less a margin), the last wait cut to fit: the command never
// gives up on a host that is still waiting.
func TestTakeoverStopsAtTheStartLimit(t *testing.T) {
	t.Parallel()
	api := &registerAPI{answers: []error{runningOn(testMachine)}}
	c := &stepClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	start := c.now
	registered, f, err := takeover(t.Context(), api, c, func(int) time.Duration { return 100 * time.Second }, start.Add(30*time.Second), testSession,
		livestream.HostRegister{HostID: testHostID, Machine: testMachine})
	if err != nil {
		t.Fatal(err)
	}
	if waited := c.now.Sub(start); registered || f == nil || waited != 30*time.Second || api.calls != 1 {
		t.Fatalf("registered %v, refusal %+v after %s and %d calls, want the refusal at the limit (30s)", registered, f, waited, api.calls)
	}
}

// claimRig runs claimSession, 5 s between registrations, and returns its
// result, the registrations, the time it waited and the notices.
func claimRig(t *testing.T, ranHere bool, answers ...error) (registered bool, f *Failure, calls int, waited time.Duration, notices []string) {
	t.Helper()
	api := &registerAPI{answers: answers}
	c := &stepClock{now: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)}
	start := c.now
	registered, f, err := claimSession(t.Context(), api, c, func(int) time.Duration { return 5 * time.Second }, c.now.Add(24*time.Hour), testSession,
		livestream.HostRegister{HostID: testHostID, Machine: testMachine}, ranHere, func(s string) { notices = append(notices, s) })
	if err != nil {
		t.Fatal(err)
	}
	return registered, f, api.calls, c.now.Sub(start), notices
}

// A host online on this machine's name, when no host of the session left
// anything here, is another machine of the same name: refused at once, no
// wait.
func TestClaimSameNameNoLocalHost(t *testing.T) {
	t.Parallel()
	registered, f, calls, waited, notices := claimRig(t, false, runningOn(testMachine), nil)
	if registered || f == nil || f.Kind != FailAlreadyRunning || f.Machine != testMachine || calls != 1 || waited != 0 || notices != nil {
		t.Fatalf("registered %v, refusal %+v, %d calls in %s, notices %q", registered, f, calls, waited, notices)
	}
}

// This machine's crashed host (it left its socket or entry): waited out,
// the terminal told once however many registrations it takes.
func TestClaimTakesOverACrashedLocalHost(t *testing.T) {
	t.Parallel()
	registered, f, calls, waited, notices := claimRig(t, true, runningOn(testMachine), runningOn(testMachine), runningOn(testMachine), nil)
	if !registered || f != nil || calls != 4 || waited != 15*time.Second || len(notices) != 1 || notices[0] != noticeTakeover {
		t.Fatalf("registered %v, refusal %+v, %d calls in %s, notices %q", registered, f, calls, waited, notices)
	}
}

// What a host leaves here when it doesn't end as a host does, its socket or
// its registry entry, is the sign its session's next host looks for.
func TestHostRanHere(t *testing.T) {
	dir := runDirIn(t)
	if hostRanHere(testSession) {
		t.Fatal("nothing here, but a host ran")
	}
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, PID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	if !hostRanHere(testSession) || hostRanHere("another session") {
		t.Fatal("its registry entry is no sign")
	}
	unregisterHost(testSession)
	if err := os.WriteFile(socketPath(dir, testSession), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if !hostRanHere(testSession) {
		t.Fatal("its socket is no sign")
	}
}

// runDirIn makes the per-user folder's parent a test folder (no socket
// listens in these tests: its path may be long).
func runDirIn(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP", "XDG_RUNTIME_DIR"} {
		t.Setenv(name, base)
	}
	dir, err := runDir()
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// An entry is a running host only while a host holds its socket's lock:
// its pid running alone may be another process that reused it.
func TestFindHostNeedsItsLockHeld(t *testing.T) {
	socket := socketPath(runDirIn(t), testSession)
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, Socket: socket, PID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	if HostRunsHere(testSession) {
		t.Fatal("a running pid without the lock held is a host")
	}
	release, err := claimSocket(socket)
	if err != nil {
		t.Fatal(err)
	}
	if !HostRunsHere(testSession) {
		t.Fatal("the lock held, but no host")
	}
	release()
	if HostRunsHere(testSession) {
		t.Fatal("the lock released, still a host")
	}
}

// A host that found its crashed predecessor's traces and leaves without
// taking the session over (Ctrl-C during the wait) keeps its entry: the
// next one still waits for the crashed host, not refused at once.
func TestLeaveRegistryKeepsTheTraceUntilTakenOver(t *testing.T) {
	runDirIn(t)
	if err := registerHost(hostEntry{Session: testSession, Program: claudeNames.Program, PID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	leaveRegistry(testSession, true)
	if !hostRanHere(testSession) {
		t.Fatal("an unclaimed takeover removed the trace")
	}
	leaveRegistry(testSession, false)
	if hostRanHere(testSession) {
		t.Fatal("a host that took the session over left its entry")
	}
}
