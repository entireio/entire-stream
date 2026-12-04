//go:build unix

package claude

import (
	"errors"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// catchSignals keeps sig from killing the test process while a test sends
// it to itself.
func catchSignals(t *testing.T, sig ...os.Signal) {
	t.Helper()
	ch := make(chan os.Signal, 8)
	signal.Notify(ch, sig...)
	t.Cleanup(func() { signal.Stop(ch) })
}

// waitFile waits until path exists.
func waitFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not appear", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// runAsync runs `entire stream claude` with r's arguments in the background.
func runAsync(t *testing.T, r streamtest.FakeRun, term *streamtest.SyncBuffer) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- Run(t.Context(), r.Args, strings.NewReader(""), term, term) }()
	return done
}

// A SIGTERM or SIGHUP during the wind-down after claude exited stops it at
// once, without waiting for the settle or the final flush, and so does a
// second Ctrl-C (the first closes the session): the stream stays open, and
// claude's exit code is kept.
func TestSignalDuringWindDownStopsPromptly(t *testing.T) {
	for _, sigs := range [][]syscall.Signal{{syscall.SIGINT, syscall.SIGINT}, {syscall.SIGTERM}, {syscall.SIGHUP}} {
		sig := sigs[0]
		t.Run(sig.String(), func(t *testing.T) {
			catchSignals(t, sig)
			dir := streamtest.Checkout(t)
			exited := filepath.Join(t.TempDir(), "exited")
			// Nothing acks: the final flush would wait for Config.FinalFlush.
			r := streamtest.WritingClaude(t, dir, "http://127.0.0.1:1", `printf '%s\n' "$LINE" > "$TRANSCRIPT"
touch '`+exited+`'
exit 5
`)
			var term streamtest.SyncBuffer
			done := runAsync(t, r, &term)
			waitFile(t, exited)
			wait := 200 * time.Millisecond // claude has exited: the wind-down runs
			if sig == syscall.SIGINT {
				wait = agentrun.InterruptGrace + 100*time.Millisecond // sooner, it is taken for the Ctrl-C that quit claude
			}
			time.Sleep(wait)
			for i, sig := range sigs {
				if i > 0 {
					time.Sleep(agentrun.InterruptGrace + 300*time.Millisecond) // sooner, it is the first press doubled
				}
				if err := syscall.Kill(os.Getpid(), sig); err != nil {
					t.Fatal(err)
				}
			}
			sent := time.Now()
			var err error
			select {
			case err = <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("entire stream claude did not return")
			}
			if took := time.Since(sent); took > 2*time.Second {
				t.Errorf("returned %v after the signal, want promptly\n%s", took, term.String())
			}
			var exit *agentrun.ExitCodeError
			if !errors.As(err, &exit) || exit.Code != 5 {
				t.Errorf("err = %v, want claude's exit code 5", err)
			}
			// Left open, though claude exited: a problem, so the terminal hears of it.
			// (After a Ctrl-C, the terminal first hears it winds the session up.)
			if out := term.String(); !strings.Contains(out, "session ") || !strings.Contains(out, ": open") || !strings.Contains(out, "\ndetails: ") {
				t.Errorf("summary does not report the stream open with events unacked:\n%s", out)
			}
		})
	}
}

// While claude runs, the first SIGTERM or SIGHUP is forwarded to it; a
// second one kills a claude that ignored the first.
func TestSecondTerminationSignalKillsClaude(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		t.Run(sig.String(), func(t *testing.T) {
			catchSignals(t, sig)
			dir := streamtest.Checkout(t)
			tmp := t.TempDir()
			started, pidFile := filepath.Join(tmp, "started"), filepath.Join(tmp, "pid")
			got := filepath.Join(tmp, "got")
			r := streamtest.WritingClaude(t, dir, "http://127.0.0.1:1", `echo $$ > '`+pidFile+`'
trap 'echo '"`+sig.String()+`"' >> '`+got+`'' TERM HUP
touch '`+started+`'
while :; do sleep 0.05; done
`)
			t.Cleanup(func() { // never leave the fake claude running
				if data, err := os.ReadFile(pidFile); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
						_ = syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck // it may have exited already
					}
				}
			})
			var term streamtest.SyncBuffer
			done := runAsync(t, r, &term)
			waitFile(t, started)
			if err := syscall.Kill(os.Getpid(), sig); err != nil {
				t.Fatal(err)
			}
			waitFile(t, got) // forwarded, and ignored
			select {
			case err := <-done:
				t.Fatalf("returned after one %v: %v", sig, err)
			case <-time.After(300 * time.Millisecond):
			}
			if err := syscall.Kill(os.Getpid(), sig); err != nil {
				t.Fatal(err)
			}
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				t.Fatalf("a second %v did not end claude\n%s", sig, term.String())
			}
			var exit *agentrun.ExitCodeError
			if !errors.As(err, &exit) || exit.Code != 128+int(syscall.SIGKILL) {
				t.Errorf("err = %v, want claude killed (137)", err)
			}
		})
	}
}

// A Ctrl-C pressed again just after the agent quit on the first one
// doesn't leave the stream open: the session is closed as usual.
func TestCtrlCJustAfterExitStillCloses(t *testing.T) {
	catchSignals(t, syscall.SIGINT)
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	exited := filepath.Join(t.TempDir(), "exited")
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
sleep 0.5
touch '`+exited+`'
exit 0
`)
	var term streamtest.SyncBuffer
	done := runAsync(t, r, &term)
	waitFile(t, exited)
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("err = %v\n%s", err, term.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatal("entire stream claude did not return")
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v", ids)
	}
	if got := in.Stored(ids[0]); len(got) == 0 || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session closed\n%s", got, term.String())
	}
}

// One Ctrl-C after the grace, while the session's close is still on its
// way (a slow server), lets the close finish: the session ends closed,
// not open with nothing following it.
func TestCtrlCDuringTheCloseLetsItFinish(t *testing.T) {
	catchSignals(t, syscall.SIGINT)
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.DelayClose(3 * time.Second) // well within the final flush's 5 s
	exited := filepath.Join(t.TempDir(), "exited")
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
sleep 0.5
touch '`+exited+`'
exit 0
`)
	var term streamtest.SyncBuffer
	done := runAsync(t, r, &term)
	waitFile(t, exited)
	time.Sleep(agentrun.InterruptGrace + 300*time.Millisecond) // the close is held back now
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("err = %v\n%s", err, term.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatal("entire stream claude did not return")
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v", ids)
	}
	if got := in.Stored(ids[0]); len(got) == 0 || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session closed\n%s", got, term.String())
	}
	if out := term.String(); strings.Contains(out, ": open") {
		t.Errorf("summary reports the session open:\n%s", out)
	}
}
