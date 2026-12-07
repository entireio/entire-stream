//go:build unix

package agentrun

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ancestorMark is on the command line of the sh the ancestor test runs its
// helper under.
const ancestorMark = "own-ancestor-mark"

// The helper, run by a sh whose command line carries the mark (": mark"
// after it keeps that sh alive as the helper's parent), finds that sh.
func TestAncestorPIDFindsTheNamedAncestor(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "sh", "-c", os.Args[0]+" -test.run=^TestAncestorHelper$; : "+ancestorMark)
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_ANCESTOR=1")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("helper: %v\n%s", err, out)
	}
	got := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	if want := strconv.Itoa(cmd.Process.Pid); got != want {
		t.Fatalf("AncestorPID(mark) = %s, want the sh's pid %s", got, want)
	}
}

func TestAncestorHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_ANCESTOR") != "1" {
		t.Skip("run by TestAncestorPIDFindsTheNamedAncestor")
	}
	fmt.Println(AncestorPID(context.Background(), func(args string) bool { return strings.Contains(args, ancestorMark) }))
}

func TestAncestorPIDNoneMatches(t *testing.T) {
	if got := AncestorPID(t.Context(), func(string) bool { return false }); got != 0 {
		t.Fatalf("AncestorPID(none) = %d, want 0", got)
	}
}

// fakeAgentName is the program name the window test's processes run as.
const fakeAgentName = "fakeagent"

// startFakeAgent runs the test binary as fakeAgentName (a link to it,
// TestSleepHelper) in dir with extra arguments; it is killed and reaped
// at cleanup (an unreaped zombie still reads as running).
func startFakeAgent(t *testing.T, dir string, extra ...string) int {
	t.Helper()
	link := filepath.Join(t.TempDir(), fakeAgentName)
	if err := os.Symlink(os.Args[0], link); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), link, append([]string{"-test.run=^TestSleepHelper$"}, extra...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_SLEEP=1")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) //nolint:errcheck // it may have exited
	return cmd.Process.Pid
}

func TestSleepHelper(t *testing.T) {
	if os.Getenv("ENTIRE_TEST_SLEEP") != "1" {
		t.Skip("run by startFakeAgent")
	}
	time.Sleep(time.Minute)
}

func TestWindowPIDFindsTheAgentsWindowInAFolder(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	isAgent := func(args string) bool {
		words := strings.Fields(args)
		return len(words) > 0 && filepath.Base(words[0]) == fakeAgentName && !slices.Contains(words, "serve")
	}
	if _, err := WindowPID(t.Context(), isAgent, a); !errors.Is(err, ErrNoWindow) {
		t.Fatalf("no window: err = %v, want ErrNoWindow", err)
	}
	inA := startFakeAgent(t, a)
	startFakeAgent(t, b)
	startFakeAgent(t, a, "serve") // the agent's service: not a window
	waitForArgs(t, inA, fakeAgentName)
	if pid, err := WindowPID(t.Context(), isAgent, a); err != nil || pid != inA {
		t.Fatalf("WindowPID(a) = %d, %v; want %d", pid, err, inA)
	}
	waitForArgs(t, startFakeAgent(t, a), fakeAgentName)
	if _, err := WindowPID(t.Context(), isAgent, a); !errors.Is(err, ErrSeveralWindows) {
		t.Fatalf("two windows: err = %v, want ErrSeveralWindows", err)
	}
}

// waitForArgs waits until ps shows pid running name (after its exec).
func waitForArgs(t *testing.T, pid int, name string) {
	t.Helper()
	for range 100 {
		if _, args, err := parentOf(t.Context(), pid); err == nil && strings.Contains(args, name) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("process %d never showed %s", pid, name)
}

// ps writes lstart in the locale's words ("lun. 7 déc.", "Mo. 7 Dez."):
// ProcessStart reads it whatever the user's locale.
func TestProcessStartInAnyLocale(t *testing.T) {
	want, err := ProcessStart(t.Context(), os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	for _, locale := range []string{"fr_FR.UTF-8", "de_DE.UTF-8", "ja_JP.UTF-8"} {
		t.Setenv("LC_ALL", locale)
		t.Setenv("LC_TIME", locale)
		if got, err := ProcessStart(t.Context(), os.Getpid()); err != nil || got != want {
			t.Errorf("%s: ProcessStart = %d, %v; want %d", locale, got, err, want)
		}
	}
}
