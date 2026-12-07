//go:build unix

package agentrun

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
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
