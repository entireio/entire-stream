//go:build darwin || linux

package agentrun

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// fakeInhibitor puts a fake of this OS's inhibitor first on PATH; it
// records "<pid> <args>" in the file returned, then sleeps.
func fakeInhibitor(t *testing.T) string {
	t.Helper()
	tool := map[string]string{darwinOS: "caffeinate", linuxOS: "systemd-inhibit"}[runtime.GOOS]
	record := filepath.Join(t.TempDir(), "awake")
	fake := streamtest.Script(t, tool, `echo "$$ $*" >> '`+record+`'`+"\nexec sleep 30\n")
	t.Setenv("PATH", filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
	return record
}

// inhibitorPID waits for the fake inhibitor's start and returns its pid
// and arguments.
func inhibitorPID(t *testing.T, record string) (int, string) {
	t.Helper()
	var line string
	streamtest.WaitFor(t, "the inhibitor", func() bool {
		data, err := os.ReadFile(record)
		line = strings.TrimSpace(string(data))
		return err == nil && line != ""
	})
	pidText, args, _ := strings.Cut(line, " ")
	pid, err := strconv.Atoi(pidText)
	if err != nil || strings.Contains(line, "\n") {
		t.Fatalf("started %q: want one inhibitor", line)
	}
	return pid, args
}

// The host keeps the machine awake from a turn's start to its end.
func TestHostKeepsAwakeDuringATurn(t *testing.T) {
	r := startHost(t, streamtest.ConsoleOptions{}, false)
	record := fakeInhibitor(t)
	r.driver.emit(Report{Kind: ReportTurnStart})
	pid, _ := inhibitorPID(t, record)
	r.driver.emit(Report{Kind: ReportTurnEnd, Reason: TurnCompleted})
	streamtest.WaitFor(t, "the inhibitor to stop", func() bool { return !processRunning(pid) })
}

// While a turn runs the machine doesn't idle-sleep: the inhibitor starts
// with the turn and is stopped (and waited for) at its end.
func TestKeepAwakeDuringTurns(t *testing.T) {
	record := fakeInhibitor(t)
	a := newKeepAwake("Claude", func(string) {})
	a.start()
	a.start() // a second turn start while one runs changes nothing
	pid, args := inhibitorPID(t, record)
	want := map[string]string{darwinOS: fmt.Sprintf("-i -w %d", os.Getpid()),
		linuxOS: "--what=idle:sleep --mode=block --who=entire-stream --why=Claude is working sleep infinity"}[runtime.GOOS]
	if args != want {
		t.Fatalf("args %q, want %q", args, want)
	}
	a.stop()
	if processRunning(pid) {
		t.Fatal("the inhibitor still runs after the turn")
	}
}

// An inhibitor that ends by itself mid-turn is reported, once.
func TestKeepAwakeReportsAnEarlyExit(t *testing.T) {
	tool := map[string]string{darwinOS: "caffeinate", linuxOS: "systemd-inhibit"}[runtime.GOOS]
	fake := streamtest.Script(t, tool, "exit 1\n")
	t.Setenv("PATH", filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
	reports := make(chan string, 4)
	a := newKeepAwake("Claude", func(s string) { reports <- s })
	a.start()
	if r := <-reports; !strings.Contains(r, "stopped keeping the machine awake") {
		t.Fatalf("report %q", r)
	}
	a.start() // the next turn: not reported again
	a.stop()
	select {
	case r := <-reports:
		t.Fatalf("reported again: %q", r)
	default:
	}
}
