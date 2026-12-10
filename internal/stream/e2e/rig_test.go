//go:build unix

package e2e

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// rig is one checkout with the fakes and the model of entire-api.
type rig struct {
	t         *testing.T
	repo      string
	model     *streamtest.Model
	tokenFile string
	claude    streamtest.ConsoleClaude
	// left are the processes the rig's commands left running when the test
	// ended them (their session hosts, the hosts' fake claudes).
	left []int
}

func newRig(t *testing.T, sc streamtest.ClaudeScenario) *rig {
	t.Helper()
	r := &rig{t: t, repo: streamtest.Checkout(t)}
	var api string
	r.model, api = streamtest.NewModel(t, "token-1")
	// Cleanups run last registered first. This one runs after the commands'
	// (start), which end them, and the per-user folder's, which stops their
	// hosts; and before the model's server closes and the test's folders
	// are removed (the checkout's, the test's first t.TempDir, is its first
	// cleanup).
	t.Cleanup(r.awaitLeft)
	r.tokenFile = streamtest.ConsoleEnv(t, r.repo, api, "token-1")
	r.claude = streamtest.NewConsoleClaude(t, sc)
	return r
}

// login is `entire login`: the fake entire's token from now on.
func (r *rig) login(token string) {
	r.t.Helper()
	if err := os.WriteFile(r.tokenFile, []byte(token+"\n"), 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// run is one `entire stream` command running.
type run struct {
	t    *testing.T
	cmd  *exec.Cmd
	in   io.WriteCloser
	out  *streamtest.SyncBuffer
	done chan error
}

// start runs entire stream with args in the checkout.
func (r *rig) start(args ...string) *run {
	r.t.Helper()
	cmd := exec.Command(streamBin, args...) //nolint:noctx // ended by the test
	in, err := cmd.StdinPipe()
	if err != nil {
		r.t.Fatal(err)
	}
	out := &streamtest.SyncBuffer{}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	x := &run{t: r.t, cmd: cmd, in: in, out: out, done: make(chan error, 1)}
	go func() { x.done <- cmd.Wait() }()
	r.t.Cleanup(func() {
		select {
		case err := <-x.done:
			x.done <- err
			return
		default:
		}
		// End it as a person would (SIGTERM: the command leaves; its
		// session's host runs on, and the per-user folder's cleanup stops
		// it), then, if it doesn't end, kill it. What it started is noted
		// (while it runs: then they are its descendants) for awaitLeft.
		r.note(cmd.Process.Pid)
		_ = cmd.Process.Signal(syscall.SIGTERM) //nolint:errcheck // it may have just ended
		kill := time.After(10 * time.Second)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case err := <-x.done:
				x.done <- err
				r.t.Logf("ended (%v); it printed:\n%s", err, out)
				return
			case <-tick.C:
				r.note(cmd.Process.Pid)
			case <-kill:
				_ = cmd.Process.Kill() //nolint:errcheck // as above
				err := <-x.done
				x.done <- err
				r.t.Logf("killed (%v); it printed:\n%s", err, out)
				return
			}
		}
	})
	return x
}

// note adds the processes command pid started, and theirs, to r.left.
func (r *rig) note(pid int) {
	r.t.Helper()
	ps, err := descendants(pid)
	if err != nil {
		r.t.Errorf("list the command's processes: %v", err)
	}
	for _, p := range ps {
		if !slices.Contains(r.left, p) {
			r.left = append(r.left, p)
		}
	}
}

// leftWait bounds awaitLeft: a host whose terminal went ends its session,
// stops Claude and sends the session's last events.
const leftWait = 60 * time.Second

// awaitLeft waits for the processes the commands left (r.left) to end:
// until they have, they write in the test's folders (a host its log and
// stream state in the checkout, a fake claude its files), and the folders'
// removal would race them.
func (r *rig) awaitLeft() {
	r.t.Helper()
	deadline := time.Now().Add(leftWait)
	for {
		left := slices.DeleteFunc(slices.Clone(r.left), func(p int) bool { return !running(p) })
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			r.t.Errorf("processes %v still run %s after their commands were ended", left, leftWait)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// see waits for text in the run's output.
func (x *run) see(text string) {
	x.t.Helper()
	streamtest.WaitFor(x.t, "the terminal to show "+text, func() bool { return strings.Contains(x.out.String(), text) })
}

// send types line.
func (x *run) send(line string) {
	x.t.Helper()
	if _, err := io.WriteString(x.in, line+"\n"); err != nil {
		x.t.Fatal(err)
	}
}

// exit waits for the command to end and returns its exit code.
func (x *run) exit() int {
	x.t.Helper()
	select {
	case err := <-x.done:
		x.done <- err // for the cleanup
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode()
		}
		if err != nil {
			x.t.Fatal(err)
		}
		return 0
	case <-time.After(30 * time.Second):
		x.t.Fatalf("still running; it printed:\n%s", x.out)
		return -1
	}
}

// sessionID is the session the fake claude runs, once it runs.
func (r *rig) sessionID() string {
	r.t.Helper()
	var id string
	streamtest.WaitFor(r.t, "the fake claude to run", func() bool {
		args := r.claude.Args(r.t)
		if i := slices.IndexFunc(args, func(a string) bool { return a == "--session-id" || a == "--resume" }); i >= 0 && i+1 < len(args) {
			id = args[i+1]
		}
		return id != ""
	})
	return id
}

// kinds are a session's control log kinds, in order.
func (r *rig) kinds(id string) []string {
	var out []string
	for _, e := range r.model.Log(id) {
		out = append(out, e.Kind)
	}
	return out
}

// waitKind waits for kind in session id's control log.
func (r *rig) waitKind(id, kind string) {
	r.t.Helper()
	streamtest.WaitFor(r.t, kind+" in the control log", func() bool { return slices.Contains(r.kinds(id), kind) })
}
