//nolint:goconst // the tests' literal inputs and outputs, as written
package e2e

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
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
}

func newRig(t *testing.T, sc streamtest.ClaudeScenario) *rig {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the console on Windows comes with its owner checks and job object")
	}
	r := &rig{t: t, repo: streamtest.Checkout(t)}
	var api string
	r.model, api = streamtest.NewModel(t, "token-1")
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
		// it), then, if it doesn't end, kill it.
		_ = cmd.Process.Signal(syscall.SIGTERM) //nolint:errcheck // it may have just ended
		select {
		case err := <-x.done:
			x.done <- err
			r.t.Logf("ended (%v); it printed:\n%s", err, out)
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill() //nolint:errcheck // as above
			err := <-x.done
			r.t.Logf("killed (%v); it printed:\n%s", err, out)
		}
	})
	return x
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
