//go:build unix

package agentrun

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// registerListeningHost registers a host whose socket listens (no host
// answers it: attaching only gets as far as the dial) and returns it.
func registerListeningHost(t *testing.T, pid int) HostEntry {
	t.Helper()
	t.Setenv("XDG_RUNTIME_DIR", "")
	t.Setenv("TMPDIR", shortTempDir(t))
	dir, err := RunDir()
	if err != nil {
		t.Fatal(err)
	}
	e := HostEntry{Session: consoleID, Program: claudeProgram, PID: pid, Socket: SocketPath(dir, consoleID)}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", e.Socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	if err := RegisterHost(e); err != nil {
		t.Fatal(err)
	}
	return e
}

// A dial that fails for another reason than nobody being there (here, no
// permission on the socket) is an error, not a gone host: a live host
// stays registered, listed and reattachable.
func TestAttachToAnUnreachableLiveHost(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the socket's permissions")
	}
	e := registerListeningHost(t, os.Getpid())
	if err := os.Chmod(e.Socket, 0); err != nil {
		t.Fatal(err)
	}
	err := AttachHost(t.Context(), e, strings.NewReader(""), io.Discard)
	if err == nil || errors.Is(err, ErrHostGone) {
		t.Fatalf("AttachHost = %v, want an error other than ErrHostGone", err)
	}
	if _, ok := FindHost(consoleID); !ok {
		t.Fatal("the live host was unregistered")
	}
}

// The same dial failure on a host whose process ended is a gone host.
func TestAttachToAnUnreachableEndedHost(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the socket's permissions")
	}
	ended := exec.CommandContext(t.Context(), "true")
	if err := ended.Run(); err != nil {
		t.Fatal(err)
	}
	e := registerListeningHost(t, ended.Process.Pid)
	if err := os.Chmod(e.Socket, 0); err != nil {
		t.Fatal(err)
	}
	if err := AttachHost(t.Context(), e, strings.NewReader(""), io.Discard); !errors.Is(err, ErrHostGone) {
		t.Fatalf("AttachHost = %v, want ErrHostGone", err)
	}
}

// fakeHosts makes StartHost start sh -c script (with $1 a file the host
// creates once it runs, $2 a socket for its handshake) and returns the
// file and the commands started. The script ends in a long sleep: a host
// that's still there when the test looks is one nobody ended.
func fakeHosts(t *testing.T, script string) (marker string, cmds func() []*exec.Cmd) {
	t.Helper()
	dir := shortTempDir(t)
	marker = filepath.Join(dir, "started")
	socket := filepath.Join(dir, "x.sock")
	var mu sync.Mutex
	var started []*exec.Cmd
	prev := hostExec
	SetHostExec(func([]string) *exec.Cmd {
		cmd := exec.Command("sh", "-c", script, "sh", marker, socket) //nolint:noctx // ended by StartHost, or below
		mu.Lock()
		started = append(started, cmd)
		mu.Unlock()
		return cmd
	})
	cmds = func() []*exec.Cmd {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(started)
	}
	t.Cleanup(func() {
		SetHostExec(prev)
		for _, cmd := range cmds() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill() //nolint:errcheck // one StartHost ended already is as good
			}
		}
	})
	return marker, cmds
}

// hostGone fails t unless every host started has exited and been reaped.
func hostGone(t *testing.T, cmds []*exec.Cmd) {
	t.Helper()
	if len(cmds) != 1 || cmds[0].Process == nil {
		t.Fatalf("%d hosts started, want 1", len(cmds))
	}
	p := cmds[0].Process
	for deadline := time.Now().Add(2 * time.Second); !errors.Is(p.Signal(syscall.Signal(0)), os.ErrProcessDone); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("session host %d still runs: a hidden session nobody attached to", p.Pid)
		}
	}
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never appeared: the fake host didn't run", path)
		}
	}
}

// A host that hasn't answered yet when the command is cancelled is ended:
// in a session of its own, it would run on, hidden, once ready.
func TestStartHostCancelledEndsTheHost(t *testing.T) {
	marker, cmds := fakeHosts(t, `touch "$1"; exec sleep 60`)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		waitForFile(t, marker)
		cancel()
	}()
	h, _, err := StartHost(ctx, t.TempDir(), claudeProgram, consoleID, false, nil)
	if !errors.Is(err, context.Canceled) || h != nil {
		t.Fatalf("StartHost = %v, %v, want cancelled", h, err)
	}
	hostGone(t, cmds())
}

// Ctrl-C (SIGINT; the terminal isn't raw yet) while the host starts ends
// the host too, not only this command.
func TestStartHostInterruptedEndsTheHost(t *testing.T) {
	marker, cmds := fakeHosts(t, `touch "$1"; exec sleep 60`)
	go func() {
		waitForFile(t, marker)
		_ = syscall.Kill(os.Getpid(), syscall.SIGINT) //nolint:errcheck // StartHost then waits on, and the test fails
	}()
	h, _, err := StartHost(t.Context(), t.TempDir(), claudeProgram, consoleID, false, nil)
	if !errors.Is(err, context.Canceled) || h != nil {
		t.Fatalf("StartHost = %v, %v, want interrupted", h, err)
	}
	hostGone(t, cmds())
}

// Between the host's ready and the terminal attached, an interrupt still
// ends the host, as does a terminal that can't attach.
func TestStartedHostInterruptedBeforeAttachEndsTheHost(t *testing.T) {
	for name, interrupt := range map[string]bool{"interrupted": true, "unreachable": false} {
		t.Run(name, func(t *testing.T) {
			_, cmds := fakeHosts(t, `echo "ready $2"; exec sleep 60`)
			h, refusal, err := StartHost(t.Context(), t.TempDir(), claudeProgram, consoleID, false, nil)
			if err != nil || refusal != nil {
				t.Fatalf("StartHost: %v %v", refusal, err)
			}
			if interrupt {
				if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
					t.Fatal(err)
				}
				for deadline := time.Now().Add(10 * time.Second); h.ctx.Err() == nil; time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("the interrupt never came")
					}
				}
			}
			if err := h.Attach("Claude", claudeProgram, strings.NewReader(""), io.Discard); err == nil {
				t.Fatal("Attach = nil, want an error")
			}
			hostGone(t, cmds())
		})
	}
}

// A host that says its handshake and exits at once (a refusal) is read:
// the handshake's pipe is the command's own, which the host's reaping
// (Wait, started right away) never closes before it was read. With
// StdoutPipe it failed most runs under GOMAXPROCS=1 -race.
func TestStartHostReadsAHandshakeAfterTheHostExited(t *testing.T) {
	fakeHosts(t, `echo 'failed {"kind":"already_running","machine":"laptop-2"}'; exit 0`)
	for range 20 {
		h, refusal, err := StartHost(t.Context(), t.TempDir(), claudeProgram, consoleID, false, nil)
		if err != nil || h != nil || refusal == nil || refusal.Kind != FailAlreadyRunning || refusal.Machine != "laptop-2" {
			t.Fatalf("StartHost = %v, %+v, %v: want the refusal", h, refusal, err)
		}
	}
}
