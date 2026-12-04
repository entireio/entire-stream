package agentrun

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// An agent command run by the agent itself, from its shell tool, with no
// agent arguments (`entire stream claude` that Claude runs when asked to
// stream the session) streams the agent's own session: StreamOwn hands it to
// a background run of the same command, so the agent's command returns
// while the session streams, and that run (FollowingOwn, FollowOwn) streams
// it until the agent's window exits, then closes it, as a launch does.

// ownEnv hands a session to the background run StreamOwn starts:
// "<agent window pid>:<session id>".
const ownEnv = "ENTIRE_STREAM_OWN"

// ownReadyFD is the pipe the background run reports its start on: the
// first of Detach's extra files.
const ownReadyFD = 3

// ownReadyTimeout bounds the wait for the background run's start (it
// checks the credentials, which asks `entire`).
var ownReadyTimeout = 30 * time.Second

// selfExe is this program, which StreamOwn runs again (tests: the test
// binary).
var selfExe = os.Executable

// agentMarkers are what the agents set in their shell commands' environment
// to say who runs them. The background run doesn't get them: nothing it
// starts (`entire`, git, opencode) is a command the agent runs.
var agentMarkers = []string{
	"CLAUDECODE", "CLAUDE_CODE_SESSION_ID", "CLAUDE_PID",
	"CODEX_THREAD_ID", "CODEX_SESSION_ID",
	"OPENCODE", "OPENCODE_SESSION_ID", "OPENCODE_PID",
	"PI_CODING_AGENT",
}

// markedAgent is an agent whose marker says it runs a command.
type markedAgent struct{ name, command, env, value, program string }

// markedAgents are the agents whose marker says they run a command: name,
// the `entire stream` command that streams their session, the marker and
// its value ("" for any) and their program.
var markedAgents = []markedAgent{
	{"Claude Code", "claude", "CLAUDECODE", "1", "claude"},
	{"Codex", "codex", "CODEX_THREAD_ID", "", "codex"},
	{"OpenCode", "opencode", "OPENCODE", "1", "opencode"},
	{"Pi", "pi", "PI_CODING_AGENT", "true", "pi"},
}

// RefuseOtherAgent is the refusal of `entire stream <command>` with no agent
// arguments run by an agent's shell tool when it would launch an agent
// inside that tool instead of streaming the agent's session; nil when
// command's own agent runs it (its own run takes it) or no agent does:
//   - another agent runs it (a model taking itself for the agent it was
//     trained by: Claude in Pi runs `entire stream claude`): it names that
//     agent's command;
//   - an agent runs it but no marker arrived: Entire CLIs before cli#3284
//     drop the agents' markers from a plugin's environment.
//
// The agent that runs it is the nearest ancestor running an agent's program
// (Codex's and OpenCode's services count), so a marker left in a terminal's
// environment (tmux started from an agent) doesn't count.
func RefuseOtherAgent(ctx context.Context, command string, getenv func(string) string) error {
	return refuseOtherAgent(command, getenv, func() int { return nearestAgent(ctx) })
}

// refuseOtherAgent is RefuseOtherAgent with nearest, the index in
// markedAgents of the agent above this process (-1: none), asked only when
// needed: it walks the process tree.
func refuseOtherAgent(command string, getenv func(string) string, nearest func() int) error {
	marked := func(i int) bool {
		v := getenv(markedAgents[i].env)
		return v != "" && (markedAgents[i].value == "" || v == markedAgents[i].value)
	}
	anyMarked := false
	for i, a := range markedAgents {
		if a.command == command && marked(i) {
			return nil
		}
		anyMarked = anyMarked || marked(i)
	}
	cli := getenv(cliVersionEnv)
	if !anyMarked && cli == "" {
		return nil // no agent says it runs this, and no CLI could have dropped it
	}
	i := nearest()
	switch {
	case i < 0:
		return nil
	case marked(i):
		a := markedAgents[i]
		return fmt.Errorf("`entire stream %s` is run by %s: to stream this %s session, run `entire stream %s`", command, a.name, a.name, a.command)
	case !anyMarked:
		a := markedAgents[i]
		return fmt.Errorf("`entire stream %s` is run by %s, but this Entire CLI (%s) doesn't pass on which session: update the Entire CLI to stream it, or quit %s and resume the session streaming, `entire stream %s:<session id>` (`entire stream list` shows it)", command, a.name, cli, a.name, a.command)
	}
	return nil // its marker is missing while others' arrived: not that agent's tool
}

// nearestAgent is the index in markedAgents of the nearest ancestor's
// agent, -1 when none runs one.
func nearestAgent(ctx context.Context) int {
	found := -1
	AncestorPID(ctx, func(args string) bool {
		for i, a := range markedAgents {
			if RunsProgram(args, a.program) {
				found = i
				return true
			}
		}
		return false
	})
	return found
}

// Own is the agent session a command run by the agent itself streams.
type Own struct {
	SessionID string
	AgentPID  int // the agent's window; its exit closes the session
}

// OwnConfig is what StreamOwn needs.
type OwnConfig struct {
	Own

	Agent   string    // the agent's name, "Claude"
	Program string    // its program, "claude"
	Args    []string  // the background run's arguments: the command's name and flags, e.g. {"claude", "--context", "work"}
	Repo    string    // the checkout, where the background run runs
	Out     io.Writer // what the agent reads
	Env     []string  // more of the background run's environment, NAME=value
}

// StreamOwn hands c's session to a detached run of this command and reports
// to c.Out once that run has claimed the session and checked the
// credentials: the live link, or why it didn't start. A session that is
// already streaming (its agent launched by `entire stream`, or asked
// before) is said so, and nothing starts.
func StreamOwn(ctx context.Context, c OwnConfig) error {
	if runtime.GOOS == "windows" {
		return fmt.Errorf("streaming the %s session it runs in isn't supported on Windows yet: quit %s and run `entire stream %s:%s`", c.Agent, c.Program, c.Program, c.SessionID)
	}
	if h, ok := StreamedBy(c.Repo, c.SessionID); ok {
		fmt.Fprintf(c.Out, "This %s session (%s) is already streaming to Entire (%s, pid %d).\n", c.Agent, c.SessionID, h.Command, h.PID)
		return nil
	}
	exe, err := selfExe()
	if err != nil {
		return fmt.Errorf("find this program: %w", err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("the background stream's pipe: %w", err)
	}
	defer r.Close()
	env := append(withoutAgentMarkers(os.Environ()), c.Env...)
	env = append(env, fmt.Sprintf("%s=%d:%s", ownEnv, c.AgentPID, c.SessionID))
	pid, err := Detach(ctx, exe, c.Args, c.Repo, env, []*os.File{w})
	_ = w.Close() // the background run holds its own copy
	if err != nil {
		return err
	}
	line, err := readLine(r, ownReadyTimeout)
	if err != nil {
		// It may still start: stop it, so that no stream goes on that the
		// agent was told didn't start.
		if p, ferr := os.FindProcess(pid); ferr == nil {
			_ = p.Kill() //nolint:errcheck // it may have exited
		}
		return fmt.Errorf("the background stream of %s session %s didn't start: %w", c.Agent, c.SessionID, err)
	}
	if msg, ok := strings.CutPrefix(line, "error "); ok {
		return errors.New(msg)
	}
	fmt.Fprintf(c.Out, "Streaming this %s session (%s) to Entire: %s\nIt closes when %s quits.\n", c.Agent, c.SessionID, strings.TrimPrefix(line, "ok "), c.Program)
	return nil
}

// StreamedBy is who streams session id of checkout repo now: the holder of
// its stream state lock, while that holder runs (a crashed holder's record
// whose pid was reused reads as running too).
func StreamedBy(repo, id string) (livestream.Holder, bool) {
	dir, err := OpenStreams(repo)
	if err != nil {
		return livestream.Holder{}, false
	}
	defer dir.Close()
	h, ok := livestream.ReadHolder(dir, id)
	if !ok || !processRunning(h.PID) {
		return livestream.Holder{}, false
	}
	return h, true
}

// readLine is the first line r gives within timeout.
func readLine(r *os.File, timeout time.Duration) (string, error) {
	_ = r.SetReadDeadline(time.Now().Add(timeout)) //nolint:errcheck // a pipe takes deadlines; without one the read waits for the run's exit
	line, err := bufio.NewReader(r).ReadString('\n')
	switch {
	case errors.Is(err, os.ErrDeadlineExceeded):
		return "", fmt.Errorf("no word from it in %v", timeout)
	case err != nil && line == "":
		return "", errors.New("it exited without a word (its log is in .entire/tmp/logs/)")
	}
	return strings.TrimSuffix(line, "\n"), nil
}

// withoutAgentMarkers is env without agentMarkers and ownEnv.
func withoutAgentMarkers(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == ownEnv || slices.Contains(agentMarkers, name)
	})
}

// FollowingOwn is the session StreamOwn handed to this run: ok is false for
// any other run. A hand-off that can't be read is an error. It unsets
// ownEnv and keeps the ready pipe from the processes this run starts, so
// that neither reaches them.
func FollowingOwn() (own Own, ok bool, err error) {
	v, ok := os.LookupEnv(ownEnv)
	if !ok {
		return Own{}, false, nil
	}
	_ = os.Unsetenv(ownEnv) // it can't fail for a valid name
	keepReadyPipe()
	pidText, id, found := strings.Cut(v, ":")
	pid, perr := strconv.Atoi(pidText)
	if !found || perr != nil || pid <= 0 || id == "" {
		return Own{}, true, fmt.Errorf("%s=%q: not <pid>:<session id>", ownEnv, v)
	}
	return Own{SessionID: id, AgentPID: pid}, true, nil
}

var readyOnce sync.Once

// OwnReady tells the run that started this one (StreamOwn) how the start
// went, once: err nil and the session's live link line, or why it didn't
// start. Call it only in a run FollowingOwn found a hand-off for.
func OwnReady(link string, err error) {
	readyOnce.Do(func() {
		f := os.NewFile(ownReadyFD, "ready")
		if f == nil {
			return
		}
		msg := "ok " + link
		if err != nil {
			msg = "error " + strings.ReplaceAll(err.Error(), "\n", " ")
		}
		_, _ = fmt.Fprintln(f, msg) // the starter may be gone: nothing to tell
		_ = f.Close()               // as above
	})
}

// FollowOwn follows the session the agent (window pid own.AgentPID) runs,
// without launching anything: follow's end closes when that process exits,
// which winds the session up and closes it, as Launch's end does. A SIGTERM
// or SIGINT stops at once and leaves the stream open; a SIGHUP is ignored
// (there is no terminal). Status goes to log.
func FollowOwn(ctx context.Context, own Own, status *Status, log string, follow func(ctx context.Context, end <-chan struct{}) error) error {
	if err := status.toLog(log); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	signal.Ignore(syscall.SIGHUP)
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	status.Printf("streaming %s session %s for %s (pid %d), which asked; it closes when that process exits", status.agent, own.SessionID, status.program, own.AgentPID)
	end := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for processRunning(own.AgentPID) {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
		status.Printf("%s (pid %d) exited: closing the session", status.program, own.AgentPID)
		close(end)
	}()
	err := follow(ctx, end)
	if ctx.Err() != nil {
		status.Line("signalled: stopped streaming, the stream stays open; the next run resumes it")
	}
	return err
}
