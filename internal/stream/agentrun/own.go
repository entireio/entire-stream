package agentrun

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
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
// "<agent window pid>:<its start, Unix seconds>:<session id>".
const ownEnv = "ENTIRE_STREAM_OWN"

// ownReadyFD is the pipe the background run reports its start on: the
// first of Detach's extra files.
const ownReadyFD = 3

// ownReadyTimeout bounds the wait for the background run's start: it checks
// the credentials, which asks `entire` twice (each bounded at 15 s) and git,
// so past their worst case.
var ownReadyTimeout = 60 * time.Second

// selfExe is this program, which StreamOwn runs again (tests: the test
// binary).
var selfExe = os.Executable

// Marker is how an agent says it runs a command: the variable it sets in its
// shell tool's environment (Env, to Value; any value when Value is ""). Name
// is the agent's name, Command the `entire stream` command that streams its
// sessions, Program the program it runs as. Each agent command declares its
// own; the root hands them all to RefuseOtherAgent.
type Marker struct {
	Name, Command, Env, Value, Program string
}

// set reports whether m's variable says m's agent runs this.
func (m Marker) set(getenv func(string) string) bool {
	v := getenv(m.Env)
	return v != "" && (m.Value == "" || v == m.Value)
}

// RefuseOtherAgent is the refusal of `entire stream <command>` with no agent
// arguments run by an agent's shell tool when it would launch an agent
// inside that tool instead of streaming the agent's session; nil when
// command's own agent runs it (its own run takes it), no agent does, or the
// run is StreamOwn's background run:
//   - another agent runs it (a model taking itself for the agent it was
//     trained by: Claude in Pi runs `entire stream claude`): it names that
//     agent's command;
//   - an agent runs it but no marker arrived: Entire CLIs before cli/1913
//     drop the agents' markers from a plugin's environment.
//
// The agent that runs it is the nearest ancestor running one of markers'
// programs (Codex's and OpenCode's services count), so a marker left in a
// terminal's environment (tmux started from an agent) doesn't count.
//
// typed is whether a person types the command (stdin a terminal): with no
// marker set, it is a launch, and nothing is checked (no process walk), so a
// typed launch is never refused.
func RefuseOtherAgent(ctx context.Context, command string, markers []Marker, getenv func(string) string, typed bool) error {
	if getenv(ownEnv) != "" {
		return nil
	}
	return refuseOtherAgent(command, markers, getenv, typed, func() int { return nearestAgent(ctx, markers) })
}

// refuseOtherAgent is RefuseOtherAgent with nearest, the index in markers of
// the agent above this process (-1: none), asked only when needed: it walks
// the process tree.
func refuseOtherAgent(command string, markers []Marker, getenv func(string) string, typed bool, nearest func() int) error {
	anySet := false
	for _, m := range markers {
		if m.Command == command && m.set(getenv) {
			return nil
		}
		anySet = anySet || m.set(getenv)
	}
	cli := getenv(cliVersionEnv)
	if !anySet && (cli == "" || typed) {
		return nil // no agent says it runs this, and none could have: no CLI dropped it, or a person typed it
	}
	i := nearest()
	switch {
	case i < 0:
		return nil
	case markers[i].set(getenv):
		m := markers[i]
		return fmt.Errorf("`entire stream %s` is run by %s: to stream this %s session, run `entire stream %s`", command, m.Name, m.Name, m.Command)
	case !anySet:
		m := markers[i]
		return fmt.Errorf("`entire stream %s` is run by %s, but this Entire CLI (%s) doesn't pass on which session: update the Entire CLI to stream it, or quit %s and resume the session streaming, `entire stream %s:<session id>` (`entire stream list` shows it)", command, m.Name, cli, m.Name, m.Command)
	}
	return nil // its marker is missing while others' arrived: not that agent's tool
}

// nearestAgent is the index in markers of the nearest ancestor's agent, -1
// when none runs one.
func nearestAgent(ctx context.Context, markers []Marker) int {
	found := -1
	AncestorPID(ctx, func(args string) bool {
		for i, m := range markers {
			if RunsProgram(args, m.Program) {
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
	AgentPID  int   // the agent's window; its exit closes the session
	Started   int64 // when that window started (ProcessStart): with its pid, its identity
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
	Keep    []string  // the variables of this environment the background run keeps besides ownEnvNames: the agent's home (CLAUDE_CONFIG_DIR)
}

// OptInKey is the git config key, in a clone's own config (.git/config:
// no commit or clone carries it), that lets its agents stream their own
// session; `entire stream init-agents` sets it (OptIn). Elsewhere an agent's
// ask is refused, so a prompt injection can't start an upload in a clone
// whose user never opted in, whatever the repository's files say.
const OptInKey = "entire-stream.ownsession"

// gitTrue is git's true, as `git config --type=bool` prints it.
const gitTrue = "true"

// OptedIn reports whether the clone at repo opted in (OptInKey true in its
// own git config).
func OptedIn(ctx context.Context, repo string) bool {
	out, err := gitCmd(ctx, repo, "config", "--local", "--type=bool", "--get", OptInKey)
	return err == nil && strings.TrimSpace(string(out)) == gitTrue
}

// RequireOptIn is the refusal of an agent's own session (agent's, its
// program, session id) in a clone at repo that didn't opt in: nil when it
// did. StreamOwn checks it, and the background run again, as anything can
// set ENTIRE_STREAM_OWN.
func RequireOptIn(ctx context.Context, repo, agent, program, id string) error {
	if OptedIn(ctx, repo) {
		return nil
	}
	return fmt.Errorf("%s streams its own session only in a clone you opted in: run `entire stream init-agents` here (it records that in this clone's own git config, %s, which no commit carries), then ask again; or quit %s and run `entire stream %s:%s`", agent, OptInKey, program, program, id)
}

// RequireOptInHere is RequireOptIn for the checkout of this folder: an agent
// command checks it first, before its setup writes to the checkout or runs
// the agent's CLI (which, in a background run, may be one handed to it).
func RequireOptInHere(ctx context.Context, agent, program, id string) error {
	project, err := ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	return RequireOptIn(ctx, project.Repo, agent, program, id)
}

// OptIn records (on) or takes back the clone at repo's opt-in, in its own
// git config, and reports whether that changed it.
func OptIn(ctx context.Context, repo string, on bool) (bool, error) {
	if OptedIn(ctx, repo) == on {
		return false, nil
	}
	args := []string{"config", "--local", OptInKey, gitTrue}
	if !on {
		args = []string{"config", "--local", "--unset-all", OptInKey}
	}
	if _, err := gitCmd(ctx, repo, args...); err != nil {
		return false, fmt.Errorf("record the opt-in in git config: %w", err)
	}
	return true, nil
}

// ownEnvNames and ownEnvPrefixes are the variables the background run gets
// (and OwnConfig.Keep): what it and what it starts (entire, git, the
// agent's CLI) need. Nothing else of the agent's environment reaches it,
// the agent's markers (it runs no command of the agent's) and credentials
// among them.
var (
	ownEnvNames = []string{
		"PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "TZ", "LANG", "LANGUAGE",
		"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "no_proxy", "all_proxy",
		"SSH_AUTH_SOCK", "SSL_CERT_FILE", "SSL_CERT_DIR",
	}
	ownEnvPrefixes = []string{"ENTIRE_", "LC_", "XDG_"}
)

// StreamOwn hands c's session to a detached run of this command and reports
// to c.Out once that run has claimed the session and checked the
// credentials: the live link, or why it didn't start. A session that is
// already streaming (its agent launched by `entire stream`, or asked
// before) is said so, and nothing starts.
func StreamOwn(ctx context.Context, c OwnConfig) error {
	if runtime.GOOS == "windows" {
		return fmt.Errorf("streaming the %s session it runs in isn't supported on Windows yet: quit %s and run `entire stream %s:%s`", c.Agent, c.Program, c.Program, c.SessionID)
	}
	if err := RequireOptIn(ctx, c.Repo, c.Agent, c.Program, c.SessionID); err != nil {
		return err
	}
	if h, ok := StreamedBy(c.Repo, c.SessionID); ok {
		fmt.Fprintf(c.Out, "This %s session (%s) is already streaming to Entire (%s, pid %d).\n", c.Agent, c.SessionID, h.Command, h.PID)
		return nil
	}
	started, err := ProcessStart(ctx, c.AgentPID)
	if err != nil {
		return fmt.Errorf("can't tell which %s process this runs under: %w", c.Program, err)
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
	env := append(ownEnvOf(os.Environ(), c.Keep), c.Env...)
	env = append(env, fmt.Sprintf("%s=%d:%d:%s", ownEnv, c.AgentPID, started, c.SessionID))
	pid, err := Detach(ctx, exe, c.Args, c.Repo, env, []*os.File{w})
	_ = w.Close() // the background run holds its own copy
	if err != nil {
		return err
	}
	line, err := readLine(r, ownReadyTimeout)
	if err != nil {
		// It may still start: stop it and what it started (entire, git:
		// its own process group, Detach's session), so that no stream goes
		// on that the agent was told didn't start.
		killGroup(pid)
		return fmt.Errorf("the background stream of %s session %s didn't start: %w", c.Agent, c.SessionID, err)
	}
	if msg, ok := strings.CutPrefix(line, "error "); ok {
		return errors.New(msg)
	}
	fmt.Fprintf(c.Out, "Streaming this %s session (%s) to Entire: %s\nIt closes when %s quits. To stop streaming sooner: kill %d (asking again resumes it).\n", c.Agent, c.SessionID, strings.TrimPrefix(line, "ok "), c.Program, pid)
	return nil
}

// StreamedBy is who streams session id of checkout repo now: the holder of
// its stream state lock, while that holder runs this program (a killed
// holder's record whose pid the system gave another process doesn't count).
func StreamedBy(repo, id string) (livestream.Holder, bool) {
	dir, err := OpenStreams(repo)
	if err != nil {
		return livestream.Holder{}, false
	}
	defer dir.Close()
	h, ok := livestream.ReadHolder(dir, id)
	if !ok || !processRunning(h.PID) || !runsThisProgram(h.PID) {
		return livestream.Holder{}, false
	}
	return h, true
}

// runsThisProgram reports whether process pid runs this program (its
// command line's program, as ps shows it); true when that can't be told.
func runsThisProgram(pid int) bool {
	exe, err := selfExe()
	if err != nil {
		return true
	}
	args, err := ProcessArgs(context.Background(), pid)
	if err != nil {
		return true
	}
	return RunsProgram(args, strings.TrimSuffix(filepath.Base(exe), ".exe"))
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

// ownEnvOf is the background run's environment from env: ownEnvNames,
// ownEnvPrefixes and keep, without ownEnv, nor the stream target's
// overrides unless they target this machine (remoteTarget).
func ownEnvOf(env, keep []string) []string {
	remote := remoteTarget(env)
	return slices.DeleteFunc(slices.Clone(env), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		if name == ownEnv || (remote && (name == APIEnv || name == repoIDEnv)) {
			return true
		}
		if slices.Contains(ownEnvNames, name) || slices.Contains(keep, name) {
			return false
		}
		for _, p := range ownEnvPrefixes {
			if strings.HasPrefix(name, p) {
				return false
			}
		}
		return true
	})
}

// remoteTarget reports whether env overrides the stream's target
// (ENTIRE_STREAM_API, ENTIRE_STREAM_REPO_ID: for local development) other
// than to this machine: a server override that isn't local, or a repo
// override without a local server override (it would send the session to
// another repository on the server the CLI is logged in to). An agent's own
// session never streams there: anything that can have the agent run a
// command could otherwise send the session, and the token, where it
// chooses. It streams to the server and repository the CLI resolves, or to
// a local server under development.
func remoteTarget(env []string) bool {
	var api, repo string
	for _, kv := range env {
		switch name, value, _ := strings.Cut(kv, "="); name {
		case APIEnv:
			api = value
		case repoIDEnv:
			repo = value
		}
	}
	if api == "" {
		return repo != ""
	}
	u, err := url.Parse(api)
	if err != nil {
		return true
	}
	switch u.Hostname() {
	case "localhost", "127.0.0.1", "::1":
		return false
	}
	return true
}

// FollowingOwn is the session StreamOwn handed to this run: ok is false for
// any other run. A hand-off that can't be read is an error. It unsets
// ownEnv and keeps the ready pipe from the processes this run starts, so
// that neither reaches them.
func FollowingOwn() (own Own, ok bool, err error) {
	v := os.Getenv(ownEnv)
	if v == "" {
		return Own{}, false, nil
	}
	_ = os.Unsetenv(ownEnv) // it can't fail for a valid name
	keepReadyPipe()
	parts := strings.SplitN(v, ":", 3)
	if len(parts) != 3 {
		return Own{}, true, fmt.Errorf("%s=%q: not <pid>:<start>:<session id>", ownEnv, v)
	}
	pid, perr := strconv.Atoi(parts[0])
	started, serr := strconv.ParseInt(parts[1], 10, 64)
	if perr != nil || serr != nil || pid <= 0 || started <= 0 || parts[2] == "" {
		return Own{}, true, fmt.Errorf("%s=%q: not <pid>:<start>:<session id>", ownEnv, v)
	}
	return Own{SessionID: parts[2], AgentPID: pid, Started: started}, true, nil
}

// HandedOff runs run for the session StreamOwn handed to this run, and
// reports whether there was one. Anything can set ENTIRE_STREAM_OWN, so it
// checks again what StreamOwn did that the hand-off carries: the window is
// still the same process, and the target no other machine's (the agent's
// own checks, the opt-in among them, are run's). A hand-off that can't be
// read, or a check that fails, goes back to StreamOwn (OwnReady) and is
// returned.
func HandedOff(ctx context.Context, run func(Own) error) (bool, error) {
	own, ok, err := FollowingOwn()
	if !ok {
		return false, nil
	}
	if err == nil && !sameStart(ctx, own) {
		err = fmt.Errorf("the agent's window (pid %d) is no longer the process that asked", own.AgentPID)
	}
	if err == nil && remoteTarget(os.Environ()) {
		err = fmt.Errorf("an agent's own session streams only to the server and repository the Entire CLI resolves, not %s's or %s's", APIEnv, repoIDEnv)
	}
	if err != nil {
		OwnReady("", err)
		return true, err
	}
	return true, run(own)
}

var readyOnce sync.Once

// OwnReady tells the run that started this one (StreamOwn) how the start
// went, once: err nil and the session's live link line, or why it didn't
// start. Call it only in a run FollowingOwn found a hand-off for.
func OwnReady(link string, err error) {
	readyOnce.Do(func() {
		if !readyPipe() {
			return // no StreamOwn to tell
		}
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

// sameStart reports whether own's window still runs as the process that
// asked: its pid, started when it did (a pid the system gives another
// process after the window exits doesn't share its start).
func sameStart(ctx context.Context, own Own) bool {
	if !processRunning(own.AgentPID) {
		return false
	}
	started, err := ProcessStart(ctx, own.AgentPID)
	return err == nil && started == own.Started
}

// maxIdentityMisses is how many checks in a row that can't read the
// window's start (ps failing) end the follow: it fails closed, without
// closing the session on one slow ps.
const maxIdentityMisses = 3

// FollowOwn follows the session the agent (window pid own.AgentPID) runs,
// without launching anything: follow's end closes when that process exits
// or is no longer the one that asked (another start: its pid given to
// another process), or when still, when given, says the window has moved
// on to another session (Claude's /clear), which winds the session up and
// closes it, as Launch's end does. A SIGTERM or SIGINT stops at once and
// leaves the stream open; a SIGHUP is ignored (there is no terminal).
// Status goes to log.
func FollowOwn(ctx context.Context, own Own, status *Status, log string, still func() bool, follow func(ctx context.Context, end <-chan struct{}) error) error {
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
		for misses := 0; ; {
			switch started, err := ProcessStart(ctx, own.AgentPID); {
			case ctx.Err() != nil:
				return
			case !processRunning(own.AgentPID) || (err == nil && started != own.Started):
				status.Printf("%s (pid %d) exited: closing the session", status.program, own.AgentPID)
				close(end)
				return
			case err != nil:
				if misses++; misses >= maxIdentityMisses {
					status.Printf("can't tell whether %s (pid %d) still runs (%v): closing the session", status.program, own.AgentPID, err)
					close(end)
					return
				}
			default:
				misses = 0
			}
			if still != nil && !still() {
				status.Printf("%s (pid %d) moved on to another session: closing this one", status.program, own.AgentPID)
				close(end)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	err := follow(ctx, end)
	if ctx.Err() != nil {
		status.Line("signalled: stopped streaming, the stream stays open; the next run resumes it")
	}
	return err
}
