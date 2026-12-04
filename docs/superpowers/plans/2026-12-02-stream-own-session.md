# Stream the agent's own session (`entire stream <agent>` run by the agent) Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** When the user asks their agent "stream this session", the agent runs
`entire stream <agent>` from its shell tool, and that streams the agent's own
running session to Entire: the whole transcript so far, then live, closed when
the agent quits. No new command, no quitting and resuming.

**Architecture:** Each agent command (`internal/stream/{claude,codex,pi,opencode}`)
gains one early branch: run with no agent arguments from inside its own agent
(the agent's marker in the environment), it finds the session (the agent's
session-id variable, or for Pi the session whose shell command is running) and
the agent's process, and calls `agentrun.StreamOwn`. `StreamOwn` re-runs this
command detached (so the agent's shell command returns), waits for the
background run to claim the session and check the credentials, prints the live
link and exits 0. The background run is an ordinary stream of a resumed
session (`StartStreaming` + the agent's `Follow`) whose `end` closes when the
agent's process exits, so the session is closed exactly as after a normal
`entire stream <agent>` run.

**Tech Stack:** Go, `agentrun` (launch/status/state), the agent packages'
`Locate`/`Follow`, `streamtest` fakes (fake agents and `entire` on `PATH`,
`httptest` ingest).

**Facts this plan rests on (checked 2026-12-02):**

| Agent | Marker (in its shell commands) | Session id | Agent process |
|---|---|---|---|
| Claude Code 2.1.334 | `CLAUDECODE=1` | `CLAUDE_CODE_SESSION_ID` | `CLAUDE_PID` |
| Codex 0.172.0 | `CODEX_THREAD_ID` set | `CODEX_THREAD_ID` (= `session id:`; follows `/new`) | the Codex window: the one `codex` process (not `codex app-server`) whose folder is the session's; commands run under the shared `codex app-server` service (parent pid 1), not the window |
| OpenCode 2.4.3 | `OPENCODE=1` | `OPENCODE_SESSION_ID` | the OpenCode window: the nearest ancestor `opencode` that isn't `opencode serve`, else the one such process whose folder is the session's; commands run under `opencode serve`, which outlives the window |
| OpenCode 1.19.6 | `OPENCODE=1`, `OPENCODE_PID` | none | `OPENCODE_PID` |
| Pi 0.70.2 | `PI_CODING_AGENT=true` (set process-wide in `cli.js`) | none (the session whose bash call is running) | the parent of the `bash -c` that runs the command: the `pi` process |

Codex's sandbox sets `CODEX_SANDBOX=seatbelt` and hides `ps`; outside it (an approved escalation) `CODEX_SANDBOX` is unset, but `CODEX_SANDBOX_NETWORK_DISABLED=1` **stays set**, so it can't be the test.

**Decisions (settled with the user):**
- Same command, no new subcommand and no new flag. The hand-off to the
  background run is an environment variable, as `ENTIRE_STREAM_SELF` is.
- The whole transcript, then live (the resume path: an open stream resumes
  from its last ack, a closed one starts a new stream with the whole session).
- Closing behaves as today: the agent quitting closes the session. Ctrl-C in
  the agent is the agent's.
- OpenCode 1 is refused ("update OpenCode, or quit and resume it under
  `entire stream opencode`"). Windows is refused in this first cut
  (follow-up), since finding the agent's process needs the ancestor walk.
- Plans are not committed (`docs/superpowers/` stays out of git).

**Constraints for whoever executes this (paste into every subagent brief):**
never use port 8787; never contact `:8082` (local test API is `:8092`); never
read, print or send real agent transcripts from `~/.claude`, `~/.codex`,
`~/.pi`, `~/.factory`, OpenCode's data or Cursor's (fixtures and scratch
sessions only); delete nothing outside scratch without asking; don't restart
servers; don't touch agent settings files; don't commit `docs/superpowers/`;
never send keys to an agent TUI with an update dialog on screen; stop any
background process you start; `mise run check` passes before every commit;
never merge PRs.

---

## File structure

| File | Change | Responsibility |
|---|---|---|
| `internal/stream/agentrun/own.go` | create | `Own` (what was found), `StreamOwn` (foreground hand-off), `FollowingOwn`/`FollowOwn` (the background run), the hand-off env and ready pipe |
| `internal/stream/agentrun/own_test.go` | create | hand-off and ready protocol, end on the agent's exit, signals |
| `internal/stream/agentrun/ancestor_unix.go` | create | `AncestorPID(match)`: walk parents with `ps -o ppid=,args=` |
| `internal/stream/agentrun/ancestor_other.go` | create | `AncestorPID` returns 0 (not unix) |
| `internal/stream/agentrun/ancestor_unix_test.go` | create | finds a named ancestor, stops at pid 1 |
| `internal/stream/agentrun/background.go` | create (from `ae173f77`) | `Detach` with `ExtraFiles` |
| `internal/stream/agentrun/detach_{unix,windows,other}.go` | create (from `ae173f77`) | `detached()` SysProcAttr |
| `internal/stream/agentrun/stream.go` | modify | `Streaming.Link(id)` |
| `internal/stream/claude/own.go` (+ `own_test.go`) | create | Claude's marker, id, pid → `StreamOwn`; the background run |
| `internal/stream/claude/claude.go` | modify `Run` | the early branch |
| `internal/stream/codex/own.go` (+ test) | create | Codex's, incl. the sandbox refusal |
| `internal/stream/pi/own.go` (+ test) | create | Pi's |
| `internal/pi/running.go` (+ test) | create | `Running(cfg, dir, command)`: the session whose last entry is a not-yet-answered bash call containing `command` |
| `internal/stream/opencode/own.go` (+ test) | create | OpenCode 2's, OpenCode 1's refusal |
| `internal/stream/streamtest/own.go` | create | `OwnAgentEnv`, a fake agent process to kill |
| `internal/agentguide/agentguide.go` | modify | "asked to stream this session: run `entire stream <agent>`" |
| `README.md`, `docs/specs/claude-stream.md`, `docs/stream-architecture.md`, `docs/stream-followups.md` | modify | docs, follow-ups |

`internal/archtest` needs no change (no new package).

---

## Chunk 0: Settle the unknowns (no code)

These change the design if they come out differently. Do them first, record
the answers at the top of this plan, and stop for the user if one fails.

**Results (2026-12-02, all done):**
- 0.1 Claude: `CLAUDE_CODE_SESSION_ID` **and** `~/.claude/sessions/<pid>.json`'s
  `sessionId` both follow `/clear`; `CLAUDE_PID` stays. Use the variable.
- 0.2 Codex: commands run under the shared `codex app-server` service
  (`~/.codex/packages/app-server-daemon/…`, parent pid 1), **not** under the
  window, so the ancestor walk can't find the window. `CODEX_THREAD_ID`
  follows `/new`. Escalated: `CODEX_SANDBOX` unset, but
  `CODEX_SANDBOX_NETWORK_DISABLED=1` still set.
- 0.3 Pi: the `bash` toolCall (with its command) is the session's last entry
  while the command runs, before its result. Commands run as `bash -c` under
  the `pi` process.
- 0.4 OpenCode 2: commands run under `opencode serve` (the window's child
  when that window started the service; `--standalone`: the window's
  private server). On quitting the window, the service lives on (re-parented
  to pid 1). The window process's folder (`lsof -d cwd`) is the session's.
- **Decision (user, option C):** the end signal for every agent is its
  window process exiting. Claude: `CLAUDE_PID`. Pi: an ancestor. Codex and
  OpenCode 2: the one window process of that agent whose working folder is
  the session's folder (OpenCode 2 tries the ancestor walk first). Two such
  windows in the folder → refuse: "two <agent> windows are open in this
  folder: quit one, or quit and run `entire stream <agent>:<id>`". No idle
  rule (the earlier idle option is gone from Chunks 1 and 5).

### Task 0.1: Claude's id after `/clear`

- [ ] In a scratch repo (`mkdir -p $SCRATCH/own && cd $_ && git init`), start
  `claude`, ask it to run `echo $CLAUDE_CODE_SESSION_ID $CLAUDE_PID`, then
  `/clear`, ask again.
- [ ] Also read only the `sessionId` key of `~/.claude/sessions/$CLAUDE_PID.json`
  each time (`jq -r .sessionId`; no other keys, never transcripts).
- [ ] Record: does the variable follow `/clear`? Does the pid file? **Use
  whichever follows; if neither, the command refuses when the two disagree.**

### Task 0.2: Codex's process outside the sandbox

- [ ] In the scratch repo, `codex` (TUI), ask it to run
  `ps -o ppid=,args= -p $PPID` **with escalation** (outside the sandbox).
- [ ] Record the ancestor chain: is the nearest `codex` ancestor the TUI
  process (the one that exits on `/quit`)? Also check `CODEX_THREAD_ID` after
  `/new`, and that `CODEX_SANDBOX_NETWORK_DISABLED` is **absent** in the
  escalated command (`env | grep CODEX_SANDBOX`). If Codex sets it there too,
  the sandbox refusal (Task 3.1) must key on something else (e.g. try the
  network), or every escalated run would be refused.

### Task 0.3: Pi saves the bash call before running it

- [ ] Needs a working Pi login (it failed here with "No API key for
  provider: anthropic"; ask the user to run this one or fix their login).
- [ ] Ask Pi to run `sleep 20` and, while it sleeps, `tail -n 1` the newest
  file of Pi's session folder for the scratch repo (scratch session only).
- [ ] Record: is the last entry an assistant message whose `toolCall` (bash)
  holds the command, with no result yet? If not, Pi uses the fallback:
  the newest session of the folder modified in the last 10 s, refused when
  two are.

### Task 0.4: OpenCode 2's end signal

Shell commands run under OpenCode's server (the shared background service by
default), which outlives the TUI, so the agent's process can't be watched.

- [ ] With the scratch OpenCode 2 (`$SCRATCH/oc2/oc2.sh`, own XDG folders,
  `--standalone` or its own `service set port`), start the TUI, then check
  what tells that a TUI is still on a session: `opencode session list
  --format json` fields, the server's HTTP API (`/session/status`, an event
  stream), connected clients.
- [x] (Done: see Results; superseded by option C.) Record the signal. **If there is none, OpenCode 2 uses the idle rule:
  stop (leaving the stream open, resumable) after 30 minutes with no change
  to the session, as Codex's `TurnIdle` does**, and the docs say so.
- [ ] Do not touch the user's own OpenCode 2 (`~/.local/opencode2`, its
  running service).

---

## Chunk 1: `agentrun`: the hand-off and the background run

Branch: `git switch -c stream-own-session origin/main`.

### Task 1.1: Find an ancestor process

**Files:** create `internal/stream/agentrun/ancestor_unix.go`,
`ancestor_other.go`, `ancestor_unix_test.go`.

- [ ] **Step 1: failing test** (`ancestor_unix_test.go`, `//go:build unix`).
  The test re-runs its own binary under a `sh` whose command line carries a
  marker; `; :` keeps `sh` alive as the helper's parent. The helper prints
  `AncestorPID` for that marker, which must be the `sh`'s pid.

```go
const ancestorMark = "own-ancestor-mark"

func TestAncestorPIDFindsTheNamedAncestor(t *testing.T) {
	cmd := exec.Command("sh", "-c", os.Args[0]+" -test.run=^TestAncestorHelper$; : "+ancestorMark)
	cmd.Env = append(os.Environ(), "ENTIRE_TEST_ANCESTOR=1")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("helper: %v", err)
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
	fmt.Println(AncestorPID(func(a string) bool { return strings.Contains(a, ancestorMark) }))
}

func TestAncestorPIDNoneMatches(t *testing.T) {
	if got := AncestorPID(func(string) bool { return false }); got != 0 {
		t.Fatalf("AncestorPID(none) = %d, want 0", got)
	}
}
```

- [ ] **Step 2:** `go test ./internal/stream/agentrun -run Ancestor -v` → FAIL (undefined).
- [ ] **Step 3: implement** (`ancestor_unix.go`):

```go
//go:build unix

package agentrun

// AncestorPID is the nearest ancestor of this process (its parent first)
// whose command line (ps's args) match accepts; 0 when none is, up to pid 1
// or maxAncestors up.
func AncestorPID(match func(args string) bool) int {
	return ancestorPID(os.Getppid(), match)
}

const maxAncestors = 32

func ancestorPID(pid int, match func(string) bool) int {
	for i := 0; i < maxAncestors && pid > 1; i++ {
		parent, args, err := parentOf(pid)
		if err != nil {
			return 0
		}
		if match(args) {
			return pid
		}
		pid = parent
	}
	return 0
}

// parentOf is pid's parent and command line, from ps (macOS and Linux).
func parentOf(pid int) (int, string, error) {
	out, err := exec.Command("ps", "-o", "ppid=,args=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec,noctx // our arguments; ps returns at once
	if err != nil {
		return 0, "", fmt.Errorf("ps %d: %w", pid, err)
	}
	ppid, args, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	n, err := strconv.Atoi(ppid)
	if err != nil {
		return 0, "", fmt.Errorf("ps %d: %q", pid, out)
	}
	return n, strings.TrimSpace(args), nil
}
```

`ancestor_other.go` (`//go:build !unix`): `func AncestorPID(func(string) bool) int { return 0 }`.
If lint's `noctx` objects, take a `ctx` and use `CommandContext`.

- [ ] **Step 4:** test passes; `GOOS=windows go vet ./internal/stream/agentrun` passes.
- [ ] **Step 5:** commit `agentrun: find the nearest ancestor process by its command line`.

### Task 1.2: Detach, restored, with a ready pipe

**Files:** create `background.go` (only `Detach`), `detach_unix.go`,
`detach_windows.go`, `detach_other.go`, from `git show ae173f77:internal/stream/agentrun/<file>`.

- [ ] Restore the four files; drop `FollowConfig`/`Follow` from `background.go`.
- [ ] Change `Detach` to `Detach(ctx, bin, args, dir string, env []string, extra []*os.File) (int, error)`:
  `env` is the child's **whole** environment (`cmd.Env = env`, not
  `os.Environ()` plus extras, so `StreamOwn` can drop the agent markers), and
  `extra` is `cmd.ExtraFiles` (the child sees the first as fd 3).
- [ ] `go build ./... && GOOS=windows go build ./...`; commit
  `agentrun: Detach, a background run of this command (from ae173f77)`.

### Task 1.3: `Streaming.Link`

**Files:** modify `internal/stream/agentrun/stream.go`.

- [ ] Add `link func(id string) string` to `Streaming`, set in
  `StartStreaming` to `func(id string) string { return liveLink(id, apiURL, repoID) }`,
  and:

```go
// Link is session id's live link line, as the starter prints it.
func (s *Streaming) Link(id string) string { return s.link(id) }
```

- [ ] Commit with Task 1.4.

### Task 1.4: `StreamOwn` and the background run

**Files:** create `internal/stream/agentrun/own.go`, `own_test.go`.

The protocol: the foreground run starts this command again, detached, with
`ENTIRE_STREAM_OWN=<agent window pid>:<session id>` and a pipe on fd 3. The
background run claims the session and checks the credentials
(`StartStreaming`), writes `ok <link line>\n` or `error <message>\n` to fd 3
and closes it, then follows until the agent's process exits. The foreground
run waits up to `ownReadyTimeout` (30 s) for that line, prints it for the
agent (its stdout is what the agent reads) and exits 0, or returns the error.
On a timeout it **kills the background run** (`Detach`'s pid), so no stream
goes on that the agent was told failed.

The background run's environment: `ENTIRE_STREAM_OWN` is unset as soon as
`FollowingOwn` reads it, and `StreamOwn` drops the agent markers
(`CLAUDECODE`, `CLAUDE_CODE_SESSION_ID`, `CLAUDE_PID`, `CODEX_THREAD_ID`,
`CODEX_SESSION_ID`, `OPENCODE`, `OPENCODE_SESSION_ID`, `OPENCODE_PID`,
`PI_CODING_AGENT`) from the environment it passes, so nothing the
background run starts (`entire`, `git`, `opencode export`, the self-update)
takes itself for a command run by the agent. `FollowingOwn` also marks fd 3
close-on-exec (`syscall.CloseOnExec(ownReadyFD)`), so those children don't
inherit the pipe's write end and hold it open after the run dies.

The agent command's flags reach the background run: `StreamOwn`'s `args` are
the command name plus `--context NAME` when one was given (`o.Options`).

**Test seam:** `own.go` has `var selfExe = os.Executable`; tests point it at
the test binary, whose `TestMain` (`own_main_test.go`) runs as the background
run when `ENTIRE_TEST_OWN_HELPER` says so, in the mode that variable names
(`ok`, `error`, `hang`), the pattern of `codex_unix_test.go:64-70`.

**Zombies:** `processRunning` is `kill(pid, 0)`, which succeeds on an
unreaped zombie. Every test that kills a fake agent it started must `Wait`
for it right after, or `end` never closes.

- [ ] **Step 1: failing tests** (`own_test.go`, unix):
  1. `TestStreamOwnReportsTheLink`: helper mode `ok` writes
     `ok live: https://x/s` → the writer gets
     `Streaming this Claude session (s1) to Entire: live: https://x/s` and
     `It closes when claude quits.`; returns nil.
  2. `TestStreamOwnReturnsTheRefusal`: helper writes `error session s is streamed by …` → error contains it.
  3. `TestStreamOwnTimesOut`: helper mode `hang` writes nothing and sleeps → error after the (test-shortened) timeout, and the helper process is gone (killed).
  4. `TestFollowOwnEndsWhenTheAgentExits`: start `sleep 30` as the "agent";
     `FollowOwn` with a follow that records `end`; kill the sleep **and
     `Wait` it** → `end` closes within 2 s and `FollowOwn` returns the
     follow's result.
  5. `TestFollowOwnStopsOnSIGTERM`: in a helper subprocess (not the test
     process itself), `FollowOwn` with a follow blocked on ctx; SIGTERM the
     helper → it reports ctx cancelled with `end` not closed (stream left
     open) and the status line, and exits.
  6. `TestFollowingOwn`: parses `pid:id`; rejects pid ≤ 0, an empty id,
     junk; unsets the variable.
- [ ] **Step 2:** run → FAIL.
- [ ] **Step 3: implement** (`own.go`):

```go
package agentrun

// ownEnv hands a session to the background run StreamOwn starts:
// "<agent window pid>:<session id>".
const ownEnv = "ENTIRE_STREAM_OWN"

// selfExe is this program, which StreamOwn runs again (tests: the test
// binary).
var selfExe = os.Executable

// ownReadyFD is the pipe the background run reports its start on.
const ownReadyFD = 3

// ownReadyTimeout bounds the wait for the background run's start.
var ownReadyTimeout = 30 * time.Second

// Own is the agent session a command run by the agent itself streams.
type Own struct {
	SessionID string
	AgentPID  int // the agent's window process; its exit closes the stream
}

// StreamOwn hands own to a detached run of this command (args: the agent
// command's, e.g. {"claude"}), so the agent's shell command returns while
// the session streams, and reports to out (what the agent reads) once that
// run has claimed the session and checked the credentials.
func StreamOwn(ctx context.Context, own Own, agent string, args []string, repo string, out io.Writer) error {
	exe, err := selfExe()
	if err != nil {
		return fmt.Errorf("find this program: %w", err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("the background stream's pipe: %w", err)
	}
	defer r.Close()
	handoff := fmt.Sprintf("%s=%d:%s", ownEnv, own.AgentPID, own.SessionID)
	// Detach takes the full environment here (withoutAgentMarkers(os.Environ())
	// plus handoff), not os.Environ() plus extras: adapt its signature.
	pid, err := Detach(ctx, exe, args, repo, append(withoutAgentMarkers(os.Environ()), handoff), []*os.File{w})
	w.Close()
	if err != nil {
		return err
	}
	line, err := readLine(r, ownReadyTimeout)
	switch {
	case err != nil:
		if p, ferr := os.FindProcess(pid); ferr == nil {
			_ = p.Kill() //nolint:errcheck // it may have exited already
		}
		return fmt.Errorf("the background stream of %s session %s didn't start: %w", agent, own.SessionID, err)
	case strings.HasPrefix(line, "ok "):
		fmt.Fprintf(out, "Streaming this %s session (%s) to Entire: %s\nIt closes when %s quits.\n", agent, own.SessionID, strings.TrimPrefix(line, "ok "), agent)
		return nil
	default:
		return errors.New(strings.TrimPrefix(line, "error "))
	}
}

// FollowingOwn is the session handed to this run by StreamOwn, if any. It
// unsets ownEnv and marks the ready pipe close-on-exec, so nothing this run
// starts inherits either.
func FollowingOwn() (Own, bool) {
	/* parse "pid:id": pid > 0, id != "";
	   os.Unsetenv(ownEnv); syscall.CloseOnExec(ownReadyFD) */
}

// withoutAgentMarkers is env without the agents' markers (the list above).
func withoutAgentMarkers(env []string) []string

// OwnReady reports the background run's start (err nil: line is the link
// line) on the ready pipe and closes it. Safe to call once.
func OwnReady(line string, err error) { /* os.NewFile(ownReadyFD, "ready"); write "ok "+line or "error "+err; close */ }

// FollowOwn follows the session the agent (pid own.AgentPID) runs, without
// launching anything: follow's end closes when that process exits, which
// closes the session as Launch's end does. SIGTERM or SIGINT stops at once
// and leaves the stream open; SIGHUP is ignored (no terminal).
func FollowOwn(ctx context.Context, own Own, status *Status, log string, follow func(ctx context.Context, end <-chan struct{}) error) error {
	if err := status.toLog(log); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	signal.Ignore(syscall.SIGHUP)
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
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
```

(`readLine`: a goroutine reading one line with `bufio.Reader`, raced
against a timer.)

- [ ] **Step 4:** `go test -race ./internal/stream/agentrun -run 'Own' -v` → PASS.
- [ ] **Step 5:** `mise run check`; commit
  `agentrun: StreamOwn hands an agent's own session to a background stream`.

### Task 1.5: The agent's window in a folder

**Files:** modify `ancestor_unix.go`, `ancestor_other.go`,
`ancestor_unix_test.go`.

Codex and OpenCode 2 run commands under a shared service, so their window
isn't an ancestor (Chunk 0 results). The window is the one process of the
agent whose working folder is the session's.

```go
// ErrNoWindow and ErrSeveralWindows: WindowPID found none, or more than one.
var (
	ErrNoWindow       = errors.New("no window of the agent is open in this folder")
	ErrSeveralWindows = errors.New("several windows of the agent are open in this folder")
)

// WindowPID is the one process of this user whose command's first word has
// base name, whose args contain none of skip (the agent's service, e.g.
// "app-server", "serve"), and whose working folder is dir (resolved, as
// lsof reports it).
func WindowPID(ctx context.Context, name string, skip []string, dir string) (int, error)
```

Unix: `ps -U $UID -o pid=,args=` for candidates, then
`lsof -a -p <pid> -d cwd -Fn` for each (the `n` line). Not unix:
`ErrNoWindow`.

- [ ] Tests (unix): start two `sh -c 'exec -a fakeagent sleep 30'`-style
  processes (or a script named `fakeagent`) in two temp folders → `WindowPID`
  finds the one in folder A; a third in A → `ErrSeveralWindows`; one with
  `serve` in its args in A is skipped; none → `ErrNoWindow`. Kill **and
  `Wait`** them after.
- [ ] Implement; `mise run check`; commit
  `agentrun: WindowPID, the agent's window in a folder`.

---

## Chunk 2: Claude

### Task 2.1: the branch in `entire stream claude`

**Files:** create `internal/stream/claude/own.go`, `own_test.go`;
modify `internal/stream/claude/claude.go` (`Run`, after `parseClaudeFlags`);
create `internal/stream/streamtest/own.go`.

Rules (in `own.go`):
- `ownClaude(env func(string) string, args []string) (agentrun.Own, bool, error)`:
  inside when `CLAUDECODE=1` **and** no arguments after `--` (`o.args` empty).
  Arguments given → today's behaviour (launch), unchanged.
- id = `CLAUDE_CODE_SESSION_ID` (or the pid file's `sessionId`, per Task 0.1);
  missing → error "Claude didn't say which session this is (no
  CLAUDE_CODE_SESSION_ID): update Claude Code, or quit and run `entire stream claude -- --resume <id>`".
- pid = `CLAUDE_PID`, accepted only when `AncestorPID` reaches it (a stale or
  planted pid isn't watched); else the nearest ancestor whose args' first word
  has base `claude`.
- Already streamed: before detaching, read the session's lock holder in the
  checkout's stream state (`livestream.ReadHolder`, through a new exported
  `agentrun.Holder(repo, id) (holder string, running bool)` built like
  `selfSessions`' read of the state). A live holder (its pid running) →
  print "This session is already streaming (by <holder>)." and return nil.
  That covers both a launch by `entire stream claude` and an earlier ask
  (holder `entire stream claude (from Claude)`). "Live" is
  `processRunning(holder.PID)`, as `Status.refused` checks (stream.go:148).
  Known limit: a crashed holder whose pid was reused reads as live, and the
  ask says "already streaming"; the user can quit and resume. A race between two asks is
  still caught by the background run's `Claim` (`SessionStreamedError`),
  which goes back through the ready pipe as an error.
- `runtime.GOOS == "windows"` → error "not yet on Windows: quit and run
  `entire stream claude -- --resume <id>`".

Background run (`Run`, first thing after flags):

```go
if own, ok := agentrun.FollowingOwn(); ok {
	return runOwn(ctx, o, own, errout)
}
```

`runOwn` (in `own.go`): every failure before the stream starts is reported
with `agentrun.OwnReady("", err)` and returned; `s` is used only after a nil
error:

```go
project, home, err := checkoutAndHome(ctx)
if err != nil { agentrun.OwnReady("", err); return err }
status := agentrun.NewStatus(errout, "Claude", claudeBinName, "")
cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line}
session, err := agent.Locate(cfg, own.SessionID) // must be in the checkout
if err != nil { err = fmt.Errorf("the Claude session to stream: %w", err); agentrun.OwnReady("", err); return err }
s, err := agentrun.StartStreaming(ctx, o.Options, project, session.ID, status, "entire stream claude (from Claude)")
if err != nil { agentrun.OwnReady("", err); return err }
defer s.Client.Close()
logPath, err := agentrun.RunLog(project.Repo, claudeBinName, session.ID)
if err != nil { agentrun.OwnReady("", err); return err }
agentrun.OwnReady(s.Link(session.ID), nil)
err = agentrun.FollowOwn(ctx, own, status, logPath, func(ctx context.Context, end <-chan struct{}) error {
	return agent.Follow(ctx, cfg, session, s.Starter, end)
})
s.Client.Close()
status.Summary(s.Starter.Started(), project.Repo)
return err
```

(errout is the background run's stderr: nil from `Detach`, so `Summary`'s
problems go to the log only, which is right: nobody is at a terminal.)

**Test binary:** the Claude tests run the background run as the test
binary itself: `own_main_test.go`'s `TestMain` runs `Run(ctx, os.Args[2:], …)`
(`os.Args[1]` is the subcommand name `claude`, which the real binary's root
command consumes; `internal/stream` can't be imported here, a cycle)
when `ENTIRE_TEST_STREAM_MAIN=1`, and the test sets `agentrun`'s `selfExe`
(through an `export_test.go` setter) to the test binary, so `Detach`
re-runs it with `claude` as its argument and `TestMain` dispatches.

- [ ] **Step 1: failing tests** (`own_test.go`, unix, with `streamtest`):
  1. `TestClaudeRunByClaudeStreamsItsOwnSession`: a transcript with 3 lines
     for session `s1` in a fake Claude home (`streamtest.ClaudeLine`), a
     `sleep 60` started by the test as "claude" (wrap: `streamtest.OwnAgent(t, "claude")`
     returns a process whose args start with `claude`, e.g. a script named
     `claude` that `exec sleep 60`), env `CLAUDECODE=1`,
     `CLAUDE_CODE_SESSION_ID=s1`, `CLAUDE_PID=<pid>`; run `entire-stream claude`
     as a child **of that fake claude** (so the ancestor check passes: the
     fake script runs the test binary, then sleeps).
     Expect: the command's stdout says `Streaming this Claude session (s1)`
     with the ingest's link, exits 0 within 5 s; the ingest receives
     `session.open` and the 3 lines; appending a 4th line arrives; killing
     the fake claude → `session.close` reason `ended`; the background process
     is gone (`streamtest.WaitFor`).
  2. `TestClaudeRunByClaudeWithArgumentsLaunches`: `CLAUDECODE=1` plus
     `-- --resume s1` → today's launch path (fake claude on PATH runs).
  3. `TestClaudeRunByClaudeWithoutSessionID`: `CLAUDECODE=1` only → error names `CLAUDE_CODE_SESSION_ID`, nothing started.
  4. `TestClaudeRunByClaudeAlreadyStreaming`: session held by a live holder
     (`streamtest.HoldSession`) → "already streaming", exit 0, nothing
     detached.
  6. `TestClaudeRunByClaudeTwiceAtOnce`: two runs started together → one
     streams, the other exits 0 saying "already streaming" or returns the
     `SessionStreamedError` from the pipe; one `session.open` at the ingest.
  7. `TestClaudeRunByClaudeWithContext`: `--context NAME` reaches the
     background run (the fake `entire` on PATH records `--context NAME`).
  5. `TestClaudeRunByClaudeAfterAClosedStream`: a closed stream state for
     `s1` → a new stream with the whole transcript (`session.open` seq 1, 3 lines).
- [ ] **Step 2:** `go test ./internal/stream/claude -run RunByClaude -v` → FAIL.
- [ ] **Step 3:** implement `own.go`, the two branches in `Run`, and
  `streamtest/own.go` (`OwnAgent(t, name, child ...string)`: writes a script
  `name` that runs `child` then `exec sleep 600`, starts it, and returns a
  `Kill()` that kills **and `Wait`s** it, also called in cleanup).
- [ ] **Step 4:** tests pass with `-race`; also `go test ./internal/stream/...`.
- [ ] **Step 5:** `mise run check`; commit
  `stream claude: run by Claude, streams Claude's own session`.

---

## Chunk 3: Codex

### Task 3.1: `entire stream codex` run by Codex

**Files:** create `internal/stream/codex/own.go`, `own_test.go`; modify
`internal/stream/codex/codex.go` (`Run`).

Rules: inside when `CODEX_THREAD_ID` is set and no agent arguments. Refuse
when `CODEX_SANDBOX` is set (`seatbelt`; not `CODEX_SANDBOX_NETWORK_DISABLED`, which stays set outside it): "Run this outside Codex's sandbox
(approve running it unsandboxed): streaming needs the network." pid =
`agentrun.WindowPID("codex", []string{"app-server"}, session dir)` (Task 1.5).
Session = `agent.Resume(cfg, id)`. The background run mirrors `Run`'s setup
exactly, including what `Run` does after `StartStreaming`:
`cfg.Claim, cfg.OtherCodex = s.Client.Claim, otherCodex` (codex.go:153-155:
a rollout log is touched only under its stream state lock). Then
`agent.Follow(ctx, cfg, session, s.Starter, end)` with no `Quit` (nothing
presses Ctrl-C here; the agent's exit closes, and a turn still running when
Codex exits is drained as today). Failures before the stream starts go to
`OwnReady("", err)` as in Claude's `runOwn`.

- [ ] Tests (as Chunk 2, with `streamtest.WriteCodexRollout`): streams own
  session then closes on the fake codex's exit; sandbox refusal; arguments →
  launch; `CODEX_THREAD_ID` naming no rollout → error, nothing started.
- [ ] Implement, `mise run check`, commit
  `stream codex: run by Codex, streams Codex's own session`.

---

## Chunk 4: Pi

### Task 4.1: `pi.Running`

**Files:** create `internal/pi/running.go`, `running_test.go`.

```go
// Running is the session of dir whose last entry is a bash tool call, not
// yet answered, whose command contains command (the agent's call that runs
// `entire stream pi`): Pi saves the call before it runs it (Task 0.3). It
// fails with ErrUnknownSession when no session is, and with
// ErrSeveralRunning (a new sentinel in locate.go's var block, next to
// ErrAmbiguousID) when more than one is.
func Running(cfg Config, dir, command string) (Session, error)
```

Only the store's newest few files (modified in the last minute) are read,
and only their last line. (Task 0.3's fallback, if Pi doesn't save first:
the one file of dir modified in the last 10 s.)

- [ ] Tests with `streamtest.WritePiSession` fixtures: one running call →
  found; the call answered → none; two sessions running it → ambiguous; a
  call in another folder → none.
- [ ] Implement; commit `pi: Running, the session whose bash call is running`.

### Task 4.2: `entire stream pi` run by Pi

**Files:** create `internal/stream/pi/own.go`, `own_test.go`; modify `pi.go` (`Run`).

Rules: inside when `PI_CODING_AGENT=true` and no agent arguments; session =
`agent.Running(cfg, cwd, "entire stream pi")`; pid = nearest ancestor whose
args contain `pi-coding-agent` or whose first word's base is `pi`.

- [ ] Tests as Chunk 2 with a fake `pi` script; commit
  `stream pi: run by Pi, streams Pi's own session`.

---

## Chunk 5: OpenCode

### Task 5.1: `entire stream opencode` run by OpenCode

**Files:** create `internal/stream/opencode/own.go`, `own_test.go`; modify `opencode.go` (`Run`).

Rules: inside when `OPENCODE=1` and no agent arguments.
`OPENCODE_SESSION_ID` missing → refuse: "OpenCode 1 doesn't say which
session this is: update OpenCode, or quit and run `entire stream opencode --
--session <id>`". The background run mirrors `Run`'s setup in order
(opencode.go:148-158): `project.ExcludeState`, `refuseTrackedLogs`,
`openCodeConfig`, then `agent.Locate(ctx, cfg, id)`, `StartStreaming`, and
`Follow` as `Run` wires it. pid = the nearest ancestor whose first word's
base is `opencode` and whose args don't contain `serve`, else
`agentrun.WindowPID("opencode", []string{"serve"}, session dir)`.

- [ ] Tests with `streamtest.NewFakeOpenCode` (version 2): streams own
  session, closed when the fake window exits while a fake `opencode serve`
  lives on; two fake windows in the folder → refused; OpenCode 1 refusal.
- [ ] Commit `stream opencode: run by OpenCode 2, streams its own session`.

---

## Chunk 6: The guide and the docs

### Task 6.1: agent guide

**Files:** modify `internal/agentguide/agentguide.go` (and its test's
expected text, and the guide file it writes).

- [ ] Add: "If the user asks you to stream this session to Entire, run
  `entire stream <your agent: claude, codex, pi or opencode>` (Codex:
  outside the sandbox). It streams this session, from its start, and returns;
  tell the user the link it prints."
- [ ] `go test ./internal/agentguide`; commit.

### Task 6.2: docs

- [ ] `README.md`: under "Resuming a session", a short "Already in a
  session?" paragraph (ask the agent, or run `entire stream <agent>` from its
  shell; the table of what each agent needs; OpenCode 1 and Windows not yet).
  Replace "A session started without `entire stream` isn't streamed: quit it
  and resume it" accordingly.
- [ ] `docs/specs/claude-stream.md`: a section "Run by the agent itself":
  the trigger, how each agent's session and process are found, the
  background run, the ready line, the close on the agent's exit, the
  refusals; note these sessions can't get follow-up 114's downstream
  messages (stream doesn't own their terminal).
- [ ] `docs/stream-architecture.md`: `agentrun` row gains `StreamOwn`/`FollowOwn`.
- [ ] `docs/stream-followups.md`: Windows support (ancestor walk via
  toolhelp); OpenCode 1; 114's note on own-session streams; asking the agents' services whether a window still has the session (exact, for two windows in one folder).
- [ ] Commit `docs: entire stream <agent> run by the agent`.

---

## Chunk 7: Live verification

With the real agents, in a scratch repo, against the local recording ingest
(`ENTIRE_STREAM_API=http://127.0.0.1:<free port, not 8787/8082>`,
`ENTIRE_STREAM_REPO_ID=01KTESTSTREAMQAQAQAQAQAQAQ`), the built plugin on
`PATH` through `entire` (`ENTIRE_PLUGIN_DIR`):

- [ ] Claude, Codex (unsandboxed approval), Pi (user's login), OpenCode 2
  (scratch copy): start the agent plainly, chat a turn, ask "stream this
  session to Entire". Check: the agent runs the command and shows the link;
  the ingest has the earlier turn; a new turn arrives live; quitting the
  agent → `session.close` (OpenCode 2: per Task 0.4); no `entire-stream`
  process left.
- [ ] Ask twice → the second says "already streaming".
- [ ] One production check with Claude (as for PR #79): the session shows
  live on entire.com, then closed after quitting.
- [ ] `mise run check`, push, PR with the trail link; watch the trail
  (confidence must be above risk) and CI.
