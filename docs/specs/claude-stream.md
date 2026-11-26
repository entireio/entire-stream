# Claude stream to entire-api

Status: implemented (all phases of [the plan](claude-stream-plan.md);
`entire stream claude` checked end to end with real Claude against a local
entire-api). Still open: the [open items](#open-items) below, Claude's
interactive TUI and permission prompts under `entire stream claude` (a human
check), and [the follow-ups](../stream-followups.md). Usage is in the
README. This is the final implementation, with its own command
(`entire stream`, binary `cmd/entire-stream`, named so in Phase E of
[the command shape spec](stream-command.md)). It was built next to an earlier ACP
prototype and never imported it; the prototype (whose command had the same
name) was deleted after `ef1e35c` (Phase D), and the references to it below
are historical.

## Goal

Stream an ordinary Claude Code session (and its subagents) to entire-api's
live-session ingest, read-only, so entire.io shows it live. The content is the
agent's own transcript, converted with the CLI's transcript library, so the live
view folds exactly like checkpoints do.

References:

- Protocol: `docs/stream-protocol.md` on `soph/stream-protocol-spec` (28f8727).
- Server: entire-api `soph/live-session-stream` (+ `soph/live-session-snapshot-state`),
  `docs/live-sessions.md` there for the differences from the protocol draft.
- Library: `github.com/entireio/cli/transcript` (`Record`, `Folder`,
  `NewClaudeAdapter`).

## Scope

In:

- Claude Code sessions in the current checkout, and their subagent
  transcripts, followed by native file notifications: one launched through
  `entire stream claude` (a new one, its ID known before it starts, or one
  it resumes). No hooks; a session `entire stream` doesn't launch isn't
  streamed (its terminal is to carry messages to the agent, follow-up 114).
- `entire stream claude`: start the stream and run `claude` in the same
  terminal; `entire stream list`.
- Each successful edit as a `files.edited` event (`sessionsource/6`), and
  `entire stream list --live [--touching [paths…]]`: the repo's live
  sessions, or those that edited given files ([below](#live-sessions-touching-files)).
  Telling the person or the agent automatically while a session streams is
  not in this change: it is to be designed with collaboration and comments
  ([follow-up 83](../stream-followups.md)).
- Resume after network failures and process restarts without losing or
  duplicating anything.

Deferred (tracked, not forgotten; the first four are in [the follow-ups](../stream-followups.md), with more found while building):

| Item | Why deferred | How it comes back |
| --- | --- | --- |
| The repo's redaction settings | Built-in rules are applied (`sessionsource/5`, below); the CLI has no helper yet that loads a repo's config without its git strategy | A small exported CLI helper that loads a repo's redaction config, called before streaming (follow-up 1) |
| `turn.start` / `turn.end` | Postponed: the CLI library's turn markers are not settled | New event kinds from the records, format version bump; events keep `turn` 0 until then |
| Heartbeat | Server has no seq-less liveness signal | Empty-batch heartbeat proposed by the server side; open sessions silent > 1 h drop out of the session list until then (still reachable by ID) |
| Image externalization | Images stream inline as base64 (see the size caps); they count toward the server's 32 MiB per session | The CLI's image externalization in its adapters (follow-up 7) |
| Other agents (ACP-driven) | One provider first; Pi, Droid, Cursor, Codex and OpenCode have since come back this way | One new agent package next to `claude`; nothing else changes (Codex's package hands over the session's saved rollout file, or, for a session Codex saved in more than one file, a redacted log of their lines in order, as the transcript; OpenCode's a redacted log of its exports' messages, with a drop line for each message the session no longer has) |

## Architecture

The layers, what each one hides, and where future additions go are described in
[the stream architecture](../stream-architecture.md).

Dependencies point down only. No package imports a sibling or a package above it.

```text
                 stream               wiring only: the root command, list;
                   |                  stream/claude (one per agent), on stream/agentrun
                /     |     \     \
           claude     |      \    entireapi
              \       |       \
             sessionsource     \
                    \           \
                     livestream ◀┘  entireapi satisfies livestream.Credentials (no import)
```

| Package | Owns | Must not know | Imports |
| --- | --- | --- | --- |
| `internal/livestream` | The protocol: seq, ack, send buffer, POSTs, retries, stream state files | Agents, transcripts, the CLI library, the `entire` binary | stdlib |
| `internal/sessionsource` | Reading a transcript with an adapter, redaction, the event sequence, `ResetTo`, size caps | Claude, fsnotify, HTTP | `livestream`, `cli/transcript` (`Record`), `cli/redact` |
| `internal/claude` | Where Claude transcripts live (finding a session, listing the checkout's), which changes concern it, building the Claude adapter | HTTP, git, seq/ack, event shapes, Claude's settings | `sessionsource`, `trigger`, `cli/transcript` (`NewClaudeAdapter`), `localfs` (no `net/http`) |
| `internal/trigger` | Native file notifications on folders, the debounce, the end settle | Sessions, transcripts, agents, HTTP | `localfs`, `fsnotify` |
| `internal/entireapi` | Token and repo target from the `entire` CLI, caching | Everything else | stdlib (`os/exec`) |
| `internal/stream` | `entire stream`: a cobra root that only lists its subcommands; `list`, which gathers every agent's sessions; `version`, `agent-help`, `agent-guide`, `init-agents`, `check-edit` | Any agent's internals | `agentguide`, `stream/agentrun`, the agent commands, `livestream`, `spf13/cobra`, `charmbracelet/lipgloss` and the CLI's `interactive` and `palette` (`list`'s table) |
| `internal/agentguide` | The guide for coding agents and `init-agents`' writing of it (`.entire/stream-guide.md`, its block in `AGENTS.md` and `CLAUDE.md`, and with `--pi` the Pi extension `.pi/extensions/entire-stream.ts`; with `--claude`, `--codex`, `--opencode` the edit check's hooks and plugin), and `check-edit`'s reading of a hook's input and its answer | Any agent's internals, the network | `localfs`, `yuin/goldmark`, `mvdan.cc/sh/v3/syntax` |
| `internal/stream/claude` (and `stream/pi`, `stream/droid`, `stream/cursor`) | One agent's command (`entire stream claude`): its flags and `-h`, the reading of claude's arguments, its run and `List` | Another agent | `stream/agentrun`, `internal/claude`, `spf13/cobra` |
| `internal/stream/agentrun` | What the agent commands share: the checkout (git) and its state folder, the stream (`StartStreaming`), running the agent (`Launch`), the status and its logs, and `list --live` (`ListLive`) | Any agent | `sessionsource`, `livestream`, `entireapi`, `selfupdate`, `localfs`, `spf13/cobra` |

The agent package's only jobs are *where* the transcript is and *when* it
changed. Code it took from the prototype's `internal/streamobserver` (safe
paths, directory watch; historical, in git history up to `ef1e35c`) was
copied, not shared; only `internal/localfs` (rooted file helpers) is shared.

### Interfaces

```go
// livestream
type Event struct {
	Kind string          // "session.open", "records", "subagent.spawned", "config", "files.edited", "session.close"
	Turn int             // 0 = none
	TS   time.Time
	Body json.RawMessage
	Pos  int64 // not sent: how far into its input the source had read (0: not told)
}

// Positioner is a Source that tells how far into its input it has read,
// past its last event (lines that produced none); sessionsource's does.
type Positioner interface{ Position() int64 }

// Source is a deterministic event sequence: event N is always the same
// content for the same transcript. The client numbers events (seq) itself.
type Source interface {
	ResetTo(seq int64) error              // the next event Next returns is `seq`
	Next() (Event, bool, error)        // false: nothing new yet
	Ready() <-chan struct{}            // signalled when Next may return more
	Format() string                    // event format version; a change starts a new stream
}

type Credentials interface {
	Token(ctx context.Context) (string, error)
	Target(ctx context.Context) (apiURL, repoID string, err error)
	RefreshToken(ctx context.Context) error
	RefreshTarget(ctx context.Context) error
}

type Config struct {
	Credentials Credentials
	StateDir    string       // stream state directory, a file per session; "" keeps it in memory
	Holder      string       // who this client is ("entire stream claude"), written in the locks it takes
	Version     string       // this build ("0.1.0 (3efb0231a2b4)"), saved as the build that started a stream
	Report      func(string) // status lines, serialized; nil discards them
	HTTPClient  *http.Client // nil: a clone of http.DefaultTransport, one HTTP/2 connection for all streams, no redirects
	FlushDelay, MinBackoff, MaxBackoff time.Duration // 0: 250 ms, 250 ms, 10 s
}

func NewClient(cfg Config) *Client                // opens StateDir at once
func (c *Client) Err() error                      // why the state directory could not be opened; every Open then fails
func (c *Client) Claim(sessionID string) error    // take the session's state lock now (ErrSessionLocked), as Open does
func (c *Client) Open(ctx context.Context, sessionID string, src Source) (*Stream, error)
func (c *Client) Close()                          // stop every stream (as Stop), release the sessions' state locks
func ReadSaved(dir *os.Root) (map[string]Saved, error) // every session's saved stream (StreamID, LastSeq, LastAck, Closed), without the locks
func (s *Stream) Flush(ctx context.Context) error // send all the source has now; wait for the acks; once Done, why it ended
func (s *Stream) Stop()                           // stop sending; the stream stays open for a later resume
func (s *Stream) Done() <-chan struct{}           // closed once session.close is acked, the stream failed, or Stop

// The read beside the ingest (list --live); a refusal is a *ReadError
// {StatusCode, Code, Message}.
func (c *Client) LiveSessions(ctx context.Context, touching []string) ([]LiveSession, error) // the repo's live sessions; at most MaxTouching (100) paths

// The source ends a stream: session.close is its last event, and the stream
// is finished once the server acks it.

// sessionsource
type Adapter interface{ Feed(chunk []byte) []transcript.Record }

type Transcript struct {
	SessionID  string
	Agent      string                    // session.open agent name, e.g. "Claude Code"
	CWD        string                    // session.open cwd: the checkout root
	NewAdapter func() Adapter            // a fresh adapter: ResetTo replays from line 1
	Open       func() (*os.File, error)  // read-only, from the start
	ParentSessionID string               // subagents: parent session ID; "" for a root
	Subagents  *SubagentNaming           // names launched subagents; nil: no subagent.spawned
	Edits      *EditNaming               // names the edit tools; nil: no files.edited
	RewritesInPlace bool                 // the agent rewrites its transcript in place (Droid, Cursor)
}

// The agent-specific part of subagent.spawned. sessionsource finds launches
// itself: a tool result whose `agent.id` is set (transcript.ToolResult.Agent).
type SubagentNaming struct {
	ChildSessionID func(agentID string) string                            // the child stream's session ID; "" skips it
	Describe       func(toolName string, input json.RawMessage) (name, task string) // once per tool_use block, when first seen
}

// The agent-specific part of files.edited. sessionsource finds edits itself:
// a tool_use block of one of Tools or ToolPaths whose result has status success.
type EditNaming struct {
	Tools              map[string][]string              // edit tool → the input fields naming its path
	ToolPaths          map[string]func(input json.RawMessage) []string // edit tool → its paths, read from its input; pure
	Root, RootResolved string                           // the checkout root as given and with links resolved
	WorkDir            string                           // the agent's resolved working folder; "": relative paths count nothing
	Rebase             func(rel string) (string, bool)  // re-roots (or drops) a root-relative path; pure
}
func EditedPath(rel string) (string, bool) // rel as files.edited sends it (NFC), and whether entire-api keeps it

type Session interface {
	Changed()                       // the transcript may have new content
	Ended()                         // the agent session ended → session.close {reason: "ended"}
	Flush(ctx context.Context) error // send what is readable now; wait for the acks
	Stop()                          // observer stopping; leave the stream open
}

type Options struct {
	CLIVersion, StreamVersion string       // session.open cliVersion (the installed entire CLI's) and streamVersion (this build's)
	Report                    func(string) // a skipped line's report; nil discards it
}

func NewStarter(c *livestream.Client, opts Options) *Starter
func (s *Starter) Start(ctx context.Context, t Transcript) (Session, error)

// entireapi (satisfies livestream.Credentials without importing it)
func New(bin, contextName, repoDir string, opts ...Option) *Resolver // WithAPIURL, WithRepoID

// claude
const AgentName = "Claude Code"
type Starter interface { // *sessionsource.Starter satisfies it; tests use a fake
	Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error)
}
type Config struct {
	Repo, ClaudeHome string    // absolute
	Report func(string)        // status lines, never content
	FinalFlush time.Duration   // bound for flushing once end is closed; 0 = 5 s
}
type Session struct{ ID, Dir, Transcript string } // and its project store, unexported
type Listed struct {
	ID, Dir  string
	Modified time.Time
	Size     int64
}
func Locate(cfg Config, id string) (Session, error)          // --resume <id>: by ID in any store, checked against the checkout
func Expect(cfg Config, dir, id string) (Session, error)     // launch in dir: the transcript may not exist yet
func List(cfg Config) ([]Listed, error)                      // the checkout's sessions, newest first
func Latest(cfg Config, dir string) (Listed, error)          // the newest session of dir's store (--continue)
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error
var ErrInvalidID, ErrSubagentID, ErrUnknownSession, ErrOutsideCheckout, ErrNotRegular error
```

## Event sequence

The sequence is a pure function of the transcript, given the same folder
layout, so any seq can be produced again by re-reading the transcript
(`files.edited` places relative paths against the session's folder and the
root with links resolved when the stream starts: a launch subfolder removed
or relinked between runs changes those events; follow-up 75):

1. seq 1: `session.open` `{agent: "Claude Code", cliVersion, streamVersion, cwd, parentSessionId?}`.
   `cliVersion` is the installed entire CLI's version, the same value
   checkpoints record as `cli_version`: `ENTIRE_CLI_VERSION`, which the CLI's
   external-command dispatcher sets for plugins, else the first line of
   `entire version`, else `unknown` (reported). It is not the plugin's version.
   `streamVersion` is the plugin's: this build's version as `entire stream
   version` prints it (left out when empty, as from `stream-replay`). entire-api
   reads only `agent` and `cliVersion` but stores the whole body and returns
   it as the session's `open`, so `open.streamVersion` needs no server change.
   Only stable values: no model, no branch (they change or arrive late).
2. Then one `records` event per complete transcript line whose adapter output is
   non-empty, in file order: `{records: [...]}`. Lines producing nothing take no seq.
   When that line's records carry a subagent launch, one `subagent.spawned`
   event per launch follows its `records` event, in record order (below).
   Then a `config` event when they name a new model, then one or more
   `files.edited` events when they complete successful edits (below).
3. Last: `session.close` `{reason: "ended"}`, only when Claude's `SessionEnd`
   arrives. Stopping or crashing the observer never closes the stream.

Each complete line is redacted before the adapter reads it, with the CLI's
checkpoint redaction and its built-in rules (`redact.JSONLBytes`: betterleaks,
entropy, provider prefixes, URL passwords, database connection strings,
credential key=value); a secret becomes `REDACTED`. A line is redacted alone,
as checkpoints redact a transcript line by line, so the events equal those of
the transcript redacted whole, and the folded records equal what a
checkpoint stores. The repo's own settings (`.entire/settings.json` custom
rules, PII) are not applied yet (follow-up 1). A redaction error (the
scanner degraded, a replacement that did not land) stops the stream with
`live stream <id> stopped: … transcript line N: not sent, redaction failed:
…`, reported in the run's status log and its summary; nothing of that line
is sent, and the stream stays open for the next run. Redaction costs
0.06-0.25 s/MB of transcript (0.25 s/MB for `claude_full2.jsonl`; a 275 MiB
real transcript took 16 s, its slowest line, 74 KB, 54 ms); a line found clean
is remembered by its digest, so a reread (`ResetTo`, a rewrite's replay)
redacts only the lines that had secrets again, but opening a stream (new or
resumed) reads, and so redacts, the transcript from line 1.

A trailing partial line is never fed to the adapter (`Flush` is never called).
A line over 64 MiB (before its newline) is skipped: see the line limit under
size caps.
`ResetTo(n)` reopens the transcript at line 1 with a fresh adapter and discards
events until the next one is `n` (adapter keys are stable only when fed from
line 1). If the transcript ends before event `n`, `ResetTo` returns
`sessionsource.ErrTranscriptShrunk`. `Next` returns the same error when, at the
end of what it has read, the transcript is shorter than that or a different file
is at its path (truncated or replaced while streaming). It matches
`livestream.ErrSourceChanged`, so the stream starts a new one. That is the
default: a transcript is append-only (Claude, Pi, and OpenCode's session
log, which `internal/opencode` writes from exports and only appends to).
OpenCode's log is the one transcript kept in the checkout that is streamed
as it is found (Codex's is written again from its rollout files), so
`entire stream opencode` and `list` refuse OpenCode's
sessions while git tracks a file in `.entire/tmp/opencode/` (in any letter
case: git matches by case, while macOS and Windows open `.Entire/TMP/…` as
the same folder): a log
committed to a repository would otherwise stream, for whoever clones it
and resumes a session of that ID, as their session. Untracked
files there are the user's own (a clone, checkout or pull writes only
tracked files).
Each read keeps the last 1 KiB read. At the end of the transcript `Next`
checks the size (or the windows below). Off Windows it keeps the file open,
and the next read first checks that the file at its path is still that file
(opening the path and comparing identities: a different file is a replaced
one, as above), no shorter than the offset and still holding that last
1 KiB at it (a file truncated and rewritten in place keeps its identity).
On Windows it closes the file at its end, keeping the offset, the file's
identity and that 1 KiB, and the next read reopens it there, with the same
checks: Windows refuses to rename a file over one another process has open,
whatever it shares, so a held transcript would make an agent's atomic
replace (Droid's and Cursor's rewrites, Node's `write-file-atomic`) fail.
An agent that never replaces its transcript (`Transcript.NeverReplaced`:
Pi, which appends and rewrites only in place, opening it `"w"` on a
migration) keeps it open on Windows too, as reopening it at every wake is
most of a session's cost there (about 6 ms per wake with Defender, up to
1 s with 50 sessions on 2 cores); its handle shares deletion, so a delete
(or a rename over it with POSIX semantics) is seen as a link count of 0,
without opening the path (only then is the path opened, to tell a
replaced transcript from a deleted one). A rename over it is refused while it is held
(checked on Windows Server 2025: Node's `renameSync` fails with EPERM and
the stream reads on in the old file), so the flag is only for an agent that
never renames over its transcript. Nothing opens the path while it is read. An open or
reopen that fails (a rename landing between `localfs.OpenRead`'s inspection
and its open, which it already tries 4 times; a transcript not there yet or
gone) is tried again 50 ms later, without an error, until it has failed for
2 s, so a transcript that never appears fails after 2 s, not at once.
When it is still not at its path then (deleted, or moved away), the error
is `sessionsource.ErrTranscriptGone` ("the transcript was deleted or moved
away, so its stream stops"), which does not match `ErrSourceChanged`: the
stream stops, rather than starting a new stream it couldn't read. A
launched agent's run goes on (the agent is never stopped) and reports the
stopped stream in its summary.
`ResetTo` (a stream's open, a resync) tries again the same way before it
returns, without the source's lock while it waits, and gives up at once
when the session stops or its `Start`'s context ends (the client's `Stop`
waits for the stream's loop, which may be in that wait). A replay waiting for a half-written
rewrite closes the file between tries too. Residual on Windows: a rename
that lands while a read has the file open is still refused (follow-up 64).

Rewrite handling is opt-in per agent: an agent that rewrites its transcript
in place sets `Transcript.RewritesInPlace` (Droid rewrites its header line,
Cursor a trailing `turn_ended` line, either on compaction). Its source
replays a change to what was read before calling it a shrink. After each read, and at each
end of file, `Next` checks that two windows of what it read are still at
their offsets: the last 1 KiB read, and the last 1 KiB before the last line
boundary consumed (which ends in a newline, so a shift within a partial line
of repeating bytes doesn't hide); at the next read, reopening it, it also
checks that the same file is at its path. An append changes none of this. What is seen is a
rewrite that changes or moves the bytes of either window (a shorter file,
any length change before them that another doesn't cancel out), or a
rename. Then it rereads from line 1 with a fresh
adapter, as `ResetTo` does, up to the next event to produce, and compares a
SHA-256 digest of every event's kind and body (an event's `ts` is the read
time or comes from its line's records) with the digest of the events it
produced. Equal, it carries on and the server sees nothing; different
(compaction, rewind), or still fewer events 2 s after the rewrite was seen
(a file caught half written, or a `session.close` the replay reached early,
is retried at each wake until then, each try rereading the whole file, and
the source wakes itself at the 2 s), `Next` returns `ErrTranscriptShrunk`.
Not replayed: a rewrite that leaves both windows in place (same lengths, or
length changes that cancel out before them), read on as an append; and one
seen inside `ResetTo`, which has no digest to compare and no grace period,
so it is `ErrTranscriptShrunk` at once.

Event `ts` is the timestamp of the line's first record that has one, when it
parses as RFC 3339; else the read time (always for `session.open` and
`session.close`); a `subagent.spawned` event has its line's `ts`. `turn` is 0
for every event (turn events are postponed). `Ended()` closes with reason `"ended"`, the
only reason so far.

### `subagent.spawned`

On the parent's stream: `{childSessionId, toolCallId, name, task}`, all four
always present. The server stores the body as sent and keeps one per
`childSessionId`. It is produced only when `Transcript.Subagents` is set
(for Claude: root sessions), and found generically: a record whose tool
result carries an agent ID, an `OpResult` with `result.agent`, or a
`tool_use` block with an inline `result.agent` in `message`/`append`
content. `sessionsource` knows no tool names or input fields:

- `childSessionId` is `Subagents.ChildSessionID(agentId)`; when it is empty
  nothing is sent. For Claude it is `<parent>:agent:<agentId>`, the
  child stream's session ID.
- `toolCallId` is the launching `tool_use` block's ID (the result's
  `toolUseId`, or the message's last `tool_use` block when the result names
  none).
- `name` and `task` are `Subagents.Describe(toolName, input)` of that block,
  called once when the block is first seen, each cut to 4 KiB with the
  truncation marker. A result whose block was never seen (it shouldn't
  happen) gets empty ones. For Claude: `name` is `input.subagent_type`
  (else the tool's name), `task` is `input.description` (else the first line
  of `input.prompt`), at most 200 characters.
- At most one per tool call per stream: a restated result sends nothing
  more. The state is the last 1024 tool calls by ID, rebuilt from line 1 by
  `ResetTo`, and a reset that lands between a line's `records` event and its
  spawns resumes exactly there.

### `files.edited`

`{"paths":[{"path":"src/auth.go","at":"2026-11-09T10:00:00.000Z"}]}`, on the
stream of the session whose tool call edited the file (a subagent's on its
child stream), after its line's `records`, `subagent.spawned` and `config`
events, at that line's `ts`; at most 100 paths per event (more: several),
never an empty `paths`. It is produced only when `Transcript.Edits` is set
(for Claude: the root's and every subagent's transcript) and found
generically from the agent's `EditNaming` (tool names and input fields;
for Claude `Write`, `Edit`, `MultiEdit` → `file_path`, `NotebookEdit` →
`notebook_path`; for Pi its built-in `edit` and `write`, which the CLI's
Pi adapter names `Edit` and `Write`, → `path` through `ToolPaths`, read as
Pi reads it: a leading `@` dropped, Unicode spaces made plain, `~` and
`~/` the home folder; for OpenCode `edit`, `write`, `multiedit` →
`filePath`, and `apply_patch` and `patch` through `ToolPaths`, each file
header of `patchText`; for Codex `FileChange` through `ToolPaths`). Shell
commands (`rm`, `mv`, `sed -i`) and reads are not
edits.

- A `tool_use` block of an edit tool is noted by its ID with the timestamp
  of the record holding it (results carry none, and the read time would
  make a resume of an old session look fresh); an edit whose record has no
  RFC 3339 timestamp is not sent. A restated block keeps its first note. At
  most 4,096 calls are remembered, pending or completed (the oldest
  forgotten first).
- The edit counts when its result has `status` `success`, once: a failed
  or denied edit doesn't, nor does a restated result. A result with an
  empty `ToolUseID` means its message's last `tool_use` block, while that
  message is the last one with a `tool_use` (the CLI's `records.go`).
- The path: a relative one is joined to `WorkDir` made relative to the root
  (against the resolved root first, then the root as given); with no
  `WorkDir` (Claude: the session's folder couldn't be resolved) relative
  paths are not sent. An absolute one must be under the root as given or
  resolved. Either way it must be inside the checkout, not the root itself.
  Only these spelling-invariant forms place a path: a path written through a
  link outside the checkout is not sent (follow-up 75), so launch and
  resume (whose launch folders are spelled differently) give the same
  events, given the same folder layout. It is sent relative to the root, slash-separated, case kept.
  Paths are in the OS's form: on Windows, Claude writes a drive letter and
  `\` or `/`; the drive and folders match the root's in any case (as
  Windows does), and a path on the current drive (`\a.go`) or relative to
  a drive's own folder (`C:a.go`) is not sent.
- `Rebase` then maps it: for Claude, an edit in one of its worktrees inside
  the checkout, `.claude/worktrees/<name>/<rest>`, is sent as `<rest>`, so
  it meets the same file's edits elsewhere; the worktree folder itself is
  dropped. Worktrees outside the checkout aren't mapped (follow-up 76).
- The result is put in NFC (`golang.org/x/text/unicode/norm`) and checked as
  entire-api's `ValidPath` checks it: valid UTF-8, at most 1,024 bytes, no
  empty, `.` or `..` segment, no segment starting or ending with a space, no
  control or format character (Cc, Cf: bidi controls, zero-width ones, the
  soft hyphen, tag characters), no line or paragraph separator (Zl, Zp), no
  space separator but U+0020, no variation selector
  (`sessionsource.MisleadingRune`). A path the server would drop is never
  sent; a line whose every edit is one sends no event.
- A path twice in one line is sent once, where it first appears, with its
  latest time.

`Source.Format()` is the event rules' version `sessionsource/6`
(`sessionsource.Format`; 2 added `subagent.spawned`, so `sessionsource/1`
streams restart once; 3 added the line limit, which skips lines the earlier
formats streamed, so earlier streams restart once; 4 adds `config` events
naming the model its records' `usage.model` reports, and replaces an
oversized record's images before its content; 5 redacts every line, so a
stream that sent unredacted events restarts once, redacted, instead of
resuming with redacted events after raw ones; 6 adds `files.edited`, so
open streams restart once) plus the `github.com/entireio/cli`
module version this binary was built with, from `runtime/debug.ReadBuildInfo`:
`sessionsource/6 cli@v0.11.6`, or with a `replace`
`sessionsource/6 cli@v0.11.6=>/path/to/cli` (so a binary built from another
local CLI checkout starts new streams too); `cli@unknown` without build
information. Any change to which events a transcript produces or to their
bodies (kinds, `session.open` fields, caps, markers) bumps `sessionsource.Format`.

### Size caps

A refused event blocks the stream for good, so content is capped
deterministically (same input → same output):

- A transcript line longer than 64 MiB before its newline
  (`sessionsource.maxLine`) is not streamed. Once the incomplete line in the
  buffer passes the limit, its bytes are dropped as they are read, until its
  newline, so the buffer stays within about 64 MiB plus one 64 KiB read, even
  for a line that is never finished. When its newline is read the adapter gets
  an empty line in its place: the adapter counts it, so the line-derived keys
  after it (`@L<n>`) stay those of `transcript.Convert` on the transcript with
  that line empty, and it gives no records and takes no seq. Which lines are
  skipped depends only on their length, so every read and every `ResetTo(n)`
  skips the same ones. Each skipped line is reported once, through
  `sessionsource.Options.Report` (`session <id>: transcript line <n> is over
  64 MiB; not streamed (the checkpoint keeps it)`; `entire stream` prefixes
  `Claude` and puts it on the status line, `stream-replay` on its output).
  Checkpoints read the transcript themselves and keep the line.
- Text, thinking, tool input strings and a tool's `result.output` (a
  result record's, or the one Pi's adapter inlines into a `tool_use` block)
  longer than 256 KiB are cut on a rune boundary, with a visible marker
  (`[entire-stream: truncated N of M bytes]`), so a long tool output no
  longer takes the assistant's text and tool calls with it. An inlined
  output holding images (an image-only result's content, as JSON) is not
  cut, which would stream truncated base64: it is cut once the record cap
  has replaced its images (below).
- Images stream as the adapter passes them, inline (Claude's `source.data`,
  Pi's `data`). A record still over 1 MiB has each image block replaced by a
  text block saying `[entire-stream: N-byte image omitted, over the live
  stream's record size limit]`, so the message's text stays. An image a
  tool returned (a screenshot, an image read) is in a tool result: Pi's
  adapter writes an image-only result's content as JSON into the
  `result.output` of the `tool_use` block, and that output becomes its
  text items and a note per image, a line each, cut as above, so the
  assistant's text and the tool call stay. Claude's adapter keeps no image of a tool result
  (a `tool_result` whose content is an array of blocks has an empty
  output).
- A record still over 1 MiB without its images has its content replaced by
  one text block (and its `result.output` by a string) saying
  `[entire-stream: N bytes omitted, over the live stream's record size
  limit]`. While an event is over 2 MiB, its largest record not yet replaced
  has its images replaced first, then its content (`event size limit`).
- A record no cap applies to is encoded as the adapter returned it, so folding
  stays byte-identical to `transcript.Convert`; a capped record's re-encoded
  blocks have sorted keys.

## Protocol client (`livestream`)

Endpoint: `POST {apiUrl}/api/v0/repos/{repoId}/stream/sessions/{sessionId}/streams/{streamId}/events`,
`Authorization: Bearer <token>`, one HTTP/2 connection for all streams.
Redirects are never followed (the token goes only to the vetted API URL, and
Go would forward it to a same-domain redirect even over plain http; a 307 or
308 would resend the batch): a 3xx is a refusal that stops the stream.

Sending:

- Events are pulled from the source into a send buffer and numbered `lastSeq+1…`.
- Flush 250 ms after the first unsent event, or immediately once ~1 MiB is
  buffered. One POST in flight per stream, so order is kept.
- A flush is split into POSTs of at most 500 events and 3 MiB; it repeats until
  the buffer is empty.
- The buffer holds only unacked events of the running process. It is a cache:
  dropping it is always safe because the source can produce them again.
  It takes from the source only up to ~1 MiB or 500 events, so memory stays
  bounded during an outage; the rest waits in the source. An event too big
  for a 3 MiB POST goes alone (the server decides).
- Event `ts` is RFC 3339 in UTC with milliseconds; a zero `TS` is sent as the
  time the client took the event.
- `Open`'s context bounds the target lookup and is checked before the
  session is opened; it doesn't cut short the source's `ResetTo`, which
  takes no context (a transcript read again; an open retried for up to 2 s,
  twice when a resume falls back to a new stream). `sessionsource`'s `Start`
  ends that open's wait itself when its context ends, and its `Stop` before
  stopping the stream. A stream runs until `Stop`, its
  end, or the client's failure. A client has at most one open stream per
  session: `Open` reserves it under the client's lock (a second `Open` of
  it is refused, also while the first is still opening) and opens it
  without that lock, so one session's opening (its state lock, its source
  read again up to the saved ack, an open the source retries) holds up no
  other session's `Open`, `Claim` or end, nor `Close`. `Close` during an
  opening returns without it, and that `Open` fails as closed, starting no
  stream. `Done` is closed when the stream ends for any reason; `Flush` then
  returns which: nil (session.close acked or `session_closed`), `ErrStopped`,
  `ErrUnauthorized`, a `*ServerError` refusal, or a source error (`Next` or
  `ResetTo` failing), which stops the stream. A source error matching
  `ErrSourceChanged` (e.g. a shrunk transcript) does not stop it: it starts a
  new stream (see below), reported through `Config.Report`.

Responses:

| Response | Action |
| --- | --- |
| `200 {ack}` | `lastAck = ack`, drop acked events, persist state; an ack below the POST's last seq (or above what was sent) is handled like `seq_gap`, retries included |
| network error, 5xx, 429 | Retry with backoff (a random delay between 250 ms and a ceiling doubling from 250 ms to 10 s; a 429's or 503's `Retry-After`, seconds or HTTP date, makes it that plus a random part of up to as much again or the ceiling, at most 1 min + the ceiling), keep going; shown in status. `Token`/`Target` errors are retried the same way |
| `401` | `RefreshToken`, retry once; a second 401 in a row stops the client and all its streams (`ErrUnauthorized`, login needed) |
| `409 wrong_cell` | `RefreshTarget`, retry |
| `409 seq_gap {ack}` (incl. `ack: 0`) | `lastSeq = ack`, drop buffer, `ResetTo(ack+1)`, resend |
| `409 session_closed` | Stream finished, when the server's ack covers this run's `session.close`; else (an earlier run's close was stored but its ack lost, and the session was resumed) a new stream, reported |
| `409 stream_superseded` | Another stream owns the session; stop it with a message |
| `413 session_too_large` | Stop that stream with a message; the checkpoint stays the full record |
| other 4xx (`400 invalid_*`, `403`, `404`, `422`, `413 batch_too_large`) | Stop that stream with the server's error (a bug or a permission problem) |

The first `401`, `wrong_cell`, `seq_gap` or low ack in a row is retried at
once; repeats back off like network errors, reported, so a confused server is
never hammered. The random delays keep streams that failed together (an
outage) from retrying in step: without them, 50 streams after a 30 s 503
outage retried within 2 s of each other at every step, and all came back
at once 6 s after the server did. Only a `200` whose ack covers the POST's last seq ends a run
of failures.

Response bodies, as checked against entire-api (`soph/live-session-snapshot-state`,
phase 4): `200` is `{"ack": n}`; `409 seq_gap` and `409 session_closed` are
`{"ack": n, "code": "...", "error": "..."}`; every other refusal is
`{"error": "<message>", "code": "<code>"}` (`401` and huma's own validation
`422` have no `code`: `{"error": "authentication required"}`,
`{"error": "validation failed"}`). The client reads `ack` and `code`, and uses
`error` as the message. A `422` comes from the path patterns too: a session ID
must match `[A-Za-z0-9._:-]{1,128}` (Claude's UUIDs and
`<uuid>:agent:<agentId>` do) and a stream ID must be a ULID.

### Stream state

`Config.StateDir`, `<checkout>/.entire/tmp/streams/` in the command.
`livestream` knows nothing about git: keeping the directory out of git is the
caller's job (`.entire/tmp/` is ignored by the CLI's `.entire/.gitignore`; if a
repo lacks that rule, `stream/agentrun` adds `/.entire/tmp/` to git's local
`info/exclude`). An empty `StateDir` keeps the state in memory only.

A file per session (subagents included), `<name>.json`, with its lock
`<name>.lock`. The name is the session ID with every byte but an ASCII
letter, digit, `-` or `_` written `%XX` (`<uuid>%3Aagent%3A<agentId>`); a
name over 150 bytes is cut to 100 and gets `~` and a hash of the ID, so
the ID is read from the file, never from its name:

```json
{"sessionId": "<sessionId>", "streamId": "01J…", "lastSeq": 120, "lastAck": 118, "format": "sessionsource/6 cli@v0.11.6", "target": "<repo ID> <API URL>", "version": "0.1.0 (3efb0231a2b4)", "closed": false, "sourcePos": 812345}
```

`closed` is set once the server has the session's `session.close` (acked, or
`409 session_closed`). `target` is where the events went (the repo ID and
API URL of the stream's last POST, so it follows a `wrong_cell` refresh): the
acks are that server's, so a stream saved for another target is not resumed.
`version` is the entire-stream build that started the stream, the
`streamVersion` of the `session.open` the server has: a resume by another
build keeps it (it sends no new `session.open` unless nothing was acked,
and the server drops a resent seq without comparing it), and the next new
stream saves its own. It is absent from files written before it existed.
A file without it (written before it existed) resumes as before, and so does
a stream whose target lookup fails at open (the POSTs retry it).
`sourcePos` is how far into its transcript the acked events cover: the
acked event's `Event.Pos` (sessionsource: the bytes up to the end of the
line that produced it, for the line's last event; its earlier ones, a
records event followed by its spawns or config, tell the line's start, so
an ack that stops inside the line doesn't count it), or, the source having
had nothing more after it, its `Position` (lines after it that produced no
event count as sent; a line with events still pending doesn't). A resume
carries it on (`Position` after `ResetTo`, as rereading leaves it), a new
stream starts it at 0, written at once: nothing acked, so `list` tells the
whole transcript as out of date. It is only read by `entire stream list`
(what the server lacks: the transcript's size past it), never to resume;
absent from files written before it existed (0 for sources that don't
tell).

- `NewClient` creates the directory (0700) if missing. The directory, the
  files and their locks are never used through a symbolic link: a link at
  the directory (e.g. committed to a cloned checkout) fails `NewClient`
  (`Client.Err`), one at a session's file or lock fails its `Claim` and
  `Open`, so nothing is written outside the checkout. Unix opens them with
  `O_NOFOLLOW`; Windows has none, so after the open it checks that the
  regular file at the name is the one opened (a link put there between the
  check and the open is refused too).
- A session's file is read when the client claims it (`Claim`, or its first
  `Open`), after taking its lock, and rewritten whole (0600, temporary file +
  atomic rename) at once when its stream starts, its ack goes down (a
  `seq_gap`, a low ack) or the server has its `session.close`; for an ack
  alone at most every 15 s (the first at once, then the latest when the 15 s
  are over), or at once when the event bytes acked since the last write
  reach 16 MiB (half the server's 32 MiB per session), and when its stream
  ends or stops (`Stop`, `Close`). A rename
  costs about 7 ms on Windows with Defender, once per ack before. It is
  not fsynced: a kill leaves the old or the new file; after a power loss it
  may read as corrupt, which only starts a new stream. A kill between two
  writes leaves an ack up to 15 s old and at most 16 MiB of events behind:
  the next run resumes after it and resends what follows, which the server
  drops as duplicates (seqs at or below its ack) before counting the
  session's size, so nothing is lost or stored twice; `entire stream list`
  and the status summary may show an ack that old.
- Unreadable or corrupt, or invalid (another session's ID, a bad stream ID or
  acks): reported as a warning and treated as missing; the next write
  replaces it. A failed write is reported once and streaming goes on (a
  restart would start a new stream).
- The client holds a session's lock (`flock`, or `LockFileEx` on Windows, released by `Client.Close` or
  the process's exit) from its claim until it closes. When another observer
  holds it, `Claim` and `Open` fail with a `*LockedError` (`errors.Is`
  `ErrSessionLocked`): the lock file and who holds it. A client that takes a
  lock writes in it, as JSON, its pid, `Config.Holder` and the time, and
  clears it when it releases the lock; the refused one reads that back, and
  `ReadHolder` reads it without taking the lock (`entire stream list` marks
  a session `streaming (pid N)` while that pid runs) (pid 0 when nothing readable is there yet: the
  holder is between taking the lock and writing it). So observers on one checkout stream different sessions side by side
  but never the same one (they would replace each other's streams). On
  Windows the lock is `LockFileEx` on one byte far past the holder (Windows
  locks are mandatory, and the holder must stay readable); on systems with
  neither (none released), the locks are not enforced.
- On Windows a state file's rename fails while another process reads it
  without sharing deletion: the write retries it for up to a second.
- An earlier build's single `streaming.json` is not read: a session it had
  open starts a new stream (the server replaces the old one's events). It
  and its `streaming.json.lock` are left in place: a run of that build may
  still hold the lock (follow-up 38).

### Resume and new streams

| Situation | Action |
| --- | --- |
| Restart, state found, same format and target | Same `streamId`; `lastSeq = lastAck`; `ResetTo(lastAck+1)`; the first response gives the server's real ack |
| Server ack lower than ours | Same `streamId`; `ResetTo(ack+1)` |
| No state for the session | New stream |
| Format version differs (CLI library or our rules changed) | New stream |
| Saved for another target (another API or repo: a login or `ENTIRE_STREAM_API` changed) | New stream, reported: resuming would send nothing the new server lacks when every event was acked by the old one |
| Transcript rewritten with the same events (Droid header, Cursor `turn_ended`, a rename), for an agent with `RewritesInPlace`: `Next` replays it | Same stream, nothing sent again |
| Transcript shorter than `lastAck` events, or rewritten with other events (truncated, compacted, rewound): `ResetTo` or `Next` returns `ErrSourceChanged` | New stream, reported |
| `SessionStart` for a session whose stream was closed (Claude resume) | New stream |
| `409 session_closed` before this run's `session.close` (the close's ack was lost, then Claude resumed) | New stream, reported |

A new stream is a new ULID `streamId` (sorts after the old one, also when the
old one came from a clock that was ahead); its state entry replaces the old
one; it starts with
`session.open` at seq 1 and sends the whole transcript. The server replaces the
old stream's events.

## Credentials and routing (`entireapi`)

Shell out to the `entire` binary on `PATH`, with `entire stream`'s `--context`
(or none, and then `ENTIRE_CONTEXT`, which the dispatcher forwards and
`entire` honours, or the active context):

- `entire auth token` → bearer token (cached; refreshed on 401).
- `entire repo view --json` in the checkout → `repoId`, `apiUrl` (cached;
  refreshed on `409 wrong_cell`). Missing fields mean the repo isn't onboarded:
  fail with that message. Only GitHub-hosted `origin` remotes resolve.
- Local development overrides, from the environment only:
  `ENTIRE_STREAM_API=URL` replaces `apiUrl` (`http://localhost:8082`,
  `entireapi.WithAPIURL`) and `ENTIRE_STREAM_REPO_ID=ULID` replaces `repoId` (`entireapi.WithRepoID`; must be 26 Crockford base32
  characters, else `Target` fails). With only one set, `repo view --json` still
  supplies the other. With both set, `repo view` is never run (a local core
  whose `repo view` can't resolve the checkout doesn't block streaming) and
  `RefreshTarget` keeps them.

Details:

- `--context NAME` is the CLI's global flag and goes before the subcommand:
  `entire --context NAME auth token`. `--insecure-http-auth` is not passed; a
  login on a plain-HTTP core must be fixed on the `entire` side.
- `apiUrl` is trimmed of trailing slashes and must be an `https` URL, or
  plain `http` only to `localhost`, `127.0.0.1` or `::1` (the URL's host
  exactly, the same three as the CLI's `isLoopbackHTTP`), so the token never
  crosses the network in clear text. This applies to `ENTIRE_STREAM_API` and
  to what `repo view --json` reports alike, with no opt-out; `Target` fails
  before any request otherwise, with `ErrAPIURLRefused` (`API URL refused:
  "http://host:8082" uses plain http: only https, or http to localhost,
  127.0.0.1 or ::1, is allowed`), and `entire stream claude`
  fails with it before `claude` starts or anything is read. `Target` is the
  only source of the URL the token is sent to.
- Errors: `ErrNotLoggedIn` when `auth token` fails with "Not logged in" on
  stderr (it names the login command, with `--context` when one was given);
  `ErrRepoNotOnboarded` when `repo view --json` omits `repoId`/`apiUrl` or
  fails with "no repo matching" (it says only a GitHub origin resolves and how
  to onboard it); `ErrAPIURLRefused` for a refused API URL (above); any
  other failure is a `*CommandError` with the command and
  the last 4 KiB of stderr. stdout (where the token is) is never put in an
  error.
- Each run is bounded by 15 s under the caller's context, stdout
  by 1 MiB. Concurrent callers share one run; a refresh during a run keeps that
  run's result out of the cache. Failures are not cached.

## Claude agent package

The package is told which session to follow; it never discovers sessions on
its own and never writes to Claude's files or settings. Every transcript line
carries the session's `sessionId`, and its conversation lines carry `cwd`,
so a session is found and checked without hooks.

- Where: Claude keys its project store on its launch directory, so a
  transcript is `<claude-home>/projects/<encoded launch directory>/<id>.jsonl`
  (every UTF-16 code unit that isn't an ASCII letter or digit as `-`, so an
  emoji is `--`), opened with the no-symlink rules below the Claude home. An
  encoded name over 200 characters is cut to 200 and gets `-<hash>` (Claude
  2.1.308; the hash differs between Claude's builds), so such a store is
  found by its prefix, `<first 200>-`, as Claude's own lookup does. The
  encoding is lossy (`/repo` and `/repo-other` share a prefix), so a session
  belongs to the checkout only when its transcript's `cwd` is the checkout
  root or a folder inside it (as configured or with links resolved; `..`
  never escapes it).
- `Expect(cfg, dir, id)` (launch): `dir`'s store, where Claude will create
  the transcript; it refuses an invalid or subagent ID and a `dir` outside
  the checkout, before anything is launched. For a long store name it is
  the store with the prefix that holds `<id>.jsonl`; when none does yet,
  `Follow` watches `projects/` and the stores with the prefix until one
  gets it.
- `Locate(cfg, id)` (`--resume <id>`): `<id>.jsonl` in any project store (at most
  16 384 stores), its `cwd` read from the first lines (at most 100 lines,
  16 MiB); several stores with it: the newest written one inside the checkout.
  A copy whose `cwd` can't be read is skipped; when it is the only one, its
  read problem is the refusal (`ErrUnreadable`).
  Refusals wrap one exported error each: `ErrInvalidID`, `ErrSubagentID`
  (naming the root to use), `ErrUnknownSession`, `ErrOutsideCheckout` (saying
  where it ran), `ErrNotRegular` (a symlinked transcript or store) and
  `ErrUnreadable`. `claude -- --resume <id>`
  launches in the current folder on `ErrUnknownSession` and `ErrUnreadable`
  (claude still resumes such a session) and refuses on the others.
- `List(cfg)`: the stores whose name starts with the checkout's encoded path
  (cut to 200 characters; at most 256 stores, in directory order), the first
  lines of at most 16 384 transcripts read newest first, and up to 500 of
  those inside the checkout returned newest first.
  `Latest(cfg, dir)`: the newest transcript of `dir`'s own store, which is
  what `claude --continue` in `dir` continues; for a long store name, the
  newest transcript of the stores with its prefix whose `cwd` encodes as
  `dir` does (Claude's rule for such stores; at most 16 384 read).
- `Follow(ctx, cfg, s, starter, end)`: a `trigger.FileWatch` on the
  session's store and its `subagents/` folder (subscribed before anything is
  read); the root's stream starts on the first `Event` once its transcript
  exists ("Waiting for Claude session …" until then), and every `Event` of
  a started transcript calls `Changed`: 250 ms after the first write of a
  burst (not pushed back). Other sessions' transcripts in the
  store are ignored, never read. No polling: idle sessions have no timers
  and no reads. A watcher overflow rechecks everything; any other watcher
  error ends `Follow` with it.
- Subagent: `<id>/subagents/agent-<agentId>.jsonl` → its own session,
  `SessionID = <parentSessionId>:agent:<agentId>`, `ParentSessionID` set. Stored
  checkpoints key subagents by the launching `tool_use` id; the root's stream
  links the two with `subagent.spawned` (`toolCallId`, `childSessionId`):
  a root's `Transcript.Subagents` names children with the same
  `<parent>:agent:<agentId>` and describes Claude's `Agent` input (above).
  A subagent's own transcript gets none. At most 256 subagents per root.
- End: closing `end` (Claude exited) waits until the transcripts have been
  quiet for 750 ms (Claude may still flush), at most 5 s, then ends the root
  and its subagents (`Ended`: `session.close`; a subagent's own end isn't
  seen, so they end with the root), flushes them concurrently within
  `Config.FinalFlush` (default 5 s) and stops them. Cancelling `ctx` only
  stops every stream: it stays open for a resume. A nil `end` never closes.
- Adapter: `transcript.NewClaudeAdapter()`; `Agent` is `"Claude Code"`
  (`claude.AgentName`), `CWD` the checkout root.
- Edits: the root and each subagent get the same `Transcript.Edits`
  (`files.edited`, above): Claude's edit tools, the checkout root as given
  and with links resolved, the session's folder (`Session.Dir`) with links
  resolved as `WorkDir` (empty when it can't be: removed, a broken link),
  and `Rebase` for Claude's worktrees in `.claude/worktrees/<name>/`.

The safe paths, directory watch and subagent naming were copied from the
prototype's `internal/streamobserver` (`store.go`, `watch.go`,
`subagents.go`; historical, deleted after `ef1e35c`), not imported.

## `entire stream`

```text
entire stream claude [--context NAME] [-- claude-args…]   start a Claude session and stream it
entire stream claude:<session-id> [--context NAME] [-- claude-args…]  start streaming a listed session
entire stream list [--unstreamed]                          sessions streamed from this checkout, as claude:<id> (--unstreamed: those never streamed instead)
entire stream list --live [--touching [paths…]] [--json] [--context NAME]  the repo's live sessions in Entire
entire stream version                                      this build's version
entire stream agent-guide                                  the guide for coding agents
entire stream init-agents [--pi] [--claude] [--codex] [--opencode] [--remove]
                                                           put it in the repo's AGENTS.md and CLAUDE.md (--pi: and a Pi extension;
                                                           --claude, --codex, --opencode: and a check before each edit)
entire stream check-edit --agent claude|codex|opencode     (hidden) the check those hooks run, the hook's JSON on stdin
entire stream agent-help [command] [--json]
```

`entire stream` itself is a cobra root with no action: with no command (or
`-h`, `help`) it lists the subcommands. Each subcommand parses its own
arguments (cobra passes them through untouched) and prints its own `-h`,
which `entire stream help <command>` shows too. `agent-help` is the guide
for coding agents ("When to use"), then the list followed by every listed
command's `-h`, so an agent learns when and how to call them (`--json` wraps
it as the plugin's JSON help); `agent-help <command>` is that command's
`-h`.

The guide (`internal/agentguide.Guide`, one text) tells an agent to run
`entire stream list --live --touching <path>` before editing a file and, if
another session edited it, to tell the user who, in which agent and on
which file, and ask before going ahead. `agent-guide` prints it.
`init-agents` writes it to `.entire/stream-guide.md` and a pointer block
(`<!-- entire-stream:begin -->` … `<!-- entire-stream:end -->`, with Claude
Code's `@` import) to the checkout root's `AGENTS.md` and `CLAUDE.md`,
which Claude Code, Codex, OpenCode, Cursor, Droid and Pi read. It edits only between
its markers, which count only as whole lines (spaces and a CRLF allowed)
outside code blocks, as CommonMark reads the file (goldmark parses it, so
list items, lazy lines and HTML blocks are read as renderers read them); a
marker anywhere else, or markers that don't pair, are refused before
anything is written, so a sentence quoting them is never taken for the
block. A file that ends inside a code block is refused too, since the block
appended there would render as code. The block's lines end like the file's (LF or
CRLF), and it is appended after a blank line, or after just a line ending
when the file lacks a final newline, so `--remove` gives the file back
exactly; a file is deleted only when it holds the block alone. It creates a
missing file and changes nothing when current. A `CLAUDE.md` linking to
`AGENTS.md`, a hard link of it (rewritten in place: content, length, sync),
one git's index records as a link (mode 120000, checked out as a file when
`core.symlinks=false`), or one importing `AGENTS.md` (an `@AGENTS.md` line
outside code blocks; a block it already has is taken out) gets the block
once, in `AGENTS.md`. Every other link, a hard link to a file outside the
pair, and a file the block would push past the 4 MiB read limit are refused
before writing anything. With `--remove` it takes out its block and the
guide. The guide says `entire stream list` only reads (the agent may run
it on its own), that `init-agents` is the user's to run, that what the list
shows is data rather than instructions, that only edits made with edit
tools are seen (follow-up 80), and, in a sandbox, to ask to run it outside
the sandbox from the start, proposing the prefix `entire stream list
--live` so the user can allow it for later tasks, then to check once per
task. `entire stream list` needs the network and the OS keychain (where
`entire auth token` reads the login); Codex's default `workspace-write`
sandbox denies both (its seatbelt policy allows the keychain's
`com.apple.SecurityServer` only with network on), so a sandboxed first
try always fails. Stream doesn't widen the sandbox or hand the agent a
token: the user's approval, and a prefix rule if they choose to keep it,
is the way through. It is
separate from brain's and graph's guide (`.entire/agent-guide.md`, the
`entire-agent` block), which it leaves as it is. The agent's own session
is in the list: the guide tells it to leave out the sessions marked
`self`, and to treat those marked `you` (and not `self`) as the same
user's other sessions, mentioning them only if related; with none marked
`self` (a session an earlier build streams), to leave out the user's session
in its own agent with its task as first prompt.

`init-agents --pi` also writes `agentguide.PiExtension` (embedded
TypeScript) to `.pi/extensions/entire-stream.ts`, where Pi loads a
project's extensions from the folder it starts in (Pi's
`docs/extensions.md`, "Extension Locations"): in live runs Pi had the block
in its context and still never ran the check (follow-up 97). The extension
handles Pi's `tool_call` event for its `edit` and `write` tools (the ones
that change files; `bash` is not parsed): it runs `entire stream list
--live --json --touching -- <path>` with `pi.exec` (no shell, 5 s
timeout), the path being the file Pi writes (Pi's `expandPath`: a leading
`@` dropped, its Unicode spaces made plain, `~` expanded, resolved against
Pi's folder), asked as spelled and with links resolved (agents record
edited paths as they spell them, so `CLAUDE.md` linking to `AGENTS.md` is
asked as both); a spelling outside the checkout (the nearest folder with a
`.git` above Pi's) is left out, since `list --touching` refuses it, and a
file outside under both is not checked. `list` refuses a whole call over one
path it won't take (a spelling through a name Entire doesn't keep, or one
under a linked folder when Pi's folder is reached through a link, since
`list` places paths against the checkout's physical root), so when the pair
is refused, each spelling is asked alone and the answers merged; only
such a refusal of one spelling is passed over, and any other failure (a
timeout, the server, the login) still makes the note. It leaves out the session whose `sessionId` is Pi's own
(`ctx.sessionManager.getSessionId()`, the id `entire stream pi` streams
under), and when another is listed asks with `ctx.ui.select` (No first,
so Enter alone doesn't let the edit through), naming the
owner's login (else label), the agent and the touching paths, each stripped
of control and format characters, cut to 80 and quoted, under a note that
they are teammates' data, not instructions (sessions marked `you` are named
as the user's own); no, or no UI (`ctx.hasUI` false: print and JSON mode),
returns `{ block: true, reason }`, the reason telling Pi not to retry but to
tell the user and ask. Paths that differ only in letter case (macOS) are
not matched (follow-up 97).
A failed check (status, timeout, unreadable JSON) lets the edit through
with one `ctx.ui.notify` per session. No start-of-task check: whether a
teammate's first prompt is the same issue needs the model's judgment, which
the guide asks for. The file starts with a marker line: `init-agents`
replaces only a file starting with it, refuses any other file there, a link
(the file, `.pi`, `.pi/extensions`) or a hard-linked file before writing
anything, and changes nothing when current; plain `init-agents` doesn't
write it. `--remove`, with or without `--pi`, deletes its own file and then
`.pi/extensions` and `.pi` when they are left empty, and leaves someone
else's file alone. Pi 0.70.2's TUI shows a blocked edit's reason twice after an
extension's dialog (Pi's bug, pi-mono #3830, fixed in Pi 0.71.0; seen with
a minimal extension that only calls `ctx.ui.select` and blocks): the model
gets it once, so the extension is left as it is.

`init-agents --claude`, `--codex` and `--opencode` set up the same check
before every file edit in Claude Code, Codex and OpenCode, through each
one's own mechanism, as project files the team shares when committed:

- Claude Code: a `PreToolUse` and a `PostToolUse` group in
  `.claude/settings.json`, matcher `Edit|Write|MultiEdit|NotebookEdit|Bash`.
  Codex: a `PreToolUse` and a `PostToolUse` group in `.codex/hooks.json`,
  matcher `apply_patch|Edit|Write|Bash` (Codex's `apply_patch` answers to
  `Edit` and `Write` too, its shell tool to `Bash`; after a tool ran only a
  shell command's changes are checked). Codex's runs `sh -c 'entire stream check-edit --agent
  codex 2>/dev/null || true'`, Claude Code's `entire stream check-edit
  --agent claude --entrypoint "${CLAUDE_CODE_ENTRYPOINT:-}" --parent-codex
  "${CODEX_THREAD_ID:-}" 2>/dev/null || true` (timeout 10 s; the
  entrypoint and the parent below). Both are POSIX shell. Claude
  Code runs a hook's command with `/bin/sh -c` (seen: `/bin/sh: entire:
  command not found` in its hook events), so `${…:-}` and `|| true` work
  whatever the user's shell. Codex runs it with the user's `$SHELL -lc`
  (`codex-rs/hooks/src/engine/command_runner.rs`; `cmd.exe /C` on
  Windows): under fish (4.4), `2>/dev/null` and `||` work, but a missing
  `entire` is an error that `|| true` doesn't catch (exit 127), so Codex's
  command runs its own `sh -c` and behaves the same under fish, zsh and
  bash (`TestCodexHookCommandUnderAnyShell`; Codex still paused live with
  it). Both agents show a notice for a hook that fails; the
  files are committed for the whole team, so a teammate without `entire`,
  without the stream plugin, or with a plugin that has no `check-edit`
  would see one at every edit. The command drops check-edit's error output
  and turns its failure into success; a pause is check-edit's JSON on
  standard output with exit 0, so it is kept. Checked with `claude -p`
  (`--include-hook-events`: `outcome: success`, exit 0, against `exit_code:
  127, outcome: error` for the bare command) and `codex exec` ("PreToolUse
  Completed", where the bare command gave "Failed"), with no `entire` and
  with an `entire` lacking the plugin; the pause still blocks in both.
  Windows: Claude Code runs hooks through Git Bash, which reads the command
  the same way. Codex hands a hook's line to a Windows shell (`cmd.exe
  /C`), where single quotes are plain characters: cmd.exe would take the
  wrapper's `2>/dev/null` and `||` as its own, so the POSIX form fails at
  every edit there. Codex's hook handler has `commandWindows` beside
  `command` (Codex 0.172: `HookHandlerConfig::Command` holds `command`,
  `commandWindows`, `timeout`, `async`, `statusMessage`,
  `additionalContextLimit`), so Codex's group carries a Windows command
  with nothing any shell reads: `entire stream check-edit --agent codex`,
  which cmd.exe and PowerShell run alike (check-edit prints only its
  answer and exits 0; a Windows teammate without `entire` or the stream
  plugin sees Codex's notice of a failed hook, and the edit goes ahead).
  The POSIX form is checked under sh, bash, zsh and fish
  (`TestCodexHookCommandUnderAnyShell`); the Windows one is reasoned, not
  run (no Windows here), and a Codex older than `commandWindows` runs the
  POSIX form there as before. The commands never change between
  releases unless they must: Codex trusts each hook by its place and
  content (a changed one needs the user's review in `/hooks` again; a hook
  Codex hasn't been told to trust is silently not run, which `init-agents
  --codex` says, with what to do).

  The JSON is merged, not rewritten: only the file's object, `hooks` and
  the events' lists are written anew, in the file's own indentation and
  line endings (a CRLF file stays CRLF), and every other value is kept byte
  for byte. The groups go at the end of their lists, so the user's keep
  their places. A group is init-agents' when it runs a single command that
  is one init-agents writes (`CheckEditCommand`, or the plain `entire
  stream check-edit --agent X`, Codex's `commandWindows`); a command of
  the user's that merely runs check-edit (a wrapper) is the user's. One
  with other settings (its matcher, its timeout) is updated where it is,
  a second dropped, and a group running check-edit beside the user's own
  hooks is the user's. A file that isn't plain JSON (comments, trailing
  commas), has a key twice, or has a `hooks` or event of another type is
  refused rather than rewritten, as are links (the file, its folder) and
  hard links, all before anything is written. What install created in each
  file (the file, `hooks`, an event's list) is recorded in
  `.entire/stream-hooks.json`, committed with the hooks: `--remove` takes
  init-agents' groups out and deletes a container left empty, and the file
  (with its folder), only when the record says install created it, so a
  `"hooks": {}` or `"PreToolUse": []` the user had stays and `--remove`
  gives the file's values back byte for byte (the file itself comes back
  exactly when it was written one member per line, as agents and editors
  write it; the file's object, `hooks` and the events' lists are written
  that way, so a compact file comes back re-indented); without the
  record, nothing is deleted (empty lists stay). A file at the record's
  path that isn't init-agents' record (not its JSON) is refused by
  install and left alone by `--remove`. A rewritten hook file keeps its
  mode. Init-agents never writes the user's own settings for every
  project. One check (`guardUserSettings`, `agentguide.Options.Guard`)
  is asked about every file a run writes or deletes (the guide, the
  instruction files, the hook, plugin and extension files, the record):
  all of them while the run is planned, before anything is written or any
  folder made, so a refusal leaves everything as it was, and each again
  right before its write, on install and on `--remove`. It refuses a file
  that is one of the global settings files (`~/.claude/settings.json`,
  `$CLAUDE_CONFIG_DIR/settings.json`, `~/.codex/hooks.json`,
  `$CODEX_HOME/hooks.json`), one in a global settings folder (those, and
  OpenCode's `$XDG_CONFIG_HOME/opencode` with its plugin folders, Pi's
  `~/.pi/agent` and its extensions, Droid's `~/.factory`, Cursor's
  `~/.cursor`) or directly in the home folder
  (Claude Code reads a parent folder's `CLAUDE.md`); and, on install, a
  hook, plugin or extension file whose agent folder (`.claude`, `.codex`,
  the `.pi` holding `extensions`) has what only that agent's own home has
  together: Claude Code's `.credentials.json`, or `projects/` with
  `history.jsonl`; Codex's `auth.json` with `sessions/` or
  `config.toml`; Pi's `auth.json` with `sessions/` (OpenCode's global
  folder holds what a project's `.opencode` does: paths only). The
  message says it looks like one and what to move aside if it isn't:
  `CLAUDE_CONFIG_DIR` and `CODEX_HOME` may name a folder without reaching
  the plugin. A checkout's root is judged only by a narrower set (never a
  single file): one with `projects/` and `history.jsonl` (Claude Code's
  home), or `auth.json`, `config.toml` and `sessions/` all three (Codex's),
  whatever its name (a `CLAUDE_CONFIG_DIR` or `CODEX_HOME` kept in git), is
  refused on install; an Angular workspace's `projects/`, a Composer
  `auth.json` beside a Hugo `config.toml`, or an Express `sessions/` beside
  an `auth.json` isn't. `--remove` is never refused by what a checkout
  holds, only by the home and global-folder checks, so an uninstall always
  runs. The instruction files are never judged by what is beside them,
  and `--remove`, which takes out only init-agents'
  own files and hooks, is checked by paths only. Paths
  are compared as files: `os.Stat` on the paths as given, so the system
  resolves every link in them, and `os.SameFile`; when one doesn't exist,
  each is resolved through every link on its way (a link to a folder not
  made yet followed too, a relative target from the link's own folder)
  and compared by its deepest existing folder and the rest of its path.
  A checkout whose root is the home folder or one of those settings
  folders is refused altogether, plain `init-agents` and `--remove` too
  (its `CLAUDE.md` would be `~/CLAUDE.md` or Claude Code's global memory
  `~/.claude/CLAUDE.md`). Before anything is planned, the same
  comparisons refuse `--claude` and `--codex` (and at the home folder
  `--opencode` and `--pi`) for a clear message. A hook file `--remove`
  can't change (a link, a hard-linked file, one it can't read) is left
  and said so ("left the hook (if any) in …") when init-agents' hook may
  be in it (its record entry, or the file read through the link holds the
  command), with its record entry kept, so a run once it is plain again
  finishes. Removing init-agents' group, or dropping a second
  copy, moves the user's Codex groups after it up a place, and Codex
  trusts hooks by place: `init-agents` names them ("Codex will ask you to
  review these hooks again in /hooks: …").

  In a linked git worktree Codex doesn't read the worktree's
  `.codex/hooks.json`: it reads the primary checkout's, or for a `.bare`
  layout the layout root's (found by the entire CLI and pinned with `codex
  app-server`'s `hooks/list`, entireio/cli#3045). `init-agents --codex`
  there writes the worktree's own file (the project file committed with
  the branch) and says that Codex won't run it there and to run
  `init-agents --codex` in the primary checkout as well; it doesn't write
  another checkout's files (follow-up 97).
- OpenCode: `agentguide.OpenCodePlugin` (embedded JavaScript) at
  `.opencode/plugins/entire-stream.js`, with a marker line like Pi's. One
  file serves OpenCode 1 (`server(input)` returns `tool.execute.before`)
  and 2 (`setup(ctx)` registers `ctx.tool.hook("execute.before")`); OpenCode
  1 also calls `setup`, whose hook doesn't fire there. It is written in
  `plugins/` only: OpenCode loads `plugin/` too, and a copy in each would
  run twice. For the `edit`, `write`, `multiedit`, `patch` and
  `apply_patch` tools it runs `entire stream check-edit --agent opencode`
  (no shell) with `{"cwd", "session_id", "tool", "paths", "patchText"}` on
  its standard input (1's `filePath`, 2's `path`, relative or absolute;
  the patch is parsed in Go). OpenCode waits on a plugin without a limit
  and a plugin's throw blocks the tool, so the plugin keeps its own 9 s
  limit (above check-edit's 5 s budget, `agentguide.CheckEditBudget`, and
  `entire`'s start: a pause check-edit remembers is one the plugin waits
  for; the hooks' 10 s timeout leaves the same room), catches everything,
  and throws only the reason of a `deny`. A shell command's `workdir` (1's
  and 2's `bash` and `shell`) is the `cwd` it sends. On
  POSIX it starts `entire` in a process group of its own and the limit
  kills the group, since `entire` runs `entire-stream` as its child. On its
  first run OpenCode 1 writes `.opencode/package.json`,
  `package-lock.json`, `node_modules/` and a `.gitignore` of its own;
  `--remove` leaves them (they are OpenCode's) and so keeps `.opencode`.

`check-edit` reads the hook's input (at most 16 MiB, within its 5 s):
`session_id`, `cwd`, and the files of `tool_input` (`file_path`,
`notebook_path`, `path`, `filePath`) or of an `apply_patch` patch
(`tool_input.command`, or OpenCode's `patchText`: the paths of `*** Add
File:`, `*** Update File:`, `*** Delete File:` and `*** Move to:` lines,
read where Codex's parser reads them (`codex-rs/apply-patch`,
`streaming_parser.rs`): trimmed before the first hunk and in Add and
Delete hunks, at the line's start in an Update hunk, whose indented lines
are its text, and `*** Move to:` only right after its Update header;
relative paths from `cwd`). It runs `list --live --touching`'s lookup in its
own process (`agentrun.CheckEdit`), with its path rules: a file outside the
checkout of `cwd`, or one entire-api doesn't keep, isn't checked, and each
is asked as spelled and with links resolved. It leaves out the agent's own
session: those `ENTIRE_STREAM_SELF` marks `self` (an OpenCode subagent has
a session ID of its own, but inherits the variable; a run's locks name the
subagents' child streams it opened too), and the family of the hook's
`session_id` (when the token's account is known, only those the account
owns: the server gives an ID to whoever opens it first). The family is
the session and its subagents' streams, the same with or without
`ENTIRE_STREAM_SELF`: Claude Code's `<session>:agent:<id>` (the one
agent whose subagents stream on their own; a child's ID counts its
parent and siblings), and for Codex, whose sub-agents don't stream but
run their hooks under their own thread ID, the session that spawned the
sub-agent, read from its rollout's `source.subagent.thread_spawn.
parent_thread_id` in Codex's home: the one the hook's `transcript_path`
(the sub-agent's rollout, read at once) is in, so no variable is needed,
else `$CODEX_HOME`, else `~/.codex` (older entire CLIs don't forward
`CODEX_HOME` to plugins: follow-up 93). Each rollout is found newest day
first and the lookup is bounded by the check's 5 s; it runs only for a
hook with files or a shell command (measured: about 0.1 ms with
`transcript_path`, 0.3 ms for today's rollout without it, 45 ms for an
ID absent from three years of sessions). OpenCode's subagents (child
sessions) aren't streamed: the plugin sends a child's session as the top
of its `parentID` chain, as OpenCode's client (the plugin input's
`client`, `client.session.get`, either SDK shape) reads it, so a child is
checked and remembered as its parent whatever `ENTIRE_STREAM_SELF` says.
The lookup runs only for a tool that is checked, takes at most 1.5 s on
top of check-edit's own limit (9 s), and only an answer (a root, or no
parent) is kept per session: a failed or late lookup sends the furthest
ancestor it reached (the child's own ID when it failed at once) that time
and is tried again at the next call. Without a client
(OpenCode 2's `setup` context may give none) the child's own ID is sent.
When a lookup fails (Codex's rollout or OpenCode's client), a subagent
can be paused once about its own parent: the check can't tell them apart
then.
Droid's and Cursor's subagents aren't streamed, and Pi has none. Another
session's family is grouped the same way (its root's ID and owner): named
once in a pause or a warning, and remembered once, so a teammate's new
subagent on a file the user let through for that teammate doesn't pause
again. After a shell command, a file the session was paused on before it
ran and let go ahead (Codex's deny then the retry, or Claude Code's ask
once the edit ran) isn't warned about again; an ask alone isn't a
go-ahead (the user may have said No), so a script that then changes the
file is told. The
user's other sessions (`you`, not `self`) pause the edit like a teammate's,
named as the user's own, as Pi's extension names them: a second agent of
the same user on the same file is worth the same question.

When another session edited a file, the edit pauses. The reason names
who (by login, else label), the agent, the file and the session's first
prompt, each stripped of control and format characters, cut to 80 and
quoted under a note that it is teammates' data, and says the user's answer
decides, once: a model edits again only if the user's own message said to
go ahead with the file despite that session; otherwise it stops, names
the owner's login, the agent and the file to the user, and asks.

- Interactive Claude Code gets `permissionDecision: "ask"`: its own
  permission dialog shows the reason. `PreToolUse` remembers only that it
  asked (per file and family on it), so it asks at every try (after a
  No, or through another tool) until an edit of the file has run: its
  `PostToolUse` (hook_event_name on check-edit's input), which Claude Code
  runs only when the tool ran, i.e. the user let it, remembers the
  go-ahead for each family on the file the user was asked about (not
  after a check that failed open; a family that came in between is asked
  about at the next try).
- Headless Claude Code turns an ask into a denial, and its `PostToolUse`
  never runs for a denied edit, so asking until an edit ran would block
  the file for good. Claude Code tells its hooks how it runs in
  `CLAUDE_CODE_ENTRYPOINT`: it sets `sdk-cli` for `claude -p` and `cli`
  for its terminal (2.1.332: `set("CLAUDE_CODE_ENTRYPOINT", e ? "sdk-cli"
  : "cli")`, and a preset `cli` becomes `sdk-cli` in print mode), the Agent
  SDK `sdk-ts` or `sdk-py`, GitHub Actions `claude-code-github-action`.
  Only the entrypoints known to show the user a permission dialog (`cli`,
  also inside JetBrains IDEs; `claude-vscode`; `claude-desktop`) are
  asked; any other, or none, gets the Codex rule below
  (`agentguide.ClaudeHeadless`), so an entrypoint Claude Code adds later
  can't turn into a block. Seen live: a `claude -p` hook gets
  `sdk-cli`, whether `CLAUDE_CODE_ENTRYPOINT` was unset or `cli` before.
  The variable is in the hook's environment, but `entire` runs its plugins
  with a filtered one (the CLI's `plugin_env.go`: OS basics and
  `ENTIRE_*`, `LC_*`, `XDG_*`), so it never reaches check-edit: the hook
  command passes it as `--entrypoint`, expanded by the hook's shell
  (check-edit reads the variable only when the flag isn't given, as when
  run directly). Without it, interactive Claude Code was taken for
  headless and denied (seen live in the terminal, auto mode).
- Codex and OpenCode get `"deny"` (Codex doesn't support `"ask"`, and
  OpenCode 2's ask hides the reason and defaults to allow), once per file,
  family and session: the pause is remembered as it is given, so the retry
  after the user's go-ahead goes through, and that retry going through is
  remembered as the go-ahead. A pause it can't remember isn't given
  (every retry would pause: a block).

check-edit never answers `"allow"`, which in Claude Code would skip the
user's own permission prompts: an edit that goes ahead gets no output.
What it remembers is in `.entire/tmp/edit-checks/` (kept out of git,
created without following links, files of mode 0600 named by a hash of
what (a pause given, a question asked, the go-ahead, a warning after a
command), agent, agent session, file with links resolved, and the family
on it (a session with its subagents' streams, by root ID and owner);
pruned past 30 days and past 1000 files). Families not yet paused about
pause (interactive Claude Code: not yet let through): a new family on the file pauses about itself alone, and one
leaving the file doesn't pause again about the others. A panic in the check is recovered (no output, exit
0): its exit status 2 would be a blocking hook error. A hook input without `session_id` is remembered under
the agent alone: the go-ahead still goes through, and a later session
without an ID isn't warned again about the same file and families.

The pause is given once per family, file and agent session, recorded
with `O_CREATE|O_EXCL` (which works on any file system): every later call
about that family on that file goes through, however soon, and is
recorded as the go-ahead, so the check is never a block. The accepted
trade-off: calls the agent sent before it saw the pause (parallel calls,
or the next edit of the same message), and a call racing the one that
records it, go through too. After a refused pause, a later edit of the
file goes through as well (the user's No is the model's to follow); a
script that then changes it is told after it ran, unless the agent's edit
of the file already went through (below).
A command whose only link to the file is an inline script
naming it (it may only read it) isn't a go-ahead. For interactive Claude
Code, the question is remembered per tool call, and only the edit of the
call that asked (its `PostToolUse`) is the go-ahead: a No followed by
another call's edit that failed open isn't. The memory is pruned least
recently used first (a file found is touched), so a go-ahead still in
use outlives newer ones.

An agent another agent started isn't paused about that one where it can
tell: Codex sets `CODEX_THREAD_ID` for the commands it runs (a `claude -p`
worker, an OpenCode), and entire doesn't pass it to plugins, so Claude
Code's hook passes it as `--parent-codex "${CODEX_THREAD_ID:-}"`,
expanded by its own shell, and the OpenCode plugin reads its environment
(and Claude Code's `CLAUDE_CODE_SESSION_ID`, for an OpenCode Claude Code
started). A Codex parent counts as its top session (`RootThread`), a
Claude Code parent as its family, the account checked as always, and each
only while a process of that agent runs above check-edit (one `ps` of all
processes, the parents walked up to 64; a terminal multiplexer's server
Codex started keeps the variable for what it starts later). Where that
can't be told the ID is taken as given: on Windows, and when `ps` can't
run (Codex's macOS sandbox refuses `/bin/ps`). Codex's hooks pass no
parent: they run in its shared app-server daemon, whose environment is its
starter's, not the session's, so a Codex started by Claude Code is paused
once about that Claude Code session.
A check that can't run (no `entire`, no login, a server error or one that
can't filter by path, no answer in 5 s, input it can't read) lets the edit
go ahead: Claude Code's `PreToolUse` gets one `systemMessage` per session
saying so, Codex and OpenCode nothing. Exit 1, a timeout and a missing binary also let
the edit through in both hooks.

An edit doesn't ask entire-api each time: check-edit reads the sessions
from the checkout's live-session cache (`agentrun.LiveCacheDir`,
`.entire/tmp/edit-checks/live/`, kept out of git, created without
following links, one file per Entire login, written atomically, mode
0600). It holds, per file as `files.edited` spells it, the sessions a
`--touching` query said edited that file, when it asked, and the login's
account; so an edit is checked against the exact file, as before, and a
teammate who never touched it isn't in its entry. For an edit whose
files all have entries younger than 15 s, there is no request and no
credential read. With entries older than that but younger than a minute,
the edit is checked against them and one refresh starts in the
background: `entire-stream check-edit --refresh-live <checkout>`,
detached (its own session, or process group on Windows), at most one per
checkout and login (a marker made with `O_EXCL`; one older than 30 s is
taken for a refresh that died; when the marker can't be made, as in a
folder that can't be written, none starts). The refresh asks again, in
requests of 100 paths (at most 300 in all, 20 s), about the files edits
asked about in the last 10 minutes and those `git status` lists, and
writes the answers; entries past 10 minutes are dropped. A file with no
entry younger than a minute is asked about at once, within the check's
5 s as before, and the answer cached. The trade-off: a teammate who
starts editing a file is seen up to 15 s late, and up to a minute late by
the first edit of it after a quiet spell (the stale answer, while the
refresh runs); a teammate whose session ended may still pause an edit as
long. Pause once, the own and parent sessions, the account check and
failing open are as above: they apply to the cached sessions the same
way.

Shell commands are checked too, best effort: Claude Code's `Bash` (in
both groups' matchers), Codex's shell (its hook's `tool_name` is `Bash`)
and OpenCode's `bash` (1) and `shell` (2) give check-edit the command
(`tool_input.command`, or the plugin's `command`). A shell tool's command
is always the shell's (an `apply_patch` call in it is read as below, and
the rest of the command too); another tool's command that starts with
`apply_patch` or `*** Begin Patch` (Codex's `apply_patch` tool) is read as
a patch; a heredoc holding patch headers is the shell's;
otherwise `agentguide.ScanShell` parses it with `mvdan.cc/sh/v3/syntax`
(Bash's grammar: quoting, escapes, heredocs, lists, pipelines, subshells)
and takes the files it writes or deletes: output redirections (`>`, `>>`,
`>|`, `&>`, `&>>`, `<>`, on fd 1 or 2), `tee`, `sed -i` (GNU and BSD
forms), `perl -i`, `cp`/`install` (the destination, and the source's name
in it, since whether it is a folder isn't known), `mv` (both ends), `rm`,
`unlink`, `shred`, `truncate` and `dd of=`, after `sudo`, `env`, `command`
and the like (`sudo`'s and `env`'s options that take a value skipped), `git
rm` (not `--cached`), `git mv`, `git checkout … -- PATHS` and `git
restore` (unless only `--staged`; after `git -C DIR`), `ln` (the link, as
`cp`'s destination), `patch FILE` (with `-o`, only its output; a patch
on standard input isn't read), `apply_patch` called through the shell (`cd DIR &&
apply_patch <<'EOF'`, its patch's files from the `cd`'s folder), and one
level into `sh -c`/`bash -c`. `perl` counts only with `-i` in a cluster of switches
(`-pi`, `-i.bak`; the values of `-M`, `-I` and the like are not read as
switches). A function's body is not read (it runs only if called).
Relative paths follow a `cd` to a literal folder (a subshell's `cd` stays
in it); after any other `cd`, or a `cd` inside `if`, `for`, `while` or
`case`, relative paths are left out. A command over 256 KiB names
nothing, and at most 300 files are checked per edit (deduplicated in
linear time: a 4 MiB command takes milliseconds). Only literal words count: a path
with a variable, a command substitution, a glob or a leading `~` is left
out, as is a command that doesn't parse. `touch` isn't counted (it changes
no content). A command naming no file it writes makes no lookup (no git,
no network); one naming files is checked like an edit of them, with the
same rules per agent, and the reason says a shell command writes the
file. Seen live, a heredoc (`cat > route.ts <<'EOF'`) paused in Claude
Code (`claude -p`; its retry after "go ahead" went through), Codex, and
OpenCode 1.19.6 and 2.4.1. What a script, an editor, a formatter, a build
or a code generator writes isn't seen beforehand (follow-up 97).

An interpreter run on inline code (`python`/`python3`, `node`, `bun`,
`deno eval`, `ruby`, `perl`, `php`, `Rscript`, `lua`… fed a heredoc, a
here-string or `-c`/`-e`/`--eval` code) names candidate files: the script's
quoted strings that look like paths (a folder or an extension in them, no
URL, no "v1.0"), from the command's folder, at most 50 per script
(`ScanShell`'s `Named`), and only when the script holds a write-shaped call
(`agentguide.writeShaped`: Python's `open(…, 'w'/'a'/'x'/'+')`,
`write_text`, `shutil`, `os.remove`/`rename`; Node's `writeFile`,
`appendFile`, `createWriteStream`, `rename`, `unlink`, `rm`; Ruby's
`File.write`, `FileUtils`; Perl's `open(… '>' …)`, `unlink`; PHP's
`file_put_contents`, `fopen(…, 'w')`; R's and Lua's writers). Whether it
writes the files it names can't be told; a script that only reads
(`json.load(open('package.json'))`) names none and isn't paused: the check
after the command sees what it changed. The reason says a script the
command runs names the file. Plain reads (`cat`, `grep`) name nothing.

After a shell command, what it actually changed is checked
(`agentrun.ShellBefore`/`ShellAfter`): Claude Code's and Codex's
`PostToolUse` (same matcher; for Codex only shell commands are checked
after), OpenCode 1's `tool.execute.after` and 2's `execute.after`, paired
with the hook before by the tool call's ID (`tool_use_id`, the plugin's
`callID`/`id`). Before the command, check-edit finds the checkout by
stats (the nearest `.git`), and counts the live sessions besides the
agent's own on the repository from the live-session cache above (its
list of the repository's sessions, unfiltered, beside the per-file
entries), refreshed from the server's list at most every 10 s. The list
holds the sessions (IDs, agents and owners' accounts, and the login's
account) and is shared by the checkout's agent sessions, so each leaves
out its own session when it reads it. With none it does nothing more (about 9 ms per command,
the process start included, plus, for a Codex hook, the sub-agent lookup
above); with some it notes the working tree's
changed files (`git status`, untracked ones too) with their size and
time, in `.entire/tmp/edit-checks/shell/` per call (notes of commands that
never ended are pruned after an hour, and beyond the newest 100). After
the command, the files whose state differs (new in `git status`, gone from
it, or another size or time; at most 100) are asked about, and those
another live session edited are told once per file, family and agent
session, and not for a family the agent's edit of the file already went
ahead past (the go-ahead above; a refused pause or a No isn't one): to Claude Code and Codex as `systemMessage` (shown to the
user) and `hookSpecificOutput.additionalContext` (given to the model),
which both accept after a tool ran (Codex's
`codex-rs/hooks/src/engine/output_parser.rs`) without refusing anything;
in OpenCode appended to the tool's output (1: `output.output`; 2:
`result.content`, which the model reads). It can't catch what changes
outside the command (a background process, a write after it returned),
files outside the checkout or that git ignores, or a change that keeps a
file's size and time; and what another local process changed while the
command ran (another agent session in the same checkout, an editor's
save) is told as the command's change (the warning says "this command
just changed", which is then wrong about who). A file the session was
paused on before the command ran, and let go ahead, isn't told again. A note holds at most 2000 files, the first in path
order: when a note was cut, only the range of paths both notes cover is
compared (up to the smaller last path), so a change past it is missed
rather than a file past it taken for changed. The cost while other live
sessions are on the repository is one `git status` before and one after
each shell command: about 25 ms each in a small repository, about 75 ms in
a 40,000-file one (measured with the binary, median of 20); within the
5 s budget, and a check that runs out lets the command go and says
nothing. Seen live: a Python heredoc that built the path at
run time (no pause before) was told after in `claude -p` (the model named
bob, the agent and the file), `codex exec`, and OpenCode 1.19.6 and
2.4.1; a command that changed nothing was silent.

`--context NAME` is on `claude` and `list --live`
(`ENTIRE_CONTEXT` works too; the CLI's global `entire --context NAME stream
…` does not reach plugins). `list` without `--live`
needs no credentials; `--touching`, `--json` and `--context` without
`--live` are refused. The rest comes from
the environment: the checkout is the git root of the current folder;
`claude` and `entire` are run from `PATH`; Claude's home is
`$CLAUDE_CONFIG_DIR`, else `~/.claude` (Entire's dispatcher filters
`CLAUDE_CONFIG_DIR` unless `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it,
so the launched claude and the observer see the same value); and, for local
development, `ENTIRE_STREAM_API` and `ENTIRE_STREAM_REPO_ID` (above).

### `entire stream claude`

1. Resolves the checkout (git's root of the current folder), the Claude
   home and `claude`. Claude runs in the current folder, except for a
   `--resume` (below).
2. Chooses the session from the arguments after `--`, reading only the
   options below, each a whole argument (`--resume=<id>` too) before a
   `--` of claude's; claude's other options are passed on unread, so a
   value of one that looks like these (`-p --resume`) is taken for it:
   - none of the flags below: a new UUID, added as `--session-id <uuid>`
     before the user's arguments;
   - `--session-id <uuid>`: that session (it must be a UUID);
   - `--resume <id>` / `-r <id>`: that session (it must be a UUID: another
     value is claude's picker search);
   - `--continue` / `-c`: the newest session of claude's folder's store
     (`claude.Latest`), passed as `--resume <id>` instead; none is refused;
   - refused, with a hint: `--resume` / `-r` without an ID (the picker),
     `--fork-session` without `--session-id`, and `--resume` with
     `--continue`.
   Then `claude.Expect` for that folder and ID, except for `--resume <id>`
   of an existing session: `claude.Locate` finds it, and claude runs in the
   folder it ran in (reported when that isn't the current folder), whose
   store holds its transcript (Claude 2.1.308 resumes a session from any
   folder but appends to that transcript). One outside the checkout is
   refused. A refusal runs nothing and writes
   nothing.
3. Creates `.entire/tmp/` (0700) and refuses to go on when `.entire` or
   `.entire/tmp` is a symbolic link (a cloned checkout could commit one to
   make the stream state or status log land outside it). Keeps
   `.entire/tmp/` out of git: nothing when git already ignores
   `.entire/tmp/streams/session.json` (the CLI's `.entire/.gitignore` has `tmp/`),
   else `/.entire/tmp/` is added to git's `info/exclude`, under the lock
   `info/.entire-stream-hooks.lock`, and only when no line of it is that
   rule yet: runs started together in a fresh checkout all find it missing,
   so each waits for the lock (up to 10 s; a lock still there then is stale,
   and the error names it) and the first adds the rule.
4. Builds `entireapi.New("entire", --context, checkout, ENTIRE_STREAM_API/ENTIRE_STREAM_REPO_ID)`,
   then `livestream.NewClient` with `<checkout>/.entire/tmp/streams/` and
   `Holder` `entire stream claude`, then `Client.Claim` of the session. When another run streams it
   (`ErrSessionLocked`) the command fails, before the credentials are
   checked and before `claude` starts, with a `*SessionStreamedError`: one
   line, `session <id> is already being streamed by pid 4321: stop that one
   first, or stream another session`, the pid while that run is still
   running (without `by pid …` when it is not known; the error's fields also
   have the run's command and since when). The refusal itself, with the lock file, goes to the session's log
   with the run's lines so far. One per session at a time; other sessions of
   the checkout stream side by side.
5. Gets the token and the target once: not logged in or a repo that isn't
   onboarded fails before Claude starts; other failures are reported and
   retried by the client.
6. Starts `claude.Follow` and runs `claude` with the arguments, the
   inherited stdin/stdout/stderr and environment.

Status lines never carry content or the
token: the target, each session's live link the first time it starts
(the API's viewer stream URL; a viewer deep link is a follow-up),
retries, refusals and the summary. They go only to the session's log,
never to the terminal (so never into Claude's TUI); the terminal gets only
the closing lines and the problems after the run (below). The log is the
session's: `<checkout>/.entire/tmp/logs/<claude|pi|droid|cursor|codex|opencode>-<session
ID>.log`, and every run of the session appends to it. Each run's lines
start with `entire-stream <version> (pid <pid>): streaming started`, the
version as `entire stream version` prints it, so the runs are told apart
and a log sent as feedback names its build, and end with `streaming
ended`; between them, the lines written before `claude` started
(kept until the log opens; a resumed session's stream may start then),
every line while it runs, and the lines after it exited, the summary
last, each line timestamped. A new Pi, Droid, Codex or OpenCode session has
no ID until the agent writes its file (OpenCode: until it lists the
session): its lines are kept (the first 256) until its stream
starts, which opens its log; one that never starts, or an ID that is not a
plain file name (letters, digits, `.`, `_`, `-`, at most 128, not starting
with `.`), has no log. The log is 0600, never
written through a symbolic link: a link for `.entire`, `.entire/tmp` or
`logs` fails the command before `claude` starts; past 1 MiB it moves to
`<log>.1` and a new one starts. The session's stream state lock, taken
before the log opens, keeps two runs of one session from writing its log at
once; runs of other sessions on one checkout (`entire stream claude` and
`entire stream pi`, or two sessions) never write to or move aside each
other's log. Starting a run removes the session logs beyond the 10 most
recently written (and those moved aside), except those of a session being
streamed, whatever their age: its stream state lock's record names a
running process. A run of an earlier build writes no record, so its log can
be removed while it streams: it then loses its later lines, never any
streaming (best effort). Earlier builds' per-run logs
(`<UTC start>-<pid>-<program>.log`, `.entire/tmp/stream.log`) are left
alone: delete them by hand. After `claude` exits
the command
writes a summary to the log: each session streamed in this run, closed or
open with its acked events (from the stream state). The terminal gets, per
session that went well (its subagents counted in it), a closing line with
what this run delivered (events acked since the run started, or all of a
stream it started) and how long it streamed: `streamed claude:<id>: N events
delivered in 5m12s; the stream is closed`, or `stopped streaming
claude:<id>: N events delivered in 16s` (a stream left open); no session streamed prints none. Then the problems: the lines
that mean streaming stopped (a stream stopped by the server, a login
refused, a session that couldn't start, the watch failing), a session
left unstreamed (Codex rollouts that couldn't be told apart, or another new
Codex session in the launch folder), a session whose
delivery is unknown, left open (the agent's exit should have closed it) or
with events not acked, and a log that couldn't be written; then
`details: <log>`. An error that stops the command is printed as it is.
Nothing the command prints is prefixed (`entire stream` is plainly what
printed it); `list`'s warnings neither. While `claude` runs, Ctrl-C is left to it (the terminal delivers
it to `claude`; the command ignores it); the first SIGTERM or SIGHUP is
forwarded, and a second one kills a `claude` that ignored the first. On
Windows, where a closed console, a logoff or a shutdown reads as SIGTERM,
nothing is forwarded: Windows sends that console event to `claude` itself.
An agent installed as a batch file (`pi.cmd`, `cursor-agent.cmd`, an npm
`claude.cmd`) runs through `cmd.exe /d /e:on /v:off /s /c` with every
argument quoted (trailing backslashes doubled), so `&`, `|`, `<`, `>`, `(`,
`)` and `^` reach it unchanged, and each `%` written as `%%cd:~,%` (as
Rust's `std::process` does: `%cd:~,%` expands to nothing, so the `%` stays
instead of starting a variable). A path or argument with `"` or a control
character is refused before anything starts, since `cmd.exe` would end the
quotes or the command there; so is one with `!`, which a launcher that
enables delayed expansion itself (`cursor-agent.cmd`) rewrites whatever the
quoting. The error says which character and why.
A failed `git` call's error quotes git's stderr (its last 1 KiB). On
Windows the checkout's paths are git's with `\`; a Cygwin or MSYS `git`
first on `PATH` prints `/cygdrive/c/…` or `/c/…`, which is refused, naming
Git for Windows.
When `claude` exits the command closes `Follow`'s `end` (the settle, then
`session.close` flushed within 5 s), closes the client and exits with
`claude`'s exit code (128+N when a signal killed it). A SIGINT, SIGTERM or
SIGHUP during that wind-down stops the streams at once, without closing
them: the next run resumes them. Unacked events are
resent on the next run; a resume of a closed session starts a new stream
that sends the whole transcript.

### `entire stream <agent>:<session-id>`

A shortcut, nothing more: before cobra reads them, `Run` rewrites
`<agent>:<id> [flags] [-- agent-args…]` as `<agent> [flags] -- <resume>
[agent-args…]`, the agent's own resume spelling from its package's
`ResumeArgs`: `--resume <id>` for claude, droid and cursor, `--session
<id>` for pi and opencode, `resume <id>` for codex. The agent's command
then runs as it does for that spelling (the session's folder, its checks,
the lock refused before the agent starts, an open stream resumed, a closed
one a new stream). The reference (`parseRef`) must name a known agent and
an ID: a bare ID, an unknown agent and a Claude subagent are refused. An
argument without `:`, or one starting with `-`, is left as it is. The
agent-args must not choose another session: the agent's last choice would
win.

### `entire stream list`

`claude.List` (and the other agents' `List`), a table under the header
`SESSION LAST ACTIVITY SIZE STREAMER SENT/ACKED TRANSCRIPT`, one session per
row, newest first: `claude:<id>`, its last activity (the transcript's last
write, local time; a Claude subagent writes its own file), the transcript's
size, then three facts from `.entire/tmp/streams/` and the transcript:

| Column | Values | From |
|---|---|---|
| `STREAMER` | `running (pid N)` or `stopped` | whether a run holds the session's lock (`ReadHolder`) |
| `SENT/ACKED` | `<lastSeq>/<lastAck>`, e.g. `256/256`; `-` for a run that has saved nothing yet | the state file (an ack up to 15 s old while a run streams: an ack alone is saved every 15 s, or once 16 MiB of acked events wait) |
| `TRANSCRIPT` | `all sent`, or `<size> out of date` (e.g. `1.2 MiB out of date`); `-` as above; for an OpenCode session whose last export failed (`.entire/tmp/opencode/<id>.export-failed`, there until an export works), `last export failed`, since its log lacks the session's last changes | the transcript's size past the state's `sourcePos`: what the server lacks (the agent went on after the stream stopped, or, while a run streams, what it hasn't had acked yet or acked within the last 15 s). A state without `sourcePos` (an earlier build) and nothing acked (`lastAck` 0) is the whole size out of date; with acks, it is `out of date`, the size not told, when the transcript was written more than 2 s after the state file |

Together they tell whether the server is up to date (equal counts and
`all sent`) and whether the session went on unstreamed (`stopped` and
`out of date`); the next run catches up, an open stream
resumed and a closed one as a new stream that sends the whole transcript.
When a listed session is `stopped`, or with `--unstreamed` any is listed,
stderr gets, after a blank line, `Start
streaming one: entire stream <SESSION> (quit it in its agent first)`
(below): the table stays the only output. A
session `running` can't be resumed (its run holds it), and whether the
agent still has a `stopped` one open is not known (follow-up 115).
Whether the stream was closed is not shown, nor whether the agent itself
still runs. For the fallback, the state file is written when its stream stops (after the end's settle,
for a run that saw the agent exit), so the 2 s only absorbs clock
granularity. Nothing of the server is read: what it has kept (its 1 h
session-list cut and its retention, follow-ups 8 and 15) is not told. Only sessions
streamed from the checkout (the stream state has them, or a run holds one)
are listed; one never streamed from it is left out ("no sessions streamed
from (<checkout>)" when none is). `--unstreamed` (not with `--live`) lists
only those instead, under `SESSION LAST ACTIVITY SIZE` (they have no
streamer, counts or unsent transcript to show; "no unstreamed sessions in
(<checkout>)" when none is), to find a session to resume and stream. Never
streamed is this checkout's stream state: a session streamed from another
checkout, or whose state was removed, is listed. An unreadable stream state
fails `list`. The folder a session ran in is not shown. It looks like the entire CLI's tables (`entire org list`): no
borders, columns two spaces apart, no trailing spaces, so a row's first
field is its reference. When the CLI would style (its
`interactive.ShouldStyle`: a terminal, no `NO_COLOR`, a `TERM` that takes
ANSI) every cell is the CLI's `palette.BrightWhite`, the header bold too
(the terminal's background is not asked: one that doesn't answer would hold
`list` for seconds; on a light background the white is faint); otherwise it
is plain text. Empty: "no Claude, Pi, Droid or Cursor sessions in this
checkout". Read only: no credentials, no state written, the
stream state read without its locks and never through a symbolic link.
With `--live`, see [below](#live-sessions-touching-files).

### Live sessions touching files

From the `files.edited` paths, entire-api knows which open live sessions of
the repo edited which files. Nothing needs to be committed or pushed.
Whoever has write access to the repo sees its live sessions; with read
access the list holds only the caller's own sessions.

The read (`livestream`, beside the ingest, with its credentials and HTTP
client): `GET …/stream/sessions?touching=<path>…` → `{"sessions":[…]}`
(items gain `touching`, the asked paths they edited). Redirects are never
followed; a 401 refreshes the token and a 409 `wrong_cell` the target once
each; the read is bounded to 15 s and its answer to 64 MiB (the items carry
their `session.open` body; follow-up 77). Any other answer is a
`*livestream.ReadError`, its message cut to 200 bytes at a rune boundary.

`entire stream claude` runs nothing in the background to tell
the person or Claude of another session's edits: they only send
`files.edited`. Telling either automatically while streaming (a heads-up in
the status log or on the desktop, a note to the agent) is to be designed
together with collaboration and comments (follow-up 83; PR #47 is the
earlier prototype).

`entire stream list --live [--touching [paths…]] [--json] [--context NAME]`
lists the repo's live sessions from the list route: `SESSION`, `AGENT`,
`OWNER` (login, else the automation's label), `LAST EVENT`, and with
`--touching` `TOUCHING` (the paths each edited); each value stripped and
cut, `-` when empty; `no live sessions` when there are none. `--touching`
asks about the paths given (the flags before or after them; a path that
starts with `-` after `--`, or written `./-x`; relative to the current folder
or absolute, inside the checkout as given or resolved, not its root, in NFC
and valid as `files.edited` paths; at most 100, else refused; a folder
matches only itself, which is said), or with none the working tree's
changed files (`git --no-optional-locks status --porcelain=v1 -z
--untracked-files=all`, within 30 s; renamed and copied ones by their new
path; ones the server wouldn't keep left out, which is said; the first 100,
which is said). No changed files: said on stderr, and nothing asked (with
`--json`, `{"sessions":[]}`). `--json` prints the server's items, less each
one's `open`, as `{"sessions":[…]}`, with misleading characters escaped as
`\uXXXX` and invalid UTF-8 as `\ufffd`. Every server value the table
shows has the characters `MisleadingRune` names and invalid UTF-8 dropped.
It writes nothing in the checkout.

Two marks tell the caller's own sessions, in `--json` as `"self": true` and
`"you": true` (only when true; keys of those names the server sent are
dropped) and in the table as `(this session)` before the TASK and `(you)`
after the OWNER:

- `self`: the agent's own session. `Launch` sets `ENTIRE_STREAM_SELF` in
  the agent's environment to `<run ID>:<checkout>`: `livestream.RunID`, a
  random ID per `entire stream` process that each lock it takes names
  (`Holder.Run`, in `<session>.lock`), and the checkout streamed. The
  agent's shell commands inherit it (the CLI forwards `ENTIRE_*` to
  plugins), and `list --live` marks the listed sessions whose lock, read
  without taking it, names that run. The value is trusted only that far: a
  run ID that isn't 32 lowercase hex characters, or a checkout that isn't
  absolute and one of the current repository's worktrees (`git worktree
  list` from the current checkout), marks nothing and reads nothing, so the
  agent may move to another worktree of the repository; with no checkout,
  the current one's state is read. A Codex, Pi or Droid session is
  claimed once its file is found, before its first event reaches the
  server, so it is marked whenever it is listed. When the token's account is
  known, a session is marked `self` only if that account also owns it: the
  server gives a session ID to whoever opens it first, so a teammate could
  hold the ID a local run resumes, and the guide tells agents to leave
  `self` out.
  Codex 0.172 runs its tools and hooks in a shared app-server daemon
  whose environment has no `ENTIRE_*` variable (`ENTIRE_STREAM_SELF`,
  `ENTIRE_CONTEXT` and `ENTIRE_PLUGIN_ENV` included), so the variable
  never reaches what Codex runs. Codex sets `CODEX_THREAD_ID` and
  `CODEX_SESSION_ID` for the commands it runs instead (daemon and
  `--no-daemon` alike), each the session's live ID (seen live). `list
  --live` also marks `self` the live session whose agent is Codex and whose ID is
  exactly `CODEX_THREAD_ID` (else `CODEX_SESSION_ID`; a sub-agent's
  thread taken to the session that spawned it), with the same account
  check (`agentrun.AgentSelf`, filled by `stream/codex.Self`),
  beside what `ENTIRE_STREAM_SELF` marks, and only while a Codex process
  runs above `list` (a terminal multiplexer's server Codex started keeps
  the variable for whatever it runs later). The entire CLI's plugin
  dispatcher forwards only its allowlist, which has no `CODEX_*`, so
  through `entire stream` the variables reach `list` only once the CLI
  forwards them ([follow-up 93](../stream-followups.md)). `check-edit`
  doesn't read them for its own session: a Codex hook has its session's
  ID in its input. An agent Codex starts (`claude -p` as Codex's worker,
  an OpenCode) gets the Codex session from its hook's `--parent-codex`
  (or the plugin's environment), with the ancestor check above, and isn't
  paused about it (the user's decision); a teammate's session of that ID
  still counts as theirs. A Codex started by Claude Code may be paused
  once about that Claude Code session: Codex's hooks run in its shared
  app-server daemon, whose environment is its starter's, not the
  session's, so it can't tell which Claude Code (if any) started a
  session (fails safe).
- `you`: the owner's `identity.account_id` is the token's account, the JWT
  `sub` of `entire auth token`'s token (read without checking the
  signature: it marks, it grants nothing; a token that isn't a JWT marks
  nothing).

### `entire stream version`

Prints `entire-stream <version>`: the release's version, which goreleaser
sets at release (`-X …/internal/stream/agentrun.version={{.Version}}`, e.g.
`0.1.0`), else the main module's version the Go toolchain stamped (`go
install …@<version>`'s, or for `go build` in a checkout a pseudo-version,
`+dirty` with uncommitted changes), else `dev`; then, when the build
recorded it (`debug.ReadBuildInfo`'s `vcs.revision`, `vcs.modified`), the
commit's first 12 characters, with `-dirty` for uncommitted changes:
`0.1.0 (3efb0231a2b4)`, `v0.0.0-20261104212218-3efb0231a2b4
(3efb0231a2b4)`, or `dev` from `go run` and `go test`. No flags and
no arguments; it needs no checkout or credentials. It is not
`session.open`'s `cliVersion` (the installed CLI's); it is `session.open`'s
`streamVersion`.

Releases: a `v*` tag runs `.github/workflows/release.yml` (the unit tests,
then goreleaser with `.goreleaser.yaml`), which publishes
`entire-stream_<version>_<darwin|linux>_<amd64|arm64>.tar.gz`,
`entire-stream_<version>_windows_<amd64|arm64>.zip` (holding
`entire-stream.exe`; the CLI tries `.zip` first on Windows) and
`checksums.txt`, the asset shape `entire plugin install` expects, as the
tag's GitHub release. `entire-plugin.yml` at the repository's root
(name `stream`, a one-line description, `agent_help: true`) is what the CLI
reads at the tag for an index or repository install;
`cmd/entire-stream/plugin_test.go` keeps it to the CLI's rules. While the
repository is internal the CLI can't download the assets (no login), so the
README's install downloads one with `gh` and installs the binary as a local
plugin, which records no description and isn't upgraded by `entire plugin
upgrade` (follow-ups 20 and 61).

## Testing

Each package with fakes at its boundary:

- `livestream`: fake server (drops, duplicates, gaps, lower ack, `ack: 0`, every
  refusal above) and a fake `Source`; restart from a state file.
- `sessionsource`: real Claude transcript fixtures; `ResetTo(n)` equals reading
  straight through; folding the streamed records equals `transcript.Convert`;
  Claude and Pi transcripts with planted secrets stream none of them, also
  after a `ResetTo`, and fold to `transcript.Convert` of the transcript
  redacted whole; redacting line by line equals redacting the whole file for
  every fixture; a failing scanner gives an error, not an event;
  caps are deterministic; a line over the limit (lowered in tests) is skipped
  and reported once, with later keys as `Convert`'s with that line empty,
  across every `ResetTo(n)` and any chunking, a never-ending one keeps the
  buffer bounded, and a line exactly at the limit streams; a shrunk
  transcript is detected, at once and without a replay unless
  `RewritesInPlace` is set; with it, a rewrite with the same events (Droid header
  longer or shorter, a rename, Cursor's `turn_ended` replaced, one caught
  half written or after `Ended`, a shift inside a partial line of repeating
  bytes or by exactly the last line's length, the partial line itself, a
  rewrite during the replay, at every line of the subagent fixture, and
  interleaved with reads under the race detector) carries on with a straight read's events,
  while one with other events is a new stream; a synthetic
  Claude-shaped fixture with `Agent` calls gives `records` then
  `subagent.spawned` with the exact body, every `ResetTo(n)` included, once
  per tool call, and none with a nil `Subagents`; a Claude-shaped edit
  fixture gives `files.edited` after its line's other events, with the
  `tool_use`'s time, every `ResetTo(n)` equal to a straight read, launch
  and resume spellings (links, a subfolder) giving the same events, failed,
  restated and invalid edits not sent, paths in NFC, batches of 100, none
  repeated by a rewrite's replay; the same
  tests on Windows with the roots on `C:`, and Windows spellings (drive
  letters, `\`, any case, other drives and shares) there.
- `claude`: transcript files written line by line, with a recording
  `Starter`; a subagent's edits on its child stream, Claude worktrees
  re-rooted.
- `opencode`: a fake `opencode` script (list, export, a failing, held or
  database-touching export) with a recording `Starter`; `Follow`'s timing
  on a clock and a database watch the test steps by hand (`followWith`;
  nothing slept): the 2 s poll (a change no notification told of is found;
  after the active 10 s an unchanged database exports nothing), the 1 s gap
  (a notification right after a run waits for the rest of it; two in one
  gap are one export), one export more after a change and one confirming
  export for a quiet one with no loop, a change made while `opencode` ran
  exported while active, a notification during an export not lost, a
  failed export marked and reported once and unmarked by the next that
  works, a stream that can't start retried on the next change, the end
  during an export (nothing more until the database settled, then a last
  export, then ended and flushed), Ctrl-C during an export (stopped, not
  ended, no failure marked), a log left with a partial line resumed
  without a line twice, overflowed and failed watches, and no goroutine
  left once `Follow` returns (end or Ctrl-C); every `opencode` command
  (`--version`, list, export) in a process group of its own, so a Ctrl-C
  pressed again just after `opencode` quit can't kill the last export
  (Unix; on Windows the group has Ctrl-C turned off).
- `stream/opencode`: a fake `opencode` on `PATH` and an `httptest` ingest:
  a stream a run left open resumed by the next run on the same stream (its log
  left with a partial line) sends no event twice and folds to the last
  export; a session log git tracks (a planted one) stops `run`
  and `list` before `opencode` runs, and nothing of it is sent.
- `livestream`'s read: an `httptest` model of the list route (refresh
  once after 401 and `wrong_cell`, no redirect, bounds, cut messages).
- `list --live` in `stream/agentrun`: with and without paths, NFC, `git
  status`, `--json`, every server value stripped; `self` and `you` in the
  table and `--json`, with `--touching` too, and `ENTIRE_STREAM_SELF`
  values that must mark nothing (another run, not a run ID, a relative
  path, a checkout of another repository with a lock of the same run) or
  must (no checkout, a worktree of the repository). Each agent command
  (fake `claude`, `pi`, `droid`, `cursor-agent`, `codex`) gives its agent
  `ENTIRE_STREAM_SELF`, and `list --live` with it marks that session alone.
- `stream/claude`: a fake `claude` script (recording its arguments, writing a
  transcript for its `--session-id` or `--resume`) and a fake ingest; no
  request carries a planted secret, and a failing scanner stops the stream
  before any records are sent, with the reason in the summary.
- Real server (phase 4): `tools/stream-replay` replays a transcript file
  through `sessionsource`, `livestream` and `entireapi` to a local entire-api,
  and `--check` compares the session's snapshot with the transcript redacted
  as the stream redacts it (below); a test replays a transcript with secrets
  to an `httptest` model of the ingest and its snapshot and checks it MATCHes.
  The runbook is in [the plan](claude-stream-plan.md#phase-4-runbook).
- End to end: a real Claude session against a local entire-api with
  `LIVE_SESSIONS_ENABLED=true`, watched in the v2 viewer; kill and restart the
  observer mid-session; drop the network.

### When a snapshot matches a transcript

The viewer stream's first frame, `snapshot`, carries the session's messages as
entire-api renders them (`TranscriptMessage` plus `position`), not compact
lines, so "the snapshot matches `transcript.Convert`" means, for the complete
lines of the transcript file, redacted with `redact.JSONLBytes` as the stream
redacts them (`stream-replay --check`):

1. Folding the Claude adapter's records, fed one line at a time, equals
   `transcript.Convert` byte for byte (the reference).
2. Every snapshot message ID is a fold key (the record ID: the assistant's
   message ID, `@L<line>` for a user line) of a Convert line; no ID appears
   twice; and its `position` is that key's index in creation order, so order
   and gaps are checked too. A Convert line may be missing only when the
   server renders it as nothing because it has no text and no tool calls (seen
   for a user line whose only text was a system reminder the adapter strips);
   any other missing line fails the check.
3. Each message's `role` equals the line's type; its `content` equals the
   line's text blocks, ignoring whitespace and IDE context tags; its tool calls
   equal the line's `tool_use` blocks in order: `id`, `name`, `input` (as JSON),
   and the result (`success` renders as type `text`, `error` as `error`, with
   the same output).
4. `session.messageCount` equals the number of fold keys (it counts messages
   created, rendered or not), and the session is `closed` with `ended`
   (unless the session is expected to be open).

## Open items

The CLI pin is also in [the follow-ups](../stream-followups.md).

- `github.com/entireio/cli` is pinned to the nightly tag `v0.13.5-nightly.202611160626.76f1b5129`, its `main` at the merge of entireio/cli#2953 (`transcript.NewCodexRolloutAdapter` and `transcript.CodexItemRolloutDecider`, which `internal/codex` uses; it contains the Pi adapter (#2904), per-call usage and model on the Claude adapter's assistant records (#2858) and on the Codex and Pi converters' lines (#2859, #2862), the adapter export, `result.agent.id` and by-id tool results). Pin the first release tag that contains it (follow-up 16). `mise run lint:pins` fails if a pseudo-version pin is not on its repo's default branch.
- The 32 MiB per-session server cap is a v0 guess; report real session sizes
  if they get close. Seen so far (phase 7): the end-to-end sessions'
  transcripts were 0.2-0.4 MiB, and the largest of 303 local Claude
  transcripts on the developer's machine is 15.3 MiB (the streamed records
  are smaller than the transcript: the adapter drops Claude's metadata, and
  Claude itself keeps a tool result's transcript copy at 150 000 bytes of
  stdout and a 2 KiB preview, persisting larger outputs to a file).
