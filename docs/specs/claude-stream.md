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
- `entire stream claude --console`: Claude headless under a session host,
  the one exception to passive observation ([below](#entire-stream-claude---console));
  `entire stream claude:<id> --console` reattaches to that session's
  console host. A plain `entire stream claude:<id>` (no `--console`) never
  looks for a console host: it is the passive stream, as before the console.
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
| The repo's redaction settings | Built-in rules are applied (`sessionsource/5`, below); the console (`--console`) applies the repo's settings too (its own loader, `console.ConfigureRedaction`, below); the passive commands don't: the CLI has no helper yet that loads a repo's config without its git strategy | A small exported CLI helper that loads a repo's redaction config, called before streaming (follow-up 1) |
| `turn.start` / `turn.end` | Postponed: the CLI library's turn markers are not settled | New event kinds from the records, format version bump; events keep `turn` 0 until then |
| Heartbeat (passive streams) | Server has no seq-less liveness signal for a stream (a console host has its own, `host/heartbeat/send`) | Empty-batch heartbeat proposed by the server side; open passive sessions silent > 1 h drop out of the session list until then (still reachable by ID) |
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
| `internal/stream` | `entire stream`: a cobra root that only lists its subcommands; `list`, which gathers every agent's sessions; `version`, `agent-help`, `agent-guide`, `init-agents` | Any agent's internals | `agentguide`, `stream/agentrun`, the agent commands, `livestream`, `spf13/cobra`, `charmbracelet/lipgloss` and the CLI's `interactive` and `palette` (`list`'s table) |
| `internal/agentguide` | The guide for coding agents and `init-agents`' writing of it (`.entire/stream-guide.md`, its block in `AGENTS.md` and `CLAUDE.md`, and with `--pi` the Pi extension `.pi/extensions/entire-stream.ts`) | Any agent's internals, the network | `localfs` |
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
   Records are sent as the adapter returns them, whatever their op. Since
   entireio/cli#3278 the Claude, Pi and Codex adapters also return `anchor`
   records (`transcript.OpAnchor`, `{op: "anchor", id, sourceId, ts,
   anchor: {session: "<agent>:<agent session id>", turn: "<turn id>"}}`)
   for the turn anchor the entire CLI injects into each turn's context; they
   survive the line's redaction unchanged. entire-api stores them with the
   other records but makes no message of them: no snapshot message, no
   position, not counted in `messageCount`. Only the agent packages' hooks
   look into records, and they read tool calls, which anchors don't carry.
3. Last: `session.close` `{reason: "ended"}`, only when Claude's `SessionEnd`
   arrives. Stopping or crashing the observer never closes the stream.

Each complete line is redacted before the adapter reads it, with the CLI's
checkpoint redaction and its built-in rules (`redact.JSONLBytes`: betterleaks,
entropy, provider prefixes, URL passwords, database connection strings,
credential key=value); a secret becomes `REDACTED`. A line is redacted alone,
as checkpoints redact a transcript line by line, so the events equal those of
the transcript redacted whole, and the folded records equal what a
checkpoint stores. The repo's own settings (`.entire/settings.json` custom
rules, PII) are not applied yet by the passive commands (follow-up 1); a
console session's are (below). A redaction error (the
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
`error` as the message. (The console's host routes answer their refusals as
`application/problem+json` instead, `detail` being the message; the client
reads both shapes.) A `422` comes from the path patterns too: a session ID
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
- The console's host routes (`livestream/host.go`) are addressed by the
  repo's public id, `repo_<group ULID>`, not `repoId` (a placement ULID,
  which entire-api refuses there with `400 repo_group_id_required`). `repo
  view --json` doesn't name the group, so the host reads it once per
  client, at its first host call, from the repo's metadata on the same cell
  with the same token: `GET {apiUrl}/api/v1/repos/{repoId}` (entire-api's
  v1 `repoMeta`; it isn't on v0 with the stream's routes), whose `id` is
  used when it is already the `repo_` form, else `repo_` and its
  `repo_group_id`. The ingest and the list keep `repoId`. The read follows
  the host calls' rules (a 401 refreshes the token, a `409 wrong_cell` or a
  404 "not in this region" the target, once each); a failed read isn't
  kept, and metadata naming no group is a refusal no retry changes. Before
  the group is known, `ProbeToken` (the login wait's) reads it with the
  token it probes, without refreshing.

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
  fails with "no repo matching" or `remote "origin" not found` (a checkout
  without an origin remote), which no retry fixes (it says only a GitHub origin resolves and how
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
entire stream claude [--context NAME] [-- claude-args…]   start a Claude session and stream it (codex, opencode, pi, cursor, droid the same)
entire stream claude --console [--context NAME] [-- claude-args…]  Claude headless under a session host (claude:<id> --console resumes one)
entire stream claude:<session-id> [--context NAME] [-- claude-args…]  start streaming a listed session (codex:, opencode:, pi:, cursor:, droid: too)
entire stream list [--unstreamed]                          sessions streamed from this checkout, as claude:<id>, codex:<id>, … (--unstreamed: those never streamed instead)
entire stream list --live [--touching [paths…]] [--json] [--context NAME]  the repo's live sessions in Entire
entire stream version                                      this build's version
entire stream agent-guide                                  the guide for coding agents
entire stream init-agents [--pi] [--remove]                put it in the repo's AGENTS.md and CLAUDE.md (--pi: and a Pi extension)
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
else's file alone.

`--context NAME` is on each agent's command and `list --live`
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
and a log sent as feedback names its build, and end with `(pid <pid>):
streaming ended` (so a run refused while another runs, whose lines lie
inside the other's, never ends the other's part); between them, the lines written before `claude` started
(kept until the log opens; a resumed session's stream may start then),
every line while it runs, and the lines after it exited, the summary
last, each line timestamped. A console host opens its log as it starts
streaming (it knows its session's ID), not once the transcript's stream
starts, so even a host whose stream never started writes its start and
end there. A new Pi, Droid, Codex or OpenCode session has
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
`claude`'s exit code (128+N when a signal killed it). A SIGINT during
that wind-down (past 2 s from the exit) lets it go on to `session.close`;
a second one (past 2 s from the first), a SIGTERM or a SIGHUP stops the
streams at once, without closing them: the next run resumes them. Unacked events are
resent on the next run; a resume of a closed session starts a new stream
that sends the whole transcript.

### `entire stream claude --console`

The console (trail A of `docs/superpowers/specs/2026-12-04-console-v1-redesign.md`,
local only: the session's page watches; with trail B1 the page may also
act on the session while the host reports control on (item 11), and with
trail B2 send it prompts and slash commands) is the one exception to
passive observation. Claude runs headless (`claude -p --input-format
stream-json --output-format stream-json --verbose --permission-prompt-tool
stdio`, then `--session-id <uuid>` or `--resume <id>`, then the arguments
after `--`, `--permission-mode` and `--dangerously-skip-permissions`
included: Claude's own permission mode decides what it asks) under a
session host, and the terminal shows it.

1. The command (`internal/stream/claude`, `runConsole`) first refuses
   `--console` on a system where the host can't ask who connects to its
   socket (`console.Supported`): it runs on Linux (`SO_PEERCRED`) and macOS
   (`LOCAL_PEERCRED`), and elsewhere (Windows until its v1.1 owner checks,
   `platform_windows.go`, and the other Unix systems, `peer_other.go`) it says
   "--console isn't supported on <GOOS> yet: it can't check who connects
   to its socket" before Claude, a host or a socket starts. It refuses the
   options the driver owns (`-p`, `--print`, `--input-format`,
   `--output-format`, `--permission-prompt-tool`, `--session-id`,
   `--continue`, `--fork-session`, `--replay-user-messages`, a `--resume`
   with any of them), a short one in a cluster of short flags too (`-pc`
   is refused as `-p` is; claude's options aren't known, so another
   option's separate value that looks like a cluster, `--append-system-prompt
   -cx`, is refused too: give it as `--append-system-prompt=-cx`), and a
   `--resume` whose value is not a session id ("--resume <value> is not
   a session ID", the value quoted and escaped, as without `--console`,
   pointing at `entire stream claude:<session-id> --console`), checks `claude
   --version` against
   `claude.MinConsoleVersion` (`claude_version` otherwise), and starts the
   session's host: this binary again with the same arguments and
   `ENTIRE_STREAM_CONSOLE_HOST=<session id>`, in a session of its own,
   stdout a handshake pipe, stderr the session's log. It waits for the
   handshake (`ready <socket>`, `failed <failure>`, `error <text>`,
   `notice <line>`), prints "This session's page on entire.com shows it
   live. `/exit` ends it." once, and attaches the terminal. The host's
   stdin is a pipe from this command: closed before the terminal attached
   (the command interrupted, killed after `ready`, or failing to attach), it
   ends the host as SIGTERM would, so a session nobody saw is not left
   running hidden and can't be reattached; once attached, the command
   writes one byte and the pipe's closing, as the command leaves, is
   ignored (the terminal's leaving ends the session, step 4; with detach
   it leaves the session running, step 7).
2. The host (`console.RunHost`) takes the session's socket in the per-user
   folder (`$XDG_RUNTIME_DIR/entire-stream` on Linux when set, else
   `<temp>/entire-stream-<uid>`, 0700 and this user's, refused otherwise;
   the socket 0600, one host per session through its lock; a socket path
   past what the system binds, 103 bytes on macOS and 107 on Linux, is
   refused before binding with "the console's socket path is too long",
   the folder, and the variable to shorten: `TMPDIR` (Linux:
   `XDG_RUNTIME_DIR` when set)), starts the
   transcript stream as `entire stream claude` does, with the console's
   login wait as its credentials (`agentrun.StartConsoleStreaming`, the
   console's only; the passive commands' `StartStreaming` is unchanged:
   `agentrun.TestPassiveStreamRefreshesWithTheCheckoutsToken`), and registers with entire-api before
   Claude starts: a server without the console routes (404 without a
   console code, 405) fails with "--console needs a newer Entire server; stream
   without --console until it has one"; a cell that doesn't hold the repo
   (entire-api's problem+json 404 whose `detail` is "repo not in this
   region (…)", without a console code (`not_found`, the status's own, or
   none from an older server), told by its message, any case; a
   console-coded 404 is another refusal)
   is no older server: as for `409 wrong_cell`, the host calls refresh
   the target once and try again, and a register still answered so fails
   with "This repository is served from another Entire region, not by the
   Entire server --console reached: " and the fix: with
   `ENTIRE_STREAM_API` or `ENTIRE_STREAM_REPO_ID` set, unset or correct
   the one(s) set; else check that the Entire login is for the repo's
   region (`entire login`; `--context NAME` or `ENTIRE_CONTEXT` picks it)
   and update the entire CLI so that `entire repo view --json` names the
   repo's region; another host online with
   `already_running` ("running on <machine>: reattach there with `entire
   stream claude:<id> --console`, or End it from the session's page"), someone else's session (`403 not_owner`) with
   `login_expired` ("Signed in to Entire as a different account: run
   `entire login` as yourself."; the account is never shown, nor sent),
   no push access to the repo (a 403 without that code) with "your
   account can't push to this repo, so Entire refused this session: ask
   its owner for push access", and no login at all with `login_expired`
   ("not logged in to Entire: run `entire login`"). A new
   session isn't on entire-api until its transcript stream opens it: the
   host's queue registers first, retrying `404 no_live_session` quietly
   (said after 2 minutes); once registered, that 404 means the session is
   gone. Before any of it, the host applies the repo's redaction settings
   (`console.ConfigureRedaction`), as the CLI's
   `strategy.EnsureRedactionConfigured` does, to its process: the scanner
   engines (`redaction.betterleaks`, `redaction.goredact`, from
   `.entire/settings.json` only), PII (`redaction.pii`: `enabled`,
   `email`, `phone`, `address`, `ip`, `custom_patterns`), inline
   `redaction.custom_redactions`, `.entire/settings.local.json` merged over
   them key by key (ignored whole, unread, when git tracks it; its scanner
   keys ignored), and the rule packs in `.entire/redactors/`. The transcript
   stream (in the same process) and everything the host reports are then
   redacted with the same rules, and its status line says which
   ("secrets redacted (built-in rules and the repo's redaction settings: 1
   custom rule)"). It fails closed: settings that can't be read or parsed
   (bad JSON, a redaction key this plugin doesn't know, with the hint
   to run `entire plugin upgrade stream` when the CLI is newer, else to
   fix the key; a symlinked `.entire`),
   a rule or pattern that doesn't compile or matches the empty string, a
   pack that can't be loaded, or both scanners turned off refuse the
   session before anything is sent or Claude starts ("the repo's
   redaction settings can't be applied, so --console doesn't start …",
   with what to fix). Not applied: the OpenAI Privacy Filter (the CLI runs
   it only when it condenses or exports, not on its per-turn writes
   either) and the image keys (stored checkpoints'); a later change of the
   settings is applied by the next host only (follow-up 1). Each call sets
   exactly the repo's rules: PII off and no custom rules when it asks
   for none.
3. The host's loop owns the session's state and never blocks: one writer
   to Claude, one ordered call queue to entire-api (`host/state/report` when
   what it carries changed, only the latest waiting, and again once back
   online, logged in, or after a heartbeat got through 45 s or more of
   wall time after the last (the machine slept), since entire-api may
   have settled the host offline meanwhile, its turn ended `failed`; a
   state sent again then may still name that turn as running: the page
   trusts the log's `turn.end`, follow-up 140; `host/events` with keys
   `e<n>`;
   `host/permissions` opening a request, Claude's request ID as it is
   (entire-api takes letters, digits and `_.:-`), and
   `host/permissions/{request_id}/resolve` answering or expiring it, the
   ID one escaped path segment), retried with livestream's jittered,
   Retry-After-aware delay, `livestream.Retryable` deciding what a retry
   can't change; a refusal for
   good is acted on (`host_superseded`, `already_running`, `not_owner`, a
   403 or a gone session: the host stops reporting, Claude keeps running,
   the poll of the page's commands stops and the page may act no more
   (held page prompts are dropped, never written, and left claimed:
   follow-up 154; a poll's answer still
   in flight is not taken; control is off, and the terminals are never
   told the page can control the session), the terminals say why, once (the heartbeat's,
   the poller's and a queued call's refusals after the first are only
   logged), in their own
   words, never the server's: `host_superseded` "A newer host took this
   session over: Claude keeps running here, but Entire no longer shows
   it. Reattach to the newer host with `entire stream claude:<id>
   --console` on the machine it runs on.", a 403
   without `not_owner` "Entire refused this session's host: your account
   can't push to this repo; ask its owner for push access. Claude keeps
   running here, but Entire no longer shows it", a gone session "Entire
   no longer has this session: Claude keeps running here, but Entire no
   longer shows it. For a session Entire shows, /exit and start a new one
   with `entire stream claude --console`"; `409 too_many_permissions` on opening a
   request, 256 pending on the session: that request is answered in the
   terminals only, its answer not sent, and they say so ("Entire already
   holds too many permission requests waiting for this session: answer
   the Bash request here; the session's page won't show it");
   `413 control_log_full`, the session's control log at entire-api's
   caps: no more control events or permission requests for the session,
   deliberately final for its control reporting (the log only grows),
   heartbeats and the state still go, and the terminals say so once;
   anything else is logged). `host/heartbeat/send` (the
   host id only) goes every 15 s on its own goroutine; 45 s without one
   getting through, the terminals show `offline`, and "Back online with
   Entire" when one does.
4. The terminal: Claude's text, its tool calls (one line each, a
   subagent's indented), a slash command's own reply (once: of the lines
   with `local_command_run`, one whose `uuid` was given isn't shown
   again, and one repeating a reply already shown is held until the turn
   shows what it is: in a `/compact` turn (a reply whose command is
   `compact`, shown at once, or a `compact_boundary` whose trigger is
   `manual`; the command's first word, any leading `/` dropped) the
   repeats of other commands are dropped; otherwise they are shown before
   the next output (the turn's result at the latest, whatever its
   reason), or when Claude's output ends; `<synthetic>`
   notices and automatic compactions are untouched), permission prompts
   (`? #<n> Allow <tool>: <summary> [y/n]`, the summary the command,
   file, pattern or URL, or for ExitPlanMode the whole plan, never its
   JSON: the page gets it whole (redacted, cut at 16 KiB with
   `summary_truncated`); a terminal prints a summary of several lines
   above the prompt, indented, at most 60 lines then `… (<n> more
   lines)`, and the prompt's summary is its first line without a Markdown
   heading's `#` marks (`? #1 Allow ExitPlanMode: Plan: add hello.txt
   [y/n]`); the tool line is the plan's first line and how many more
   (`ExitPlanMode Plan: add hello.txt (2 more lines)`); the first answer wins,
   everyone sees the outcome, `#<n> <tool>: allowed`), notices, failures
   with their fix (a sentence of its own, ending with a period: "Can't
   reach Entire; the session keeps running here. It reconnects by itself;
   check your connection."; one period between them, none added after a
   fix that ends a sentence already, before a closing quote, bracket or
   backtick too, or that ends with a URL or a path, which it would break
   when copied), `(interrupted)` after each turn that ended by an
   interrupt, and a status line on change (`[phase | mode | Claude Code
   <version>]`: the mode as the session's page names it, Ask, Accept
   edits, Plan, Auto mode or Bypass for `default`, `acceptEdits`, `plan`,
   `auto` and `bypassPermissions`, another as Claude says it; the version
   from the start, as `claude --version` gave it, until a turn reports
   one: `[idle | Claude Code 2.1.337]` before the first turn, and
   `host/register` and `host/state/report` carry it too). What a terminal prints that the agent, a tool, the server
   or a log made up (Claude's text and tool lines, summaries, notices,
   failures and their values, the handshake's notices and errors, a log's
   last lines) has its control characters (C0, DEL, C1) and Unicode
   format characters (Cf: bidi overrides and isolates, zero-width
   characters, U+FEFF; not the zero-width joiner and non-joiner, which
   join emoji and letters in place) shown as visible escapes (`^[`, `\r`, `\u202e`),
   so it can't move the cursor, fake a prompt, or reorder or hide what is
   shown. Each terminal numbers the permissions it shows, never
   reusing a number, so a number typed late can't name another request.
   With one open, `y`/`n` (`yes`/`no`) answers it; with several, `y <n>`
   (or `n #<n>`) names one, and a bare `y` is refused with the numbers
   open ("2 requests are open: answer y 1 or y 2 (n to deny)."). A bare
   `y`/`n` typed after a request shown here was resolved elsewhere, or
   expired, since the last line typed may have been meant for it: it
   answers nothing, even the one request open now, and says so ("That
   request was already answered.", then "#2 is open: answer y 2 or n
   2."); only `y <n>` answers then. A number no longer open is late too.
   A late answer is never a prompt. The trade-off: `late` holds until the
   next line typed, so after someone else answered, a bare `y`/`n` is
   refused once, even when meant for a request opened since. While a
   request is open, anything else typed but `/detach` is refused
   ("Answer y or n first."); Ctrl-C still stops the turn. Anything else
   typed is a prompt, written to Claude at once
   (mid-turn it joins the running turn) and shown on every terminal as
   `> <prompt>` (a prompt of several lines with each break as ⏎, as the
   line editor shows a paste, live and in the history a reattached
   terminal is shown), but not again at the terminal whose line editor
   shows it as typed. As a terminal's view ends (detached, the session
   ended, the host gone), the line editor's `> ` and a line left typed,
   every row of it (one wider than the terminal, the cursor anywhere in
   it), are cleared, under the view's lock, so what the command prints
   then starts on a clean line (best effort: a key typed after the view
   ended is still echoed by the editor, whose reads end with the
   process). At a terminal, bracketed paste is on: a paste of several
   lines stays on the line being typed (each break shown as ⏎) and Enter
   sends it as one prompt; a typed line that went past the line editor's
   4,096 characters (it drops the keys past them) is not sent, nor is a
   piped line over 1 MiB, and the terminal says so; Ctrl-C keeps the
   line being typed. When input that is not a terminal (a pipe, a file,
   `/dev/null`) ends, a last line without its newline still goes as a
   prompt, and the terminal that started the session says "Input ended:
   the session ends once no turn runs." and asks its host to end once
   idle (`end_when_idle` on the local socket): the host ends the session
   as `/exit` does once no turn runs, no permission is open (one may
   still be answered from the page or another terminal), and no prompt
   waits for its turn (every prompt sent counts, mid-turn ones too, less
   the turns started); at once when already idle. Prompts that start
   fewer turns than sent (Claude merging queued prompts into one turn, a
   local command that starts none) don't hold it for ever: once Claude
   was quiet for 30 s with no turn running, counted from Claude's first
   report after the last prompt, the session ends, saying so (follow-up
   139: a per-prompt acknowledgement instead). There is no absolute bound:
   a Claude that never reports leaves the terminal waiting (Ctrl-C has no
   turn to stop; `entire stream claude:<id> --console` from another terminal, then
   `/exit`, ends it). So piped
   prompts run to their end, and no host is left running that nobody can
   type to. It ends the session even with other terminals attached, on
   purpose: the input of the terminal that started it ended. A reattached
   terminal detaches instead. The terminal's leaving (closed: its command
   told to end, SIGHUP or SIGTERM, or its connection lost) ends the
   session at once, as `/exit` does, where no terminal can attach to it
   again: the input of the terminal that started it ending, above, still
   does so (once idle). With detach (step 7), a terminal can attach again,
   so the terminal's leaving no longer ends the session: Ctrl-D on an
   empty line or `/detach` leaves Claude running, and so does a terminal
   closed (the command says "the terminal was ended (<signal>); the
   session keeps running, and `entire stream claude:<id> --console`
   reattaches") or its connection lost (`terminal.detached` is sent); the
   session ends by `/exit`, from any terminal, by the page's End, or by
   its host being told to end (SIGTERM), each as `/exit` does. A typed command is the prompt's first word
   (trimmed and split on JavaScript's whitespace, U+FEFF included, as
   Claude's own parser's `trim()` reads it) when it starts with `/`, in
   any case; `/exit` ends the session whatever follows it. `/clear`, in any case, is refused ("/clear starts a
   new conversation, which the console doesn't follow yet: exit and start a
   new console."), and so are `/reset` and `/new`, as possible aliases of
   it; `/exit` (any case) ends Claude (an interrupt if a turn runs, stdin
   closed, then SIGTERM and SIGKILL to its process group, each step
   bounded), the transcript stream and the host together, and the command
   exits with Claude's status once its host is gone. Once ending began
   Claude starts no turn: no prompt or answer is written to it any more
   (a prompt still queued says it was not sent), and when it holds a
   prompt it started no turn for (one typed mid-turn goes to its stdin at
   once, and Claude would run it after the interrupt, even past the end
   of its input: in bypass, tools after the user ended), the end skips
   closing stdin: SIGTERM to its group follows the interrupted turn's
   result (or at once when no turn runs), and stdin closes only once
   Claude exited (a signal sent is not yet one acted on: Claude handles
   SIGTERM in its own time, and an end of input it saw first would run
   the prompt). Every
   prompt sent counts as held, less the turns started, so a Claude that
   merged prompts into one turn is stopped rather than left to exit by
   itself; a turn that starts anyway once ending began is stopped at its
   start. The page's End is the same end. An exit once ending began is
   the end's doing, never `claude_exited`, whatever its status (Claude
   2.1.337 exits 1 at its input's end after an interrupted turn): the
   session ends cleanly and the command exits 0; an exit before the end
   began stays a crash. Ctrl-C stops the
   running turn only (once per turn), or says "Nothing to stop; /exit
   ends the session".
5. Reported to entire-api (wire: Appendix A of entire-api's console plan):
   `turn.start {turn_id, permission_mode}` and `turn.end {turn_id,
   reason, by?: "terminal"}`, `terminal.attached`/`terminal.detached`,
   `failure {kind, values}` (`claude_exited` only: the others can't reach
   entire-api, or are refusals before the start; its values are the
   session id, the machine and the checkout's `path`, so the page can say
   where to resume, while the terminal's resume command stays `entire
   stream claude:<id> --console`), permission requests
   and their answers (`via: "terminal"`) or expiries (`turn_end`,
   `session_end`), and the state (phase, turn, mode, terminals,
   subagents, background tasks, last error, agent; the last error within
   entire-api's 4 KiB of JSON, its longest values cut at a UTF-8 boundary
   and marked `…`). The host redacts every text it reports with one
   function (`redactText`), as the transcript is, with the CLI's built-in
   rules and the repo's settings (step 2): every agent-supplied text (the
   permission summaries, also cut to 16 KiB, their tool and asking
   subagent, the task commands, the subagent descriptions and types, the
   permission mode, the agent's version and model, these three redacted
   once as reported), the failure values (the checkout's path, the
   machine; not the session ID) and the machine's name in
   `host/register`, before they go to entire-api (IDs are sent as they
   are, and the host's own words, such as `turn.end`'s `by: "terminal"`;
   prompts reach entire-api only in the transcript;
   with the scanners degraded a text is sent as `REDACTED` whole), and the agent's
   last stderr line, which stays on the machine (the terminal's
   `claude_exited` and the session's log; Claude's stderr is never sent).
6. The login wait: livestream refreshes the token after a 401 and stops a
   stream at a second 401 in a row, so the console's credentials return
   from `RefreshToken` only once a heartbeat probe with the new token
   (sent as given, no refresh) was answered with anything but a 401:
   every stream, the queue and the heartbeat wait on one shared wait,
   paced by the stream's retry delay, each caller's context still ending
   its own. The terminals say "login expired: run `entire login`" when the
   server refuses the token, "not logged in to Entire: run `entire login`"
   when there is no login at all (logged out; the network failing is
   neither), and "Entire login works again"
   after; the streams resume on the same stream with the same seqs.
7. Detach and reattach. `/detach`, in any case (or Ctrl-D on an empty
   line at a terminal) leaves the session running in its host: the terminal says
   "Detached: the session keeps running; `entire stream claude:<id>
   --console` reattaches." and exits 0.
   The hosts of this user register in the per-user folder's `hosts/`
   (session, socket, pid), and `entire stream claude:<id> --console`, from
   any folder, attaches to the session's host when it runs on this machine
   (an entry whose process is gone, or whose socket's lock no host holds,
   a pid another process reused, is ignored, and a new host resumes the
   session). A plain `entire stream claude:<id>` (no `--console`) never
   looks for a host: it runs `claude --resume <id>` and streams it as it
   did before the console (a session a host still runs is then refused by
   the stream's lock on it, as any session another run streams).
   `entire stream list`'s marking a session `console` is the console's one
   reach into the passive commands, and it only reads: it creates no
   folder and removes no entry (a crashed host's entry stays until the
   session's next host replaces it). Several terminals may be
   attached at once: each reads the one message list at its own pace,
   from the state and the newest 5,000 entries; any of them answers a
   permission, the first answer wins. A terminal that detaches as the
   session ends is told it ended, not that it keeps running. When
   `/exit` ends a session in a reattached terminal, that terminal, like
   the first, waits for the host to exit (at most 30 s, or Ctrl-C) and
   prints the summary its log ends with (every line after the run's
   "(pid <pid>): streaming ended": what was streamed, and any problem
   with where the details are; only the host's own run's lines, the part
   its `(pid <pid>): streaming started` line starts and its own end line
   ends, so an earlier run's last line, or a line of a run refused while
   it ran (another terminal's start), is never shown as this one's), or "still sending the session's last events to Entire;
   see <log>" (the registry entry carries the log's path). A terminal
   whose host went without a word (it crashed) says "the session's host
   went away; resume it with `entire stream claude:<id> --console`".
   Arguments beside a session whose host runs here (`claude:<id>
   --console --model x`) are refused: reattach with `entire stream
   claude:<id> --console` alone.
8. A host whose lock is held by one that doesn't answer (a session that
   just ended, still sending its last calls) retries the socket every
   250 ms for up to 30 s, telling the terminal "waiting for the session's
   previous host to finish" (when another host takes the freed lock first
   and answers, another resume of the session won it: refused at once as
   running here, never a second Claude), before it refuses ("doesn't
   answer: stop that host, then try again"). A host replaced on another
   machine stops reporting and says so (item 3). Windows support,
   keep-awake, the Unix orphan watcher and crash takeover are deferred to
   v1.1 (follow-ups).
9. Web control (trail B1). The host tells entire-api whether the
   session's page may control the session (`control` on `host/register`
   and every `host/state/report`): off with `not_supported` whenever the host's
   poll of the page's commands isn't working (before its first `200`,
   from an answer without `host/commands/claim`, and from the third failed
   poll in a row until the next `200`: one or two failures, a passing 503, 429
   or network error, leave control on; counted, not timed), whatever the
   mode, so the
   page's End too is refused for a host that wouldn't take it. While the
   poll works: off with `waiting_for_mode` until a turn
   reports Claude's permission mode (Claude reports none before its first
   turn); off with `bypass` for `bypassPermissions` (from the arguments,
   the settings, or a change mid-session: the turn's report says so); off
   with `unknown_mode` for any mode but `default`, `acceptEdits`, `plan`
   and `auto`; on for those. Each change of the poll's working sends the
   state again. The terminals say "This session can also be controlled
   from its page on entire.com." once, the first time control is on (the
   poll works and a turn reported a mode the page acts in); until then
   only the start notice, which says the page shows the session. In
   bypass or an unknown mode it isn't said (the page can only End there),
   nor while the page waits for the first turn's mode. In auto or
   acceptEdits the page (entire.com's) may act, and says so next to its
   input box. The ingest path has zero diff: livestream's changes are
   host calls only. (`console.webControl`.)
   The host long-polls `POST host/commands/claim` (`{host_id, after?,
   wait}`) beside its heartbeat once registered. Its first poll has no
   `after` and `wait` 0, since its `200` turns control on. Later polls
   send the last answer's `cursor` as `after` with `wait` 20. An empty
   answer that came back in under a second is followed by a second's
   pause; a failure, by a poll with `wait` 0.
   The host takes the page's commands once each, in seq order. Stop
   ends the running turn, at most once per turn (`turn.end.by: web`).
   Allow/Deny answers a request still open here; the first answer wins
   (`via: web`), and it is never a rule. A decision that comes once the
   running turn is stopping (the page's Stop queued before it, or
   Ctrl-C) is not applied: the request expires with the turn
   (`expired: turn_end`), as the Stop asked. Stop and Allow/Deny act only
   while control is on. End acts as `/exit` does, in watch-only too.
   A Stop or Allow/Deny whose `age_ms` (how long ago entire-api took it,
   by its clock) is over 30 s is not applied, whatever else holds: the
   host reports `command.expired {seq, why: "late"}` through the call
   queue's kept path (never dropped in an outage) and the terminals say
   "The Stop (Allow, Deny) from the session's page arrived too late, not
   applied." End has no such bound.
   The poller stops only when the host stops reporting and when the
   session ends (End cancels a poll in flight at once, while Claude is
   still ending, and an answer the canceled poll brought anyway is not
   taken); every other failure is polled again. An answer without
   `host/commands/claim` (404 without a console code: none, or the
   status's own `not_found`; or 405: a server from before web control,
   or an older replica during a rolling deploy) leaves the page
   watch-only (`not_supported`), said once in the status log only, and
   is polled again no sooner than 30 s. A "repo not in this
   region" 404 refreshes the target as the host's POSTs do.
   (`console/commands.go`, `livestream.PollCommands`.)
   Prompts from the page (trail B2): each poll's answer lists `claimed`,
   the page's prompts this host claimed and hasn't reported; the host
   takes each seq once (a plain set of the seqs taken), before the
   answer's commands. Blank text (trimmed as JavaScript's `trim()` does)
   is refused; `/exit` ends the session (`exit`), even if control here
   went off after the poll claimed it (entire-api refuses every page
   prompt while control is off, `409 web_off`, bypass included, so a
   page in watch-only ends the session with End, not `/exit`); anything
   else claimed with control off here is cancelled (`web_off`); any slash
   command not on the page's allowlist (`/compact`, `/cost`, `/model`,
   plus `/exit` above — fail-closed so setup- or permission-changing
   commands and unknown commands must be run in the terminal), a command
   the terminal refuses (`/clear`, `/reset`, `/new`), the console's
   `/detach`, or, as a safety net, any prompt while a permission request
   waits here (entire-api refuses those first, `409 permission_pending`),
   is refused (`refused`, the terminals say what and why). Anything else
   is held: the host writes the page's prompts to Claude one at a time,
   in seq order, each only once Claude is idle (no turn running, no
   permission request open, the page's previous prompt done, and no
   terminal's prompt written since the last turn started or ended: else
   the two would go to Claude together and the page's be read by the
   terminal's turn; a terminal's slash command, which may start no turn,
   or a failed write doesn't hold it), so each starts a turn of its own;
   held, a prompt stays `claimed` (entire-api's cap of 32 counts waiting
   and claimed prompts). A held prompt whose turn comes with control off
   by then (bypass since) is cancelled (`web_off`). It is written as the
   page sent it (its indentation too: only the checks trim) and, once
   the write returned, shown in every terminal as "From the page: …"
   (line breaks, U+2028 and U+2029 too, as ⏎; control and format
   characters escaped) and reported `sent`; then `read` by the turn it
   starts (by the one that started while its write was out, if one did).
   It is done at that turn's end. An allowlisted slash command (`/model`,
   `/compact`, `/cost`) may start no turn: it is `read` by its turn if
   one starts, else `read` without a turn once Claude was quiet for 30 s
   after its write or its last report (the ended input's quiet rule,
   counted from the write too, so a command that prints nothing is done).
   A plain prompt Claude took but started no turn for (a dialog swallowed
   it) is done by the same quiet rule, logged, so it never holds the
   page's next prompts.
   One written and shown that no turn took when the session ends (`/exit`
   typed just after its write) is followed in the terminals by "The
   session ended before Claude took the page's prompt.", as the page
   shows it (`session_ended`), so the terminal never reads as if it ran.
   A failed write is `write_failed`, shown as "Not sent to Claude (from
   the page): …"; one cut off by the session's end (`/exit` closed
   Claude's input) is neither reported nor shown: entire-api's
   `session_ended` closes it, as it closes a prompt claimed while the
   session ends and the prompts still held at the end (and
   `host_replaced` the held prompts a host that stopped reporting
   dropped); if the final state never reaches entire-api, they stay
   claimed (its offline settle cancels waiting prompts only: follow-up
   154). Reports go through the call queue's kept
   path (never dropped, keyed `p<seq>.<state>`), past a full control
   log. A page prompt's turn (a slash command's too) that starts in
   `bypassPermissions` is stopped at once, saying so, and the prompt
   cancelled (`bypass`; `sent` first if its write returns later). That
   stop is after the fact, a known limit: Claude reports its mode only as
   a turn starts, so the turn has started in bypass before the interrupt
   reaches it, and Claude may already have run a tool without asking
   (entire-api refuses page prompts in bypass, so this is a mode that
   changed after the claim; follow-up 156). The
   page's Stop of a held prompt cancels it here (`stopped`); of the
   written one, stops its turn (at its start if none has started yet; at
   most once per turn, by web). Typed commands, the terminal's (`/detach`
   too) and the page's, are the first word, trimmed and split on
   JavaScript's whitespace and U+FEFF (`typedCommand`).
   (`console/prompts.go`.)

Who can reach a host: its socket's folder and the socket are this
user's only, and a terminal is accepted only when its process runs as
this user (the peer check above). Any process running as this user can
connect, as it could run `claude` or read the transcript itself: same-user
processes are the user, and that is accepted, not guarded against.

The console adds two protocol timers: the heartbeat (`host/heartbeat/send`
every 15 s; entire-api marks the host offline 45 s after its last post)
and, with the web control of trail B, the command long-poll. Everything
else is a local supervision bound: the 2 s probe of a socket's host; the
socket retried every 250 ms for up to 30 s while a previous host finishes;
the command's 30 s wait for its host's handshake (20 s for the first
registration) and 5 s for it to end, 30 s for a host to finish; the
agent's `End` at most 30 s (the driver's 10 s end wait, 2 s drain, 30 s
drain cap), the session's last calls 5 s (then the queue's call in flight
is cancelled, and no call waiting starts); an ended input's quiet bound of
30 s; 5 s for a leftover process group; the "no live session" notice
after 2 min of registering.

### The other agents' commands

Each agent's command does what `entire stream claude` does, with its own
way of choosing the session (moved here from the README).

`entire stream pi` does the same for `pi`, and always runs it with
`--session <absolute file>`, chosen from Pi's arguments before Pi starts:
none given is a new session file in this folder's session folder;
`--session <file>` is that file (it must be in a session folder of Pi's
home, and may not exist yet); `--session <id>` is the checkout's one session
whose ID starts with it (Pi runs in the folder it ran in); `--continue`
(`-c`) is the newest session of this folder, or a new one. The picker
(`--resume`, `-r`), `--session-id`, `--fork`, `--no-session`,
`--session-dir`, `PI_CODING_AGENT_SESSION_DIR` and a `sessionDir` in Pi's
settings (`<Pi's home>/settings.json` or the project's `.pi/settings.json`)
are refused. Arguments after `--` are Pi's message text, passed on as they
are. The session's ID comes from the file's
header, so a new session's stream opens with Pi's first reply; if Pi exits
before one, nothing is streamed.

`entire stream droid` does the same for `droid` (Factory AI Droid). Droid
names a new session's file itself, so with no session option the session is
the first new file of this folder's session folder
(`<home>/.factory/sessions/-<folder, its slashes as ->/<id>.jsonl`) whose
header isn't a Worker's (a Droid subagent) and names this folder; if two
appear at once (another `droid` in the same folder), neither is streamed.
Each other new file there is noted in the status log with why it isn't the
session (a Worker's, or one that ran in another folder), and if none was,
the end names them.
`--resume <id>` (`-r`) and `resume <id> [prompt…]` resume the checkout's
session whose ID starts with it (droid gets the full ID and runs in the
folder it ran in); `--resume --last` and `resume --last` become that form
with the newest session of this folder. The picker (`-r` or `resume` with
no ID), `--fork`, `--cwd`, `-w`/`--worktree` and a session link are
refused; `resume` counts as the subcommand only as droid's first
argument. Droid rewrites its
header line in place (a generated title, a new cwd); the stream replays the
file and carries on.

`entire stream cursor` does the same for `cursor-agent`. None given adds
`--new-session-id <new uuid>` (a hidden cursor-agent option; one given is
used, in lower case like a `--resume` ID, and refused when it is already a
session's); `--resume <id>` (`--resume=<id>`) is the checkout's session of
that ID, run in the folder it ran in (Cursor finds a chat by its folder;
refused when that folder is gone);
`--continue` and the `resume` subcommand (as the first argument) become
`--resume <the newest session of this folder>`, by Cursor's own rule.
Refused before `cursor-agent` starts: `ls` and the picker (`--resume`
without an ID), and what puts the session's files elsewhere:
`--workspace`, `--worktree` (`-w`), `--worktree-base`, `--data-dir` and
`CURSOR_DATA_DIR`. Cursor writes the transcript
(`~/.cursor/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`) at the
first step after the first prompt, and rewrites it in place at the start of
each turn, which the stream replays without a new stream. It has no tool
results (Cursor keeps those in its own database), and subagents aren't
streamed yet.

`entire stream codex` runs plain `codex`, with its arguments unchanged,
and follows the session's saved files in Codex's home
(`$CODEX_HOME/sessions/<y>/<m>/<d>/rollout-<time>-<id>.jsonl`, then each
continuation `rollout-…-<id>_<window id>.jsonl` Codex writes a resumed
session's turns to). A session of one file (Codex 0.166 appends a resumed
session's turns to it) is read where Codex saves it, nothing copied; one
with a continuation is read through a log of its files' lines, each line
redacted as the stream redacts it, `.entire/tmp/codex/<id>.redacted.jsonl`,
which the stream switches to, on the same stream, when a continuation
appears. Codex writes each item there once
it completes, so each message, tool call and its output appears once it
completes (within a second or so), not word by word. Codex saves a new
session at its first prompt: the session is the first new rollout, in the
day folders from the launch day's on, whose `session_meta` names the
launch folder (links resolved), that a terminal codex started (originator
`codex-tui`, or the older `codex_cli_rs`/`codex-cli`, with source `cli`
or, as 0.166 saves it through Codex's daemon, `vscode`: not an IDE's, the
desktop app's, `codex exec`'s, a sub-agent's or Codex's internal work)
and whose ID (a UUIDv7) was made after codex was launched; the rollouts
there before launch are noted and passed over. If another interactive
`codex` runs in the launch folder when the session appears (its folder
read with `ps` and `lsof`, or `/proc` on Linux), the new session can't be
told from its sessions: nothing is streamed and the terminal says why (if
that check can't run, the session's log says so, and only the ID's time
tells them apart). Two new rollouts appearing together are both refused
the same way; a later one (`/new`, or another `codex`) is reported (on
the terminal too) and not streamed. A session another run streams is
refused before its files are touched. `resume <id>` resumes that session, in the
folder it ran in, and `resume --last` the newest interactive session of
this folder (the status names it; sessions Codex compressed are skipped),
passed to codex as `resume <its
id>` so codex resumes the session followed. When codex exits, the files are read until they have
been quiet for 0.75 s (at most 5 s), and the session is closed. A turn
still running then (Codex 0.167 goes on with it in the background after
`/quit`) is streamed to its end first; the terminal says so. A Ctrl-C
then is the user ending the session: it is closed at once, without the
rest of the turn, and the terminal says so (the next `entire stream codex
-- resume <id>` streams the session again, the rest included, as a new
stream). One whose session files don't grow for 5 minutes (a long
command, or a dead turn) is left open, not closed: nobody ended it (the
next `entire stream codex -- resume <id>` catches up). Refused:
other subcommands (`exec`, `review`, `fork`, …, and the hidden
`cloud-tasks`, `execpolicy`, `stdio-to-uds` and `responses-api-proxy`),
the resume picker, resuming by name, `resume --last` with `-i` images,
`--remote` (the session runs on another app-server), `-c
experimental_thread_store=…` (no local session files; one set in
`config.toml` isn't seen, and its session is never found), `-C`/`--cd`,
`--worktree`, `--help` and `--version`.

`entire stream opencode` does the same for `opencode`, 1.x or 2.x (it reads
`opencode --version` first, and takes that version's arguments and
commands). OpenCode names a new session at the first prompt, so none given
is the one new session that appears in this folder (another opencode
starting one there at the same moment makes both refused); `-s`/`--session
<id>` is the checkout's session of that ID, run in the folder it ran in;
`-c`/`--continue` becomes `--session <the newest session of this folder>`;
OpenCode 1's `--fork` with either streams the fork. Refused before `opencode`
starts: a project path, its subcommands (`run`, `serve`, `session`, `mini`,
…), `--help`, `--version`, `--fork` alone, OpenCode 2's `--server`, and
grouped short options with `-c` or `-s`. OpenCode keeps sessions in its
database (`$XDG_DATA_HOME/opencode/opencode.db`, else
`~/.local/share/opencode`; the file `opencode db path`, OpenCode 2's
`opencode debug paths db`, names, which `OPENCODE_DB` or a non-release
build's channel changes), so on each change of it (at most once a second)
the stream runs `opencode export <id>` (OpenCode 2: `opencode session export
--standalone <id>`, which uses no background service), and appends the
messages that changed, redacted, to
`.entire/tmp/opencode/<session ID>.redacted.jsonl`, which it streams: a
message that grows is sent again whole and replaces the earlier one, and a
message reverted away is dropped. A failed export is reported and run again
on the next change; when `opencode` exits, a last export runs before the
stream closes. Subagents (child sessions) aren't streamed yet. The log is
trusted as the session's own (a resumed session's is streamed
again from its first line), so when git tracks a file in
`.entire/tmp/opencode/` (one committed to the repository, which may plant
a session's log for whoever clones it), `entire stream opencode` and
`list` refuse OpenCode's sessions there until the tracked
files are removed (`git rm -r .entire/tmp/opencode` removes those only).

Of each agent's arguments, `entire stream` reads only the options that
choose the session or put its files elsewhere (above), each as a whole
argument before `--`; everything else is passed on as it is, unread. So an
argument that is another option's value and looks like one of these (a
prompt `--resume`, say: `-p --resume`) is taken for it.

A session started without `entire stream` isn't streamed while it runs:
`entire stream` streams only a session whose agent it runs, on the
terminal it passes down. To stream it, quit it and resume it under
`entire stream <agent>` (`entire stream claude -- --resume <id>`, say).
For Codex, a session Codex hasn't saved yet (it saves one at
its first prompt), one Codex compressed (`.jsonl.zst`; resuming it in
Codex restores it) or archived (`codex unarchive` restores it), a
sub-agent's, one in a format the stream can't follow (an older Codex's,
which saves prompts only as `response_item`s; under `entire stream codex`
a session still undecided when codex exits is that one) and a
`$CODEX_HOME/sessions` (or a folder below it) that is a symbolic link are
refused by `entire stream codex -- resume`. A file
(continuations included) that can't be read for a moment is reported once
and read again; one removed or renamed stops the follow with an error
saying so (the stream stays open), and so does one
rewritten shorter than what was streamed (Codex only appends). `list`
leaves out sub-agents' and Codex's internal sessions. A stream an earlier
build recorded from Codex's app-server starts again once (its format
differs).

### Flags and environment

The flags are `--context NAME` (the `entire` login context), on `claude`,
`pi`, `droid`, `cursor`, `codex`, `opencode` and `list --live`, and `list`'s `--live`,
`--touching` and `--json` ([below](#live-sessions-touching-files)); `ENTIRE_CONTEXT=NAME entire stream …` works too (the
dispatcher forwards `ENTIRE_*`), but the CLI's global form `entire --context
NAME stream …` does not: the CLI rejects `live` as an unknown command.
Everything else comes from the environment:

- The checkout is the git root of the current folder; the agent runs in the
  current folder (a resumed session in the folder it ran in).
- `claude`, `pi`, `droid`, `cursor-agent`, `codex`, `opencode` and
  `entire` are run from `PATH`; `list` runs nothing of Codex or OpenCode
  (OpenCode's rows come from the session logs).
- Codex's home is `$CODEX_HOME`, else `~/.codex`. Entire's dispatcher
  passes a plugin only an allowlist of variables (`PATH`, `HOME`, `TERM`,
  locale, proxies, `ENTIRE_*`, …): `CODEX_HOME`, `OPENAI_API_KEY`,
  `CODEX_*`, `EDITOR` and the like don't reach `entire stream codex`'s
  codex unless `ENTIRE_PLUGIN_ENV` forwards them (for
  example `ENTIRE_PLUGIN_ENV='CODEX_*,OPENAI_API_KEY,EDITOR'`; follow-up 93).
- Claude's home is `$CLAUDE_CONFIG_DIR`, else `~/.claude`. Entire's
  dispatcher filters `CLAUDE_CONFIG_DIR` out of a plugin's environment unless
  `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it; either way the launched
  `claude` and the observer see the same value.
- Pi's home is `$PI_CODING_AGENT_DIR`, else `~/.pi/agent`. The dispatcher
  filters it out the same way (`ENTIRE_PLUGIN_ENV=PI_CODING_AGENT_DIR`
  forwards it), and so any provider API key `pi` reads from the environment
  (forward it too, or keep it in Pi's own login).
- Droid's sessions are in `$FACTORY_HOME_OVERRIDE/.factory`, else
  `~/.factory`; a relative `FACTORY_HOME_OVERRIDE` is resolved against the
  folder `entire stream droid` runs in and given to `droid` absolute. If the dispatcher filters `FACTORY_HOME_OVERRIDE` out too,
  forward it with `ENTIRE_PLUGIN_ENV=FACTORY_HOME_OVERRIDE`.
- Cursor's session list is in `$CURSOR_CONFIG_DIR`, else
  `$XDG_CONFIG_HOME/cursor`, else `~/.cursor`, and its transcripts in
  `~/.cursor` (a `CURSOR_DATA_DIR` that moves them is refused). The
  dispatcher filters `CURSOR_*` out too (`ENTIRE_PLUGIN_ENV=CURSOR_API_KEY`
  forwards an API key; `cursor-agent login` needs none).
- OpenCode's data folder is `$XDG_DATA_HOME/opencode`, else
  `~/.local/share/opencode`, for both versions; the stream and the
  `opencode` it launches see the same value. If the dispatcher filters
  `XDG_DATA_HOME` out, forward it with `ENTIRE_PLUGIN_ENV=XDG_DATA_HOME`.
  Its database is the file `opencode` names (`opencode db path` on
  OpenCode 1.2.4 and later once `opencode.db` exists, `opencode debug
  paths db` on OpenCode 2), else
  `$OPENCODE_DB` (a relative one in the data folder), else `opencode.db`
  there; `OPENCODE_DB=:memory:` is refused. When that file isn't there at
  start, a warning says live updates may only come when `opencode` exits.
  Forward `OPENCODE_DB` the same way if you set it.
  Provider API keys in the environment are filtered out too (forward one
  with `ENTIRE_PLUGIN_ENV`, or keep it in OpenCode's own login).
- Local development: `ENTIRE_STREAM_API=URL` (an entire-api base URL) and
  `ENTIRE_STREAM_REPO_ID=ULID` replace the resolved target (with both, `entire
  repo view` isn't run). The live link is the API's event stream URL. The URL
  (this one or the resolved one) must be `https`, or plain `http` only to
  `localhost`, `127.0.0.1` or `::1`; anything else is refused before `claude`
  starts.

### Closing and files

Only the agent exiting under `entire stream claude`, `pi`, `droid`,
`cursor`, `codex` or `opencode` closes a stream. Stopping otherwise (a crash, a signal)
leaves it open, and the next `entire stream claude -- --resume <id>`,
`entire stream pi -- --session <id>`, `entire stream droid -- --resume <id>`,
`entire stream cursor -- --resume <id>`, `entire stream codex -- resume
<id>` or `entire stream opencode -- --session <id>` resumes it from the last
acked event, with nothing lost or duplicated. Network and server failures are retried. Resuming a closed
session starts a new stream that sends the whole transcript.

Files, in `.entire/tmp/` (kept out of git: `/.entire/tmp/` is added to
`.git/info/exclude` unless the CLI's `.entire/.gitignore` ignores it already):
`streams/`, a `<session>.json` and its `.lock` per session (its stream ID and
acked events; one `entire stream claude`, `pi`, `droid`, `cursor`, `codex`
or `opencode` per session at a time), `logs/`, each session's status log (and
`<log>.1`, its older part once it passes 1 MiB), and
`codex/<session>.redacted.jsonl` (for a Codex session saved in more than
one file only, its files' lines, redacted; not cleaned up yet; the
unredacted `<session>.rollout.jsonl` copy earlier builds kept is removed
the next time the session is streamed), and
`opencode/<session>.redacted.jsonl` (an OpenCode session's messages,
redacted, as the stream reads them; not cleaned up yet). A symbolic link at `.entire`, `.entire/tmp`
or one of these files is refused.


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
| `STREAMER` | `running (pid N)` or `stopped`; for a Claude session whose console host runs on this machine, `console (pid N)` (`console` while its host doesn't hold the lock) | whether a run holds the session's lock (`ReadHolder`); the console's host registry, only read (`console.HostRunsHere`) |
| `SENT/ACKED` | `<lastSeq>/<lastAck>`, e.g. `256/256`; `-` for a run that has saved nothing yet | the state file (an ack up to 15 s old while a run streams: an ack alone is saved every 15 s, or once 16 MiB of acked events wait) |
| `TRANSCRIPT` | `all sent`, or `<size> out of date` (e.g. `1.2 MiB out of date`); `-` as above; for an OpenCode session whose last export failed (`.entire/tmp/opencode/<id>.export-failed`, there until an export works), `last export failed`, since its log lacks the session's last changes | the transcript's size past the state's `sourcePos`: what the server lacks (the agent went on after the stream stopped, or, while a run streams, what it hasn't had acked yet or acked within the last 15 s). A state without `sourcePos` (an earlier build) and nothing acked (`lastAck` 0) is the whole size out of date; with acks, it is `out of date`, the size not told, when the transcript was written more than 2 s after the state file |

Together they tell whether the server is up to date (equal counts and
`all sent`) and whether the session went on unstreamed (`stopped` and
`out of date`); the next run catches up, an open stream
resumed and a closed one as a new stream that sends the whole transcript.
When a listed session is `stopped`, or with `--unstreamed` any is listed,
stderr gets, after a blank line, `Start
streaming one: entire stream <SESSION> (quit it in its agent first)`
(below): the table stays the only output. When a listed session is a
console's, stderr gets `Reattach to a console session (STREAMER console):
entire stream <SESSION> --console` too, which attaches the terminal to its
host (without `--console`, the ref is the plain stream's resume). A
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
`OWNER` (login, else the automation's label), `LAST EVENT`, with
`--touching` `TOUCHING` (the paths each edited), and `TASK` (the owner's
first prompt, on one line, cut to 60 characters); each value stripped and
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

## Limits

What a user meets (moved here from the README):


- **Secrets are redacted with the built-in rules only**: each transcript line
  goes through the CLI's checkpoint redaction (`redact.JSONLBytes`: known
  token shapes, entropy, URL passwords, connection strings, credential
  key=value) before it is sent. The repo's own redaction settings in
  `.entire/settings.json` (custom rules, PII) are not applied yet, but by
  `--console`, which applies them and refuses to start when it can't. If the
  redaction scanner fails, the stream stops rather than send the line.
- `/clear`, or `/resume` of another conversation inside a running Claude,
  switches to a new session ID that isn't followed; the first session's
  stream goes quiet. The new session isn't streamed until it is quit and
  resumed under `entire stream` (`entire stream list --unstreamed` lists
  it). The same holds for `/new`, `/resume` and `/fork` inside Pi,
  and for whatever switches sessions inside a running Droid.
- `files.edited` counts only edits through Claude's and OpenCode's edit
  tools, Pi's built-in `edit` and `write`, and Codex's and OpenCode's
  patches (not shell commands such as `rm`, `mv` or `sed -i`, nor tools Pi
  extensions add under other names; one that replaces `edit` or `write` is
  counted), only Claude, Pi, Codex and OpenCode sessions so far (Droid and
  Cursor sessions send none), and names no branch. An edit through a link or worktree outside the checkout isn't
  counted (Claude's own `.claude/worktrees/<name>/` are).
- Pi subagents (separate `pi` processes started by extensions) and Cursor
  subagents aren't linked or followed, nor are Droid's Workers (its
  subagents), whose sessions `list` leaves out; Cursor IDE sessions aren't
  listed. Codex's and OpenCode's subagents aren't followed either.
- Codex: `/new`, `/resume` and `/fork` inside a running Codex start
  another session, which is not followed (a new one in the folder is
  reported). Each step streams once Codex saves it, complete: no word by
  word text or live command output (follow-up 84).
- After any agent exits, a Ctrl-C within 2 s is taken for the presses that
  quit it, and the session is closed as usual. A later Ctrl-C winds the
  session up now, and the terminal says so: the other agents' wind-down
  (the settle, the final flush; OpenCode's last export) goes on to
  `session.close`, and Codex's wait for a turn running in the background
  ends, the session closed without the rest of the turn; so that no
  session shows live with nothing following it. A
  Ctrl-C within 2 s of that one is the same press doubled. A second one
  later, a SIGTERM or a SIGHUP stops the streams at once, leaving them open
  for the next run (`entire` kills the plugin 5 s after a SIGTERM or SIGHUP
  it forwards).
- A resumed Codex session's token usage starts again from zero, which the
  stored transcript reads as a counter going down: from then on its calls
  show no usage, live as in the checkpoint (follow-up 92). `list` shows at
  most 200 Codex sessions of the checkout,
  found among the 4,000 most recently changed saved sessions (it says so
  when it stops there), without their names.
- One `entire stream claude`, `pi`, `droid`, `cursor`, `codex` or `opencode`
  per session at a time (the session's stream state lock); different
  sessions of one checkout stream side by side, each from its own command.
  A new Pi, Droid, Codex or OpenCode session's ID is known only once the
  agent writes its file (OpenCode: lists the session), so a clash with it shows then, as
  its stream failing to start (nothing is streamed for it).
- A new Droid session is told apart from other droids' only by its file
  appearing after launch in the launch folder's session folder: another
  `droid` starting a session there at the same moment makes both refused,
  and one starting after droid is launched but before ours writes its file
  could be taken for it. A new Codex session is told apart by its
  rollout's `session_meta` (folder, originator, source) and its ID's time,
  and refused while another interactive `codex` runs in the folder; a
  `codex` there that isn't found by that check (its folder unreadable, a
  name other than `codex`) and whose session is made after ours was
  launched, and prompted first, could still be taken for it (follow-up
  63).
- No turn events (`turn.start`, `turn.end`: postponed). Subagents are child
  sessions, linked from the parent by `subagent.spawned`.
- Repo resolution needs a GitHub `origin` remote (or `ENTIRE_STREAM_API` and
  `ENTIRE_STREAM_REPO_ID`).
- Open passive sessions idle for 1 h drop off the session list (passive
  streams send no heartbeat yet; a console host's `host/heartbeat/send` keeps
  its session listed while the host is online); they stay reachable by ID.
- The server caps a session at 32 MiB: past it that stream stops
  (`session_too_large`), and the checkpoint keeps the full record.
- A transcript line over 64 MiB is not streamed (it is reported in the status:
  the session's log in `.entire/tmp/logs/`); the stream goes on after it, and the checkpoint keeps it.
- Images stream inline. One that would put its message over 1 MiB is
  replaced by a note (`[entire-stream: N-byte image omitted, …]`); the
  message's text stays, and the checkpoint keeps the image.
- The console's page prompts (known limits): page prompts a host holds
  when it stops reporting, or when the session ends, are never reported
  by it; entire-api closes them when the final state reaches it
  (`session_ended`) or a new host registers (`host_replaced`), and
  otherwise they stay claimed, counting against the page's 32 (follow-up
  154). A page prompt whose turn starts in bypass is stopped only after
  the turn started (follow-up 156). The commands the page may not send
  are a list kept by hand, checked on each Claude upgrade (follow-up
  155).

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

### Console tests

Each promise of the console and the test that keeps it (deterministic
package tests run on an injected clock with no sleeps, those of the host's
goroutines racing in a `testing/synctest` bubble; the end-to-end ones
run the built binary with a fake `claude` and `entire` on `PATH` against
`streamtest.Model`, on Linux, macOS and Windows CI):

| Promise | Test |
| --- | --- |
| Claude's command line is the driver's flags, the session, then the user's arguments; the options the driver owns are refused, in a cluster of short flags too; a `--resume` that is not a session id is refused as such | `claude.TestHeadlessArgs`, `stream/claude.TestConsoleArgs` |
| Lines are bounded: Claude's stdout and stderr, a terminal's, the host's | `claude.TestReadLinesBounded`, `TestHeadlessOversizedLineIsDropped`, `console.TestReadLineIsBounded` |
| Ending is bounded: interrupt, stdin closed, stop, kill; a Claude deaf to its input's end and SIGTERM, with a child in its group, is killed with its group through the console's driver, nothing left | `claude.TestHeadlessEndInterruptsTheTurn`, `TestHeadlessEndStopsADeafClaude`, `stream/claude.TestConsoleDriverKillsADeafClaudesGroup` |
| Ending while entire-api hangs: the loop ends and Claude is ended anyway; the heartbeat's call is cancelled with the loop, the queue's call gets the bounded drain and is cancelled with the queue, after which no waiting call starts; none of the host's goroutines is left | `console.TestHostEndsWithCallsInFlight` |
| Claude crashing mid-turn, a terminal attached and a request open: the request expires, the turn fails, `claude_exited` goes; the terminal gets the failure, then the end with Claude's status, then its connection closed; the host doesn't end a Claude that exited, and none of its goroutines is left | `console.TestHostCrashMidTurnTellsItsTerminal`, `TestHostAgentExited` |
| A request open at the end (Claude gone before the turn's end) expires as `session_end`, on entire-api and the terminals; Claude gets no answer | `console.TestHostEndExpiresAnOpenRequest` |
| The host told to end (SIGTERM) mid-turn, its terminal attached, ends the session as /exit does: the turn ends, the state says ended, the command exits 0, no host, Claude or socket is left | `e2e.TestConsoleHostTerminatedEndsTheSession` |
| Ending starts no turn: a prompt Claude holds (typed mid-turn, or sent and not yet started) never runs; Claude is stopped after the interrupt's result, stdin left open until it exited | `claude.TestHeadlessEndRunsNoQueuedPrompt`, `TestHeadlessEndRunsNoUnstartedPrompt`, `TestHeadlessEndKeepsStdinOpenPastTheStop`, `e2e.TestConsoleExitRunsNoQueuedPrompt` |
| A slash command's reply is shown once: /compact's repeat of earlier replies (seen live: /model's) isn't shown again, in any order around its own reply (shown at once) and its boundary; the same reply outside a /compact turn, an automatic compaction's, a `<synthetic>` notice, and a held reply (before the next output, in order, or when the output ends) are shown; /compact with arguments or a leading slash counts | `claude.TestStreamReaderSaysLocalRepliesOnce`, `TestHeadlessSaysAHeldReplyAtTheEnd` |
| Headless Claude: init and its mode, a permission round trip, an interrupt, the end (real Claude, nightly) | `claude.TestContractHeadless*` |
| Host calls match the wire (problem+json refusals: code, detail, machine, reason) | `livestream.TestRegisterHost*`, `TestHostRefusalReason`, `TestPostHostStateBody`, `TestPostHostEvents`, `TestPermissions`, `TestProbeToken`, `TestRetryable` |
| The model answers as entire-api does: the wire fixtures (refusals as problem+json, event keys compared as stored, a turn's first `turn.end` wins, `last_error`'s 4 KiB, the page stream's snapshot, which writes nothing: a silent host shows offline in it before any write records it, with its `web` and `web_reason`, and its waiting prompts cancelled, `host_offline`); the matcher catches drift; the pending and control log caps through the real host; the console's routes addressed by the repo's `repo_` group id only, which every e2e call goes through | `streamtest.TestModelAnswersTheWireFixtures`, `TestMatchWireCatchesDrift`, `console.TestHostAgainstTheModel`, `e2e.TestConsole*` |
| Slow terminal never dropped; reattach after more than the kept entries gets the state, then the head | `console.TestMsgListSlowTerminalCatchesUp` |
| Two terminals see a permission and its answer; the first answer wins | `console.TestMsgListTwoTerminalsSeeAPermissionAndItsAnswer`, `TestHostTurnWithAPermission` |
| Calls go in order, retried with the stream's delay; only the latest state waits; the end's drain is bounded | `console.TestCallQueue*` |
| Heartbeat and offline | `console.TestHeartbeatOfflineAndBack` |
| Superseded host stops reporting, Claude keeps running; said once, with how to reattach; a silenced host writes no held page prompt and takes no page command a poll in flight brings, and the page may act no more | `console.TestHostSupersededStopsReporting`, `TestHostSilencedWritesNoHeldPagePrompt`, `TestHostSilencedTakesNoPageCommand`, `TestFailureMessages`, `TestHeartbeatStopsWhenRefused` |
| `host/state/report` only when it changed, and again once back online, logged in or awake after a sleep; too many pending requests: answered here only; a full control log: no more events or requests, the state still goes; said once | `console.TestHostSendsTheStateOnlyWhenItChanges`, `TestHeartbeatRevivedAfterASleep`, `TestHostTooManyPermissions`, `TestHostControlLogFull`, `TestHostAgainstTheModel` |
| `claude_exited` carries the checkout's path; `last_error` within 4 KiB | `console.TestHostAgentExitedSendsItsPath`, `TestHostLastErrorFitsFourKiB` |
| Login wait then resume (same seqs); no login at all told from an expired one | `console.TestLoginWait*`, `TestHostTellsNoLoginFromExpired`, `e2e.TestConsoleLoginExpiryThenResume` |
| The login wait is the console's only: a passive stream's 401 takes the checkout's new token at once, with no probe | `agentrun.TestPassiveStreamRefreshesWithTheCheckoutsToken` |
| Secrets stay home: summaries and Claude's stderr redacted, stderr never sent | `console.TestSummarizeRedactsAndCuts`, `TestHostAgentExited` |
| The repo's redaction settings: a custom rule redacts what the host sends (summary, subagent, task, failure values, model) and the same session's transcript events; settings.local.json merged key by key, its scanner keys ignored, ignored whole when tracked; none: built-ins, said so; settings that can't be applied refuse the console before anything is sent; degraded scanners send nothing of a text | `console.TestHostRedactsWithTheRepoRules`, `TestRedactionSettingsMerge`, `TestRedactionSettingsNone`, `TestRedactionSettingsRefused`, `TestRedactTextWhenScannersDegraded`, `e2e.TestConsoleRedactsWithTheRepoRules`, `e2e.TestConsoleRefusesBrokenRedactionSettings` |
| The six failures and their fixes | `console.TestFailureMessages`, `TestFailureValues` |
| A refusal for good says plainly why in the console's own words, never the account: someone else's session (not sent either), no push access, a gone session, a server without the console | `console.TestHostRefusedForGood`, `TestFirstRegisterSaysPlainly`, `TestFailureValues`, `e2e.TestConsoleRefusedOnSomeoneElsesSession` |
| What a terminal prints of others' text shows control and format characters escaped: the view, the handshake's notices and errors, a failure's values, a log's last line | `console.TestViewPrintsNoControlCharacters`, `TestViewEscapesFormatCharacters`, `TestHandshakeIsEscaped`, `TestLastLineIsEscaped` |
| Registers first; a session not yet open is retried quietly | `console.TestHostRegistersFirst` |
| Start, prompt, permission y, /exit end to end; the transcript stream opens and closes | `e2e.TestConsolePromptPermissionExit` |
| Ctrl-C stops the turn only; `(interrupted)` once per interrupted turn | `console.TestHostInterrupt`, `e2e.TestConsoleCtrlCStopsTheTurn` |
| An exit once ending began is never a crash (Claude exits 1 after an interrupted turn): `/exit` after Ctrl-C ends cleanly, exit 0, no resume hint; an exit before the end stays Claude's | `claude.TestHeadlessEndAfterAnInterruptIsOurs`, `TestHeadlessExitKeepsTheLastStderrLine`, `e2e.TestConsoleExitAfterCtrlCIsClean` |
| Refused before Claude starts: another machine's host, a server without the console routes | `e2e.TestConsoleRefusedWhileRunningElsewhere`, `e2e.TestConsoleNeedsTheConsoleRoutes` |
| A register's 404 "repo not in this region" (no console code; a console-coded one is another refusal) refreshes the target once and registers there; still so, it says the repo is in another region with the fix, never "needs a newer Entire server"; a missing route still does | `livestream.TestRegisterHostNotInRegion`, `TestRegisterHostRefusals`, `console.TestFirstRegister`, `TestFirstRegisterSaysPlainly`, `TestOtherRegionSaysTheFix`, `e2e.TestConsoleRetriesARegion404sRegisterOnce`, `e2e.TestConsoleSaysTheRepoIsInAnotherRegion`, `e2e.TestConsoleNeedsTheConsoleRoutes` |
| `/clear` refused in any case, `/reset` and `/new` too, `/exit` ends | `console.TestHostClearRefusedExitEnds`, `e2e.TestConsolePromptPermissionExit` |
| Typed commands read one way: every refused or non-allowlisted command refused however written (any case, leading whitespace or a BOM, arguments after a space, tab or line break), from a terminal and the page; `/exit` so written ends the session; plain prompts go through and unknown slash commands from the page are refused fail-closed | `console.TestTypedCommand`, `TestHostTypedCommandsAnyWhitespace`, `TestViewDetachIsATypedCommand`, `TestHostRefusesTypedCommandsAnyWay`, `claude.TestPageAllowedCommands` |
| Input at its end: from the start (`/dev/null`) the session ends at once; piped prompts (the last without its newline) run to their end first; the host ends once idle (no turn, none waiting to start, no open request), or after 30 s quiet when fewer turns started than prompts sent, and a mid-turn prompt run as its own turn holds it; the command returns, no host or socket is left; the host's whole end summary, its own run's only (never an earlier run's last line) | `e2e.TestConsoleInputAtItsEnd`, `TestConsolePipedPromptRunsToItsEnd`, `console.TestHostEndsWhenIdle*`, `TestEndSummary` |
| The local socket: the folder 0700 (refused when open to others), the socket 0600, one host per session; a lookup creates no folder; a peer of another uid is refused on Linux and macOS (the host closes its terminal unserved and logs why, a command won't attach to its host; the test stands in the peer lookup, the real one still runs); a socket path too long to bind is refused, naming its folder and the variable to shorten | `console.TestRunDirIsThisUsersOnly`, `TestListenOneHostPerSession`, `TestSocketRefusesAnotherUsersPeer`, `TestExistingRunDirCreatesNothing`, `TestListenSaysTheSocketPathIsTooLong` |
| The terminal: permissions numbered, never reused; a bare y/n answers the one open, with several it asks which and `y <n>` answers that one; a late answer (resolved here, elsewhere or by a state) is never a prompt, and a bare one after a resolution elsewhere never answers a request opened since, one after an answer here does; text is refused while one is open; a summary of several lines (ExitPlanMode's plan) printed above a one-line prompt, bounded; slash commands go as typed, the status line on change, the exit status; the line editor's own prompt is not echoed again, another terminal's is | `console.TestViewAnswersByNumber`, `TestViewLateBareAnswerNeverApproves`, `TestViewPromptsStatusAndExit`, `TestViewStatusNamesModesAsThePage`, `TestHostStatusNamesTheVersionBeforeTheFirstTurn`, `TestViewSkipsItsOwnEcho`, `TestViewShowsAPastedPromptAsTyped`, `TestViewEndsOnACleanLine`, `TestViewFailureFixEndsTheSentence`, `TestViewShowsAMultiLineSummaryAbovePrompt`, `claude.TestStreamReaderParse` (ExitPlanMode's whole plan), `TestToolSummaryOfAPlan`, `e2e.TestConsolePromptPermissionExit` |
| The terminal's keys (a real pty): Ctrl-C interrupts only, busy or idle, and keeps the typed line; a paste of several lines is one prompt; a typed line that went past the editor's limit is refused, even edited back under it, a paste of any length goes whole; a piped over-long line is skipped with a notice | `console.TestViewCtrlCInterruptsOnly`, `TestViewPasteIsOnePrompt`, `TestViewLongLines`, `TestCtrlWatch`, `TestViewSkipsAnOverLongPipedLine` |
| What the registration before Claude starts makes of each answer; someone else's session refused | `console.TestFirstRegister`, `e2e.TestConsoleRefusedOnSomeoneElsesSession` |
| Detach, then reattach from another folder with the session so far; `list` marks the detached session a console's, its footer saying how to reattach; the delivery summary printed escaped | `e2e.TestConsoleDetachAndReattach`, `console.TestPrintDeliveryIsEscaped` |
| Two terminals end to end, one answer recorded, the other's late answer refused, not a prompt | `e2e.TestConsoleTwoTerminals` |
| A host whose process is gone is not reattached | `console.TestRegistryIgnoresAHostThatIsGone` |
| A plain `claude:<id>` never looks for a console host (no folder made) and doesn't attach to one that runs (the passive stream refuses the session the host streams; `--console` attaches), and only a held lock makes an entry a host; a reattached terminal's input at its end detaches | `stream/claude.TestPlainResumeCreatesNoConsoleFolder`, `e2e.TestPlainResumeDoesNotAttach`, `console.TestFindHostNeedsItsLockHeld`, `TestReattachedInputEndDetaches` |
| `/detach` answered `detached`, the session goes on; Ctrl-D on an empty line detaches (after a Ctrl-C too); a held socket's probe | `console.TestDetach`, `TestViewCtrlDDetaches`, `TestAnswers` |
| With detach, the terminal's leaving keeps the session running: a closed terminal's command ends its attach at once and says how to reattach; a test that leaves its command running leaves no host or Claude (the per-user folder's cleanup stops its host) | `console.TestAttachEndsOnTermination`, `e2e.TestRigCleanupLeavesNoProcess` |
| Terminals around a pending request: two attaching at once are both counted and shown it; both detaching leaves it open and the session running (nothing ends or expires); a terminal attaching then is shown it open, and its answer reaches Claude and entire-api | `console.TestReattachAroundAPendingRequest` |
| Two resumes at once, the first host still ending: one host takes the session and its Claude starts only once the first Claude ended; the other, promptly, attaches or is refused as running here (a lock taken meanwhile by a host that answers ends the wait for the previous host), never a second Claude | `console.TestListenWhenFreeStopsAtAHostThatAnswers`, `TestListenWhenFreeWaitsForTheEndingHost` |
| A host's start pipe: closed before the attach ends it, after the attach's byte it doesn't; a start refused is retried with a fresh command | `console.TestWatchStartPipe`, `TestStartWithFallback` |
| `--console` is refused, naming the system, where the host can't check who connects to its socket (Windows and other Unix systems): no claude, host or socket starts | `claude.TestConsoleRefusedWithoutPeerCheck`, `console.TestSupportedOn`, `console.TestNoPeerCheckRefusesTheConsole` |
| A reattached terminal's delivery summary; extra args refused | `e2e.TestConsoleDetachAndReattach`, `claude.TestRefuseExtraArgs` |
| A host that just ended, resumed at once: waits for its lock; a detach racing the end | `console.TestListenWhenFreeWaitsForTheEndingHost`, `TestDetachRacingTheEndIsToldTheEnd` |
| Web control: an allowlist of modes (default, acceptEdits, plan, auto), waiting for the first turn's mode, bypass and unknown modes watch-only at launch (arguments or settings: the same turn report) and mid-session; not_supported, whatever the mode, until a poll works and again from the third failed poll in a row (at once without host/commands/claim) until the next works; the terminals told once, the first time control is on (never in bypass, an unknown mode or before the first turn's mode) | `console.TestWebControl`, `TestHostReportsWebControl`, `TestHostSaysWebControlOnlyWhenOn`, `TestPollerFailures`, `e2e.TestConsoleWebControlFollowsTheMode`, `e2e.TestConsoleBypassAtLaunchWatchesOnly` |
| `control` on the wire; the model keeps it as entire-api does (the wire fixtures) | `livestream.TestHostControlOnTheWire`, `streamtest.TestModelAnswersTheWireFixtures` |
| The long-poll: cursor, pacing, failures, a server without it, a region 404; control off only without host/commands/claim or at the third failure in a row; the end (a terminal's /exit, the page's End, Claude's own exit) cancels a poll in flight while Claude still ends, its late answer never taken, the poller gone | `livestream.TestPollCommands`, `TestPollCommandsRefusals`, `console.TestPollerFollowsTheCursor`, `TestPollerFailures`, `TestPollerControlOffAfterThreeFailuresInARow`, `TestHostReportsWebControl` (control on once a poll worked), `TestHostEndStopsThePoller`, `TestPollerTakesNoAnswerAfterItsCancel`, `TestHostEndCancelsAPollInFlight` |
| The page's Stop, Allow/Deny and End: once each, the first answer wins, not applied without control, End in watch-only, a decision after a Stop of its turn left to expire; a Stop or Allow/Deny over 30 s old not applied, reported `command.expired late` (kept) and said | `console.TestPageCommandsHandledOnce`, `TestHostTakesThePageCommands`, `TestHostFirstAnswerWins`, `TestHostPageCommandsWithoutControl`, `TestHostPageDecisionAfterItsStop`, `TestHostLatePageCommands`, `streamtest.TestModelAnswersTheWireFixtures` (`late_command`) |
| The page's commands racing the terminal and the turn: in acceptEdits and auto an Allow/Deny reaches Claude once, the terminal's and the page's answer sent at once resolve once (the first wins, the other told), one for a request expired with its turn not delivered; a Stop racing its turn's end ends the turn once (one interrupt at most, a turn that finished anyway ends completed, not by the page); End by the page, a terminal and a signal, in any order or at once, ends Claude once and reports the end once; the late bound at age_ms 30,000 (applied) and 30,001 (not), whatever the host's clock | `console.TestHostPageAnswersOnceInAcceptEditsAndAuto`, `TestHostAnswerRaceResolvesOnce`, `TestHostPageStopRacingTheTurnsEnd`, `TestHostPageEndRacingTerminalEnd`, `TestHostLatePageCommandsAtTheBound` |
| The model answers B1 as entire-api: the fixtures, a parked poll woken by a write; its knobs (no long-poll, a poll elsewhere) through e2e | `streamtest.TestModelAnswersTheWireFixtures`, `TestModelPollWakesOnAPageWrite`, `e2e.TestConsoleWithoutHostCommands` |
| B1 through the built binary | `e2e.TestConsolePageStopsTheTurn`, `TestConsolePageAnswersAPermission`, `TestConsolePageEndsInWatchOnly`, `TestConsoleExitWithAParkedPoll`, `TestConsoleWithoutHostCommands` |
| Claimed prompts: once each, refused (non-allowlisted slash commands, a BOM before the command too), /exit, web_off, held until Claude is idle and written one at a time in seq order, each its own turn (after a terminal's prompt's turn too), read by a turn that started before its write returned, shown once written, reported sent/read/cancelled past a full log; a backlog stoppable one by one (held: `stopped`); a slash command done with its turn or after the quiet (one clock wait however many reports, an ended input's quiet too), a plain prompt no turn took done by the same quiet, 40 of them (handed over 32 at most at once, entire-api's cap) never locking the page out; bypass stops a page prompt's own turn; a write cut off by the end left to `session_ended`; a written one no turn took before the end said so in the terminal | `livestream.TestPollCommandsClaimed`, `console.TestPollerClaimedIsNotEmpty`, `TestPageCommandsTakesEachPromptOnce`, `TestHostWritesAPagePrompt`, `TestHostHoldsPagePromptsSentMidTurn`, `TestHostPagePromptBacklogStoppable`, `TestHostPagePromptRefusals`, `TestHostPageCommandIsDone`, `TestHostPagePromptNoTurnTookIsDone`, `TestHostQuietWaitsOnceForManyReports`, `TestHostManyPageCommandsNeverLockThePageOut`, `TestHostStopsABypassTurnOfAPagePrompt`, `TestHostPagePromptReportsAreKept`, `TestHostPagePromptCutOffByTheEnd`, `TestHostPagePromptWrittenThenEndedSaysSo`, `TestHostPagePromptWaitsForATerminalPromptsTurn`, `TestHostPagePromptReadBeforeItsWriteReturned`, `TestViewShowsPagePrompts`, `TestTypedCommand`, `TestJSTrim`, `claude.TestPageAllowedCommands` |
| The page's prompts racing the turns and the quiet: one prompt out to Claude at a time, claimed during a turn, with its end, during a slash command's 30 s quiet (a nanosecond before it is up and as it is up) and during a page prompt's turn; the page's Stop of a prompt in its claim's answer (never written), before and after its turn's start (stopped once, by web), and once it is done (nothing); a turn that starts in bypass stopped after the fact, in the start's own step, ended by web, the prompt cancelled `bypass`, never read, and a prompt claimed then `web_off`; the known gap pinned: held prompts a silenced or ended host leaves unreported (follow-up 154) | `console.TestHostPagePromptsOneTurnAtATimeAroundTheQuiet`, `TestHostPageStopOfAPromptAsItStarts`, `TestHostBypassPagePromptStoppedAfterTheFact`, `TestHostLeavesDroppedPagePromptsClaimed` |
| The model's prompts as entire-api's, by the fixtures (their request and response headers too): claims, moves, closes, the cap of unsent prompts, permission_pending and the other refusals, the page's `Idempotency-Key` (a retry replayed with `Idempotency-Replayed: true`, another text `409 conflict`) | `streamtest.TestModelAnswersTheWireFixtures` |
| B2 through the built binary | `e2e.TestConsolePagePromptRuns`, `TestConsolePagePromptWaitsForTheTurn`, `TestConsolePageCommands`, `TestConsolePageStopsItsPrompt`, `TestConsolePagePromptInBypassIsStopped` |

Trail B's promises are in the rows above (B1: web control; B2: prompts
from the page): bypass at launch, in settings and mid-session (the web
control row), the page's Stop, Allow/Deny and End (the B1 rows), and its
prompts (the B2 rows). The host never applies "always allow" from the
web: a page decision is the driver's `Answer`, which carries no rule
(`console.TestHostTakesThePageCommands`), and Claude's allow is the
tool's input back, without `updatedPermissions`
(`claude.TestHeadlessPromptAndAnswers`). A page prompt runs as a turn of
its own (the host holds it until Claude is idle), so its turn is the one
it starts; a page command that starts no turn ends `read` without one.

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
   and gaps are checked too. Anchor lines are Convert lines but no messages,
   as entire-api folds with a CLI that knows no `anchor` op: a key only an
   anchor record created (or that later records target) is left out of
   creation order until a message record takes it. A Convert line may be missing only when the
   server renders it as nothing because it has no text and no tool calls (seen
   for a user line whose only text was a system reminder the adapter strips);
   any other missing line fails the check.
3. Each message's `role` equals the line's type; its `content` equals the
   line's text blocks, ignoring whitespace and IDE context tags; its tool calls
   equal the line's `tool_use` blocks in order: `id`, `name`, `input` (as JSON),
   and the result (`success` renders as type `text`, `error` as `error`, with
   the same output).
4. `session.messageCount` equals the number of fold keys in creation order
   (it counts messages created, rendered or not; anchors are none), and the session is `closed` with `ended`
   (unless the session is expected to be open).

### Local runs against entire-api

```sh
ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire stream claude --context localhost:8180
ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire stream pi --context localhost:8180
```

There, `go run ./tools/stream-replay --context localhost:8180 --api
http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --check --session <id> --transcript ~/.claude/projects/<the directory Claude
ran in, each non-alphanumeric character as ->/<id>.jsonl` prints `MATCH` when the server's
snapshot matches the transcript (add `--expect-open` for a session whose
stream stays open). For a Pi session add `--agent pi` and pass its session file
(`~/.pi/agent/sessions/<folder>/<time>_<id>.jsonl`); for a Droid session,
`--agent droid` and `~/.factory/sessions/<folder>/<id>.jsonl`; for a Cursor
session, `--agent cursor` and its transcript
(`~/.cursor/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`). For a
Codex session, `--agent codex` and its saved rollout
(`~/.codex/sessions/<y>/<m>/<d>/rollout-…-<id>.jsonl`), with `--transcript`
repeated for each continuation, in order: that checks an `entire stream
codex` stream exactly. For an OpenCode session,
`--agent opencode` and the stream's own session log
(`.entire/tmp/opencode/<id>.redacted.jsonl` in the checkout), whose last
state is what the snapshot must show.

For the viewer, `go run ./tools/live-session-fake --context localhost:8180 --api http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --repo-slug <forge/project/repo> --scenario tools` plays a scripted session (`basic`, `tools`, `long` or `drop`) with what a Claude transcript doesn't give yet: turn events, replies growing a few words at a time, drop records. It prints each session's viewer link, and Ctrl-C closes the sessions as detached.

## Open items

The CLI pin is also in [the follow-ups](../stream-followups.md).

- `github.com/entireio/cli` is pinned to the nightly tag `v0.13.7-nightly.202612040616.f95c480b1`, the first with entireio/cli#3278 (turn anchors: `anchor` records from the Claude, Pi and Codex adapters and the compact transcript's `anchor` line). It contains #2953 (`transcript.NewCodexRolloutAdapter` and `transcript.CodexItemRolloutDecider`, which `internal/codex` uses), the Pi adapter (#2904), per-call usage and model on the Claude adapter's assistant records (#2858) and on the Codex and Pi converters' lines (#2859, #2862), the adapter export, `result.agent.id` and by-id tool results. Pin the first release tag that contains it (follow-up 16). `mise run lint:pins` fails if a pseudo-version pin is not on its repo's default branch.
- The 32 MiB per-session server cap is a v0 guess; report real session sizes
  if they get close. Seen so far (phase 7): the end-to-end sessions'
  transcripts were 0.2-0.4 MiB, and the largest of 303 local Claude
  transcripts on the developer's machine is 15.3 MiB (the streamed records
  are smaller than the transcript: the adapter drops Claude's metadata, and
  Claude itself keeps a tool result's transcript copy at 150 000 bytes of
  stdout and a 2 KiB preview, persisting larger outputs to a file).
