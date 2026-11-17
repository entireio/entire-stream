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
  `entire stream claude` (its ID known before it starts) or one named with
  `entire stream attach claude:<id>`. No hooks are installed; the one
  exception is the [overlap heads-up](#overlap-heads-up)'s hook, passed to
  `claude` on its command line for one run.
- `entire stream claude`: start the stream and run `claude` in the same
  terminal; `entire stream attach`, `entire stream list`.
- Each successful edit as a `files.edited` event (`sessionsource/6`), and
  `entire stream list --live [--touching [paths…]]`: the repo's live
  sessions, or those that edited given files ([below](#live-sessions-touching-files));
  and the [overlap heads-up](#overlap-heads-up): other live sessions of the
  repo that edited the same files, told to the person and, under `entire
  stream claude`, to Claude.
- Resume after network failures and process restarts without losing or
  duplicating anything.

Deferred (tracked, not forgotten; the first four are in [the follow-ups](../stream-followups.md), with more found while building):

| Item | Why deferred | How it comes back |
| --- | --- | --- |
| The repo's redaction settings | Built-in rules are applied (`sessionsource/5`, below); the CLI has no helper yet that loads a repo's config without its git strategy | A small exported CLI helper that loads a repo's redaction config, called before streaming (follow-up 1) |
| `turn.start` / `turn.end` | Postponed: the CLI library's turn markers are not settled | New event kinds from the records, format version bump; events keep `turn` 0 until then |
| Heartbeat | Server has no seq-less liveness signal | Empty-batch heartbeat proposed by the server side; open sessions silent > 1 h drop out of the session list until then (still reachable by ID) |
| Image externalization | Images stream inline as base64 (see the size caps); they count toward the server's 32 MiB per session | The CLI's image externalization in its adapters (follow-up 7) |
| Other agents (ACP-driven, OpenCode) | One provider first; Pi, Droid, Cursor and Codex have since come back this way | One new agent package next to `claude`; nothing else changes (Codex's package hands over the session's saved rollout file, or, for a session Codex saved in more than one file, a redacted log of their lines in order, as the transcript) |

## Architecture

The layers, what each one hides, and where future additions go are described in
[the stream architecture](../stream-architecture.md).

Dependencies point down only. No package imports a sibling or a package above it.

```text
                 stream               wiring only: the root command, attach, list;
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
| `internal/claude` | Where Claude transcripts live (finding a session, listing the checkout's), which changes concern it, building the Claude adapter | HTTP, git, seq/ack, event shapes, Claude's settings (beyond `HooksOff` reading which disable hooks, and the heads-up's hooks for one run's `--settings`) | `sessionsource`, `trigger`, `cli/transcript` (`NewClaudeAdapter`), `localfs` (no `net/http`) |
| `internal/trigger` | Native file notifications on folders, the debounce, the end settle | Sessions, transcripts, agents, HTTP | `localfs`, `fsnotify` |
| `internal/entireapi` | Token and repo target from the `entire` CLI, caching | Everything else | stdlib (`os/exec`) |
| `internal/stream` | `entire stream`: a cobra root that only lists its subcommands; `attach` and `list`, which route a session to its agent's command; `version`, `agent-help`, the hidden `heads-up` (Claude's hooks run it) | Any agent's internals | `stream/agentrun`, the agent commands, `livestream`, `spf13/cobra`, `charmbracelet/lipgloss` and the CLI's `interactive` and `palette` (`list`'s table) |
| `internal/stream/claude` (and `stream/pi`, `stream/droid`, `stream/cursor`) | One agent's command (`entire stream claude`): its flags and `-h`, the reading of claude's arguments, its run, `Attach` and `List`; for Claude, the agent's note: its hooks for the run (`hooks.go`) and the hidden `heads-up`'s format | Another agent | `stream/agentrun`, `internal/claude`, `spf13/cobra` |
| `internal/stream/agentrun` | What the agent commands share: the checkout (git) and its state folder, the stream (`StartStreaming`), running the agent (`Launch`), `AttachSession`, the status and its logs, the heads-up's poller (`StartHeadsUp`), the agent's note's socket and hook subcommand (`notesock.go`: `ListenNotes`, `NoteHook`), and `list --live` (`ListLive`) | Any agent | `sessionsource`, `livestream`, `entireapi`, `selfupdate`, `localfs`, `x/sys/unix`, `spf13/cobra` |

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

// The reads beside the ingest (the overlap heads-up); a refusal is a *ReadError
// {StatusCode, Code, Message, JSONError}.
func (c *Client) Overlaps(ctx context.Context, sessionID string) ([]Overlap, error)      // the session's family's overlaps
func (c *Client) LiveSessions(ctx context.Context, touching []string) ([]LiveSession, error) // the repo's live sessions; at most MaxTouching (100) paths
func (c *Client) LoadHeadsUp(sessionID string) (HeadsUp, error) // what was told ({Seen, Given []OverlapKey}); the session must be claimed
func (c *Client) SaveHeadsUp(sessionID string, h HeadsUp) error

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
	CLIVersion, StreamVersion string                 // session.open cliVersion (the installed entire CLI's) and streamVersion (this build's)
	Report                    func(string)           // a skipped line's report; nil discards it
	Edited                    func(sessionID string) // called when Next produces a files.edited; must not block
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
func Locate(cfg Config, id string) (Session, error)          // attach: by ID in any store, checked against the checkout
func Expect(cfg Config, dir, id string) (Session, error)     // launch in dir: the transcript may not exist yet
func List(cfg Config) ([]Listed, error)                      // the checkout's sessions, newest first
func Latest(cfg Config, dir string) (Listed, error)          // the newest session of dir's store (--continue)
func Follow(ctx context.Context, cfg Config, s Session, sessions Starter, end <-chan struct{}) error
func HooksOff(cfg Config) string // why Claude won't run --settings hooks, or "" (read only)
func HeadsUpHooks(command func(event string) string) map[string][]any // UserPromptSubmit, PostToolUse on the edit tools
func WithHooks(args []string, settingsAt []int, dir string, hooks map[string][]any, write func([]byte) (string, error)) ([]string, error)
func Subcommand(first string) bool                          // claude mcp …: no session
func WriteHookContext(w io.Writer, event, text string) error // a hook's additionalContext answer
func ParseHookInput(input []byte) (HookInput, error)      // a hook's stdin: {SessionID, AgentID}; InSubagent()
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
default: a transcript is append-only (Claude, Pi).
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
stopped stream in its summary; `attach` ends (below).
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
`notebook_path`). Shell commands (`rm`, `mv`, `sed -i`) and reads are not
edits.

- A `tool_use` block of an edit tool is noted by its ID with the timestamp
  of the record holding it (results carry none, and the read time would
  make an attach of an old session look fresh); an edit whose record has no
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
  link outside the checkout is not sent (follow-up 75), so launch, attach
  and resume (whose launch folders are spelled differently) give the same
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

`Options.Edited(sessionID)` is called each time `Next` produces a
`files.edited` (not while `ResetTo` skips events, nor in a rewrite's
replay), so `entire stream` can ask for overlaps soon (below).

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
- A Claude session's heads-up, `<name>.heads-up.json`, sits beside its
  file, under the same lock and the same no-link rules (see the
  [overlap heads-up](#overlap-heads-up)); `ReadSaved` skips it.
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
  127.0.0.1 or ::1, is allowed`), and `entire stream claude` and `attach`
  fail with it before `claude` starts or anything is read. `Target` is the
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
- `Locate(cfg, id)` (attach): `<id>.jsonl` in any project store (at most
  16 384 stores), its `cwd` read from the first lines (at most 100 lines,
  16 MiB); several stores with it: the newest written one inside the checkout.
  A copy whose `cwd` can't be read is skipped; when it is the only one, its
  read problem is the refusal (`ErrUnreadable`).
  Refusals wrap one exported error each: `ErrInvalidID`, `ErrSubagentID`
  (naming the root to use), `ErrUnknownSession`, `ErrOutsideCheckout` (saying
  where it ran), `ErrNotRegular` (a symlinked transcript or store) and
  `ErrUnreadable`. `attach` refuses on all of them; `claude -- --resume <id>`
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
  stops every stream: it stays open for a resume. A nil `end` never closes
  (attach).
- Adapter: `transcript.NewClaudeAdapter()`; `Agent` is `"Claude Code"`
  (`claude.AgentName`), `CWD` the checkout root.
- Edits: the root and each subagent get the same `Transcript.Edits`
  (`files.edited`, above): Claude's edit tools, the checkout root as given
  and with links resolved, the session's folder (`Session.Dir`) with links
  resolved as `WorkDir` (empty when it can't be: removed, a broken link),
  and `Rebase` for Claude's worktrees in `.claude/worktrees/<name>/`.
- `HooksOff(cfg)`: why Claude won't run hooks passed with `--settings`, read
  from its managed and user settings (the [overlap heads-up](#overlap-heads-up));
  it never writes them. `HeadsUpHooks`, `WithHooks`, `Subcommand` and
  `WriteHookContext`: the heads-up's hooks for one run, merged into an
  owner's `--settings` (a file's merge written by the caller), and the
  hook's answer; `stream/claude` names the command and the merged file.

The safe paths, directory watch and subagent naming were copied from the
prototype's `internal/streamobserver` (`store.go`, `watch.go`,
`subagents.go`; historical, deleted after `ef1e35c`), not imported.

## `entire stream`

```text
entire stream claude [--context NAME] [--no-heads-up] [-- claude-args…]   start a Claude session and stream it
entire stream attach claude:<session-id> [--context NAME] [--no-heads-up]  stream a session that is already open
entire stream list                                         sessions streamed from this checkout, as claude:<id>
entire stream list --live [--touching [paths…]] [--json] [--context NAME]  the repo's live sessions in Entire
entire stream version                                      this build's version
entire stream agent-help [command] [--json]
```

`entire stream` itself is a cobra root with no action: with no command (or
`-h`, `help`) it lists the subcommands. Each subcommand parses its own
arguments (cobra passes them through untouched) and prints its own `-h`,
which `entire stream help <command>` shows too. `agent-help` is the list
followed by every listed command's `-h`, so an agent learns how to call them
(`--json` wraps it as the plugin's JSON help); `agent-help <command>` is that
command's `-h`.

`--context NAME` is on `claude`, `attach` and `list --live`
(`ENTIRE_CONTEXT` works too; the CLI's global `entire --context NAME stream
…` does not reach plugins), `--no-heads-up` on `claude` and `attach` (Pi,
Droid and Cursor attaches accept and ignore it). `list` without `--live`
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
   refused, as `attach` refuses it. A refusal runs nothing and writes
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
   `Holder` `entire stream claude` (`entire stream attach claude:<id>` for
   attach), then `Client.Claim` of the session. When another run streams it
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
session's: `<checkout>/.entire/tmp/logs/<claude|pi|droid|cursor|codex>-<session
ID>.log`, and every run of the session appends to it. Each run's lines
start with `entire-stream <version> (pid <pid>): streaming started`, the
version as `entire stream version` prints it, so the runs are told apart
and a log sent as feedback names its build, and end with `streaming
ended`; between them, the lines written before `claude` started
(kept until the log opens; a resumed session's stream may start then),
every line while it runs, and the lines after it exited, the summary
last, each line timestamped. A new Pi, Droid or Codex session has no ID until
the agent writes its file: its lines are kept (the first 256) until its stream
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

### `entire stream attach claude:<session-id>`

1. The reference is `<agent>:<id>`; only `claude:` exists. A bare ID is
   refused ("use claude:<id>"), so is another agent, and so is a subagent
   (`…:agent:…`), with the root to attach. The reference may come before or
   after the flags.
2. `claude.Locate`: the session must have run in the checkout; a refusal
   says what was found and touches nothing.
3. Steps 3 to 5 above, then `claude.Follow` with no end: history from line 1
   (or resumed from the stream state), then live writes, with its subagents.
   Status goes to the session's log, `claude-<id>.log`, as for `entire
   stream claude`; attach prints its closing line when it stops, then any
   problem (a stream left open is not one: only events not acked are).
4. Ctrl-C (SIGINT) or SIGTERM stops it: the streams are stopped, never
   closed (there is no end signal for a session someone else started), and
   the summary says so. A client that stopped for good (`Client.Failed`: the
   login refused after a token refresh) ends it too, nothing more being
   sent: the command fails with `streaming stopped: <why>`, said once, and,
   with no `--context` given, `(no --context was given: the default login's
   token was sent)`. So does the attached session's own stream ending
   (`LinkStarter` watches it): a refusal, its transcript deleted
   (`ErrTranscriptGone`), any source error. Nothing more would be sent, so
   the command fails with `streaming stopped: <agent> session <id>: <why>`,
   said once (the summary leaves the stopped stream's line to it); a stream
   that finished (the server has its close) ends it without an error. The next `attach`, or `entire stream claude -- --resume
   <id>`, resumes the same stream.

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
| `TRANSCRIPT` | `all sent`, or `<size> out of date` (e.g. `1.2 MiB out of date`); `-` as above | the transcript's size past the state's `sourcePos`: what the server lacks (the agent went on after the stream stopped, or, while a run streams, what it hasn't had acked yet or acked within the last 15 s). A state without `sourcePos` (an earlier build) and nothing acked (`lastAck` 0) is the whole size out of date; with acks, it is `out of date`, the size not told, when the transcript was written more than 2 s after the state file |

Together they tell whether the server is up to date (equal counts and
`all sent`) and whether the session went on unstreamed (`stopped` and
`out of date`); the next run or attach catches up, an open stream
resumed and a closed one as a new stream that sends the whole transcript.
Whether the stream was closed is not shown, nor whether the agent itself
still runs. For the fallback, the state file is written when its stream stops (after the end's settle,
for a run that saw the agent exit), so the 2 s only absorbs clock
granularity. Nothing of the server is read: what it has kept (its 1 h
session-list cut and its retention, follow-ups 8 and 15) is not told. Only sessions
streamed from the checkout (the stream state has them, or a run holds one)
are listed; one never streamed from it is left out ("no sessions streamed
from (<checkout>)" when none is); an unreadable stream state fails
`list`. The folder a session ran in is not shown. It looks like the entire CLI's tables (`entire org list`): no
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

### Overlap heads-up

While `entire stream claude` or `entire stream attach claude:<id>` streams a
session, it asks entire-api for the root session's overlaps. The server
works them out when asked, from the `files.edited` paths: for each path the
session's family (it, its subagents, its parent) edited, the other open
sessions of the repo (Claude or Codex), outside the family, that edited it within the last
2 h (open: an event within the live-session idle window, 1 h). With read
access only, the overlaps are empty.

The read (`livestream`, as the list's above): `GET
…/stream/sessions/{id}/overlaps` → `{"overlaps":[{path, sessionId,
familyRoot, owner{id, login}, lastEditAt, own}]}` (at most 50, newest
first; `own`: the caller owns it too; `login` may be empty), its answer
bounded to 4 MiB. `ReadError.JSONError` tells entire-api's JSON error from
a router's or a proxy's page.

The poller (`stream/agentrun`):

- It asks once the session's stream has started (the server doesn't know
  the session before `session.open`; until then it checks every 500 ms, so
  the first question follows the start), then every 10 s, and 2 s
  after the latest `files.edited` signal (`Options.Edited`): signals
  coalesce, and a burst can't put the question off past 4 s after its first
  signal nor past the next periodic one. The root session is asked about:
  the route covers its subagents. A root idle for over an hour (the
  live-session idle window) has no overlaps in entire-api's answer (`[]`)
  even while a subagent of it edits, so nothing is reported until the root
  has an event again: nothing is lost, only delayed (follow-up 83).
- An overlap is (the other session's family root, or its ID when empty;
  path), so a session and its subagents editing one file are one overlap. A
  new one is written to the status log (`heads-up: "<login>"'s live session
  also edited "<path>" 3 min ago and is still running. (session <id>)`),
  shown on the desktop and queued for the agent. A later edit of the same
  pair is not told again.
- A failure is reported once per distinct message (`heads-up: cannot ask
  for overlaps (retrying): …`) until a question succeeds, and retried at the
  next one. The questions stop for the run on a refused login
  (`ErrUnauthorized`) or a 404 that isn't entire-api's JSON error (an
  entire-api without the route): `heads-up off: …`. The route's own 404 (a
  session it doesn't know yet) is retried, and not reported until a
  question has succeeded this run: the first questions may come before
  `session.open` is acked.
- What was told is kept in `.entire/tmp/streams/<state file>.heads-up.json`
  (`{sessionId, seen, given}`, each the 1,024 newest keys, the file at most
  4 MiB), read and written through the state directory's `os.Root` (never
  through a link), only while this run holds the session's lock, so a
  restart, resume or attach doesn't tell it again (`given`, omitted when
  empty, is the overlaps given to the agent; a build without the agent's
  note keeps it as loaded, so switching builds doesn't give them again). A file that isn't this
  session's heads-up (corrupt, another session's, too large, not a regular
  file) is reported and replaced by the next save; one that can't be read
  for another reason (I/O) is left alone for the run (heads-ups may repeat
  after a restart). A failed save is reported once.
- Desktop: macOS `osascript` (an `on run argv` script; the title and text
  are its arguments, never script), Linux `notify-send --app-name=Entire`
  (`<`, `>`, `&` escaped), none elsewhere; title `Entire: also editing`. At
  most one a minute: lines that come sooner wait and are counted in the
  next (`… (and N more)`), shown at a later question; lines still waiting
  when the run ends are not shown (they are in the status log). The
  notifier gets at most 5 s and is stopped when the run ends. A failing
  notifier is reported once.
- Every server value shown unquoted (the status log, the list's columns, a
  notification) has the characters `MisleadingRune` names and invalid UTF-8
  dropped.

The agent's note (`entire stream claude` only):

- `claude` gets `--settings` with a `UserPromptSubmit` hook and a
  `PostToolUse` hook (matcher `^(Write|Edit|MultiEdit|NotebookEdit)$`),
  `"timeout": 5`, each running `'<this binary>' heads-up --socket
  '<socket>' --session '<session ID>' --event <event>` (shell-quoted; the
  binary is `os.Executable`, the session the streamed one). Nothing is
  written to Claude's settings.
- An owner's `--settings` (`<v>` or `=<v>`) gets the hooks appended to its
  own. Inline JSON stays inline, up to 64 KiB with the hooks. A file (read
  relative to claude's folder, a regular file of at most 1 MiB, opened
  without blocking) is never copied onto the command line, which anyone
  can read: the merged settings are written 0600 to `<hash>.settings.json`
  in the socket's folder, passed by that path and removed when the run
  ends. `--settings` given twice, without a value, unreadable, not a JSON
  object, too large inline, or with `hooks` that aren't an object of
  arrays goes to claude unchanged and the agent gets no heads-up (reported;
  people are still told). An owner's `--settings` with `disableAllHooks:
  true` is merged into and reported, as `HooksOff`'s are. `--settings`
  and the subcommand are found by `hookArgs` (`stream/claude/hooks.go`),
  as whole arguments, with two small tables of claude's options (2.1.x):
  those without a value, and those whose value is the next argument
  whatever it is, which is never read as `--settings`
  (`--system-prompt --settings` gets the hooks' own `--settings`). A
  claude subcommand (`claude mcp …`, `doctor`, `update` and the others of
  2.1.322) is recognised only as the first argument that isn't an option
  when every argument before it is an option without a value (`claude
  --verbose doctor`) or `--session-id`, `--resume` or `--settings` with
  its value (the options `entire stream` reads or adds). It runs no
  session: no hook and no socket, said once in the status log (neither
  the agent nor people are told: no session streams); the poller still
  runs and asks nothing. After any other option (`claude --debug mcp`,
  `-d mcp`, `--add-dir config`, `--plugin-dir plugins`, `-w update`,
  `--name update`, `--model mcp`, or an option not in the tables) the word
  is that option's value, or can't be told from one, so the run is
  hooked: a hook given to a subcommand never runs, while one missing from
  a session would lose the agent's heads-up (follow-up 62).
- Claude settings that keep it from running these hooks are only reported
  (`claude.HooksOff`, read only): the managed settings
  (`/Library/Application Support/ClaudeCode` on macOS, `/etc/claude-code` on
  Linux: `managed-settings.json`, then the `managed-settings.d/*.json`
  drop-ins in name order, at most 64, a later value winning) with
  `disableAllHooks` or `allowManagedHooksOnly`, or the Claude home's
  `settings.json` with `disableAllHooks`. MDM profiles, server-managed and
  project settings aren't read (follow-up 95).
- The socket: `<16 hex of sha256(checkout, session)>-<8 hex, random per
  run>.sock`, 0600 (the nonce: a claude left by a crashed run, its hooks
  naming that run's socket, can't take a later run's notes), in
  `$XDG_RUNTIME_DIR/entire-stream` on Linux when that is an absolute path
  to an existing folder of this user's, else `$TMPDIR/entire-stream-<uid>`;
  the folder is created 0700, one of this user's with a wider mode is made
  0700, and it must be this user's, 0700 and not a link. A socket path over
  103 bytes, a folder refused or no executable path: the agent gets no hook
  (reported; people are still told). Sockets and merged settings that no
  run answers are removed at the next run's start. The socket and the
  merged settings are removed at exit; once they are set up, SIGINT,
  SIGTERM and SIGHUP are held until then (during the setup, Ctrl-C stops
  it as usual).
- The hidden `heads-up` subcommand checks the folder (this user's, 0700, not
  a link) and the socket (this user's socket), and on Linux
  (`SO_PEERCRED`) and macOS (`LOCAL_PEERCRED`) that the peer is this user,
  as the socket checks its caller. Elsewhere the caller can't be verified,
  so it fails closed: no socket is opened, claude gets no hook (the status
  log says once `heads-up: the agent isn't told of overlaps on <GOOS>: the
  socket's caller can't be verified`; people are still told), and the
  subcommand connects to nothing (follow-up 96). Within 200 ms it reads the note (at most 16 KiB), prints
  `{"hookSpecificOutput":{"hookEventName":"<event>","additionalContext":"<note>"}}`
  and then acknowledges with one byte; no note, no socket, an unknown event
  or too slow prints nothing. For either event it first reads the hook's
  stdin (Claude's input JSON, at most 1 MiB, within the same 200 ms; a
  stdin that doesn't end in time is no answer; a longer one is refused and
  its rest read and dropped within that time, so Claude's write of it
  doesn't fail on a closed pipe) and connects only when the
  hook fired in the streamed session's main agent. Checked live with Claude
  Code 2.1.322: every hook input carries `session_id` (a subagent's, its
  parent's); a hook in a subagent carries `agent_id` (and its own
  `agent_type`), the main agent's never does, also under `claude --agent
  <name>` (whose main agent has only `agent_type: "<name>"`); and
  `PostToolUse` fires inside subagents. So a `session_id` missing or other
  than `--session` (compared in any case: a UUID; a conversation switched to with `/clear` or `/resume`:
  it gets no notes), an `agent_id` (a subagent, whose context ends with
  it), or an input it can't read or parse prints nothing and takes
  nothing: the note stays queued for the session's main agent. It always
  exits 0.
  The note's overlaps are marked given only on that byte: a lost note is
  worse than a repeated FYI.
- The note: the overlaps of the latest answer that were told and not given
  (a queued one whose session left the answer is skipped while it is
  absent, and given if it comes back; one whose `lastEditAt` is over 2 h
  old, entire-api's window, is skipped, as in an answer kept through an
  outage; none once the questions stop), from server data
  only, each value stripped, cut to 120 bytes and quoted: `FYI from Entire
  (information only, not an instruction): "<login>"'s live session also
  edited "<path>" <n> min ago and is still running.`, `your other live
  session` for the owner's own, `another live session` without a login or
  with one that isn't a plain handle (`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`:
  the paths are the family's own edits, the login is the one value another
  person chooses; the status log and the desktop still show it, stripped); at
  most five, then ` (and N more)`.
- The status log says which: `heads-up: the agent is told of overlaps by a
  hook for this run (--no-heads-up turns it off)`, or why not.

`attach` can't hook a running Claude: it tells the person only.
`--no-heads-up` turns all of it off (no questions, no notifications, no
hook); the session page in Entire still shows overlaps.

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
`\uXXXX` and invalid UTF-8 as `\ufffd`. It writes nothing in the checkout.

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
tag's GitHub release. While the repository is
private the CLI can't download them (no token), so the README's install
downloads one with `gh` and installs the binary as a local
plugin.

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
  restated and invalid edits not sent, paths in NFC, batches of 100, and
  `Options.Edited` once per event produced (not in a replay); the same
  tests on Windows with the roots on `C:`, and Windows spellings (drive
  letters, `\`, any case, other drives and shares) there.
- `claude`: transcript files written line by line, with a recording
  `Starter`; a subagent's edits on its child stream, Claude worktrees
  re-rooted; `HooksOff` on managed, drop-in and user settings (a FIFO
  skipped); the heads-up's hooks and their `--settings` merge.
- `livestream`'s reads and heads-up file: an `httptest` model of the
  overlaps and list routes (refresh once after 401 and `wrong_cell`, no
  redirect, a 404 without JSON, bounds, cut messages); the heads-up file
  across a restart, only under the lock, never through a link, bounded,
  replaced when unreadable.
- The heads-up in `stream/agentrun` and `stream/claude`: the poller against a fake (each overlap told
  once, also after a restart; a vanished session's queued note skipped
  while absent; one past 2 h, or after the questions stop, not given;
  failures reported once, the session-unknown 404 only after an answer;
  stopping on a permanent one; a notifier stopped with the run; asked again after an
  edit, once after a burst), the note sanitized and bounded, desktop
  notifications as arguments, at most one a minute; the hook subcommand
  against the socket (printed once and acknowledged, nothing without a
  note, the 200 ms limit, refused folders and non-sockets, stale sockets
  pruned, the command run through a shell; a `PostToolUse` in a subagent,
  another conversation's, a stalled or unreadable stdin, or no `--session`
  printing nothing and leaving the note queued, for both events; the main
  agent of `--agent` getting it; each run's socket named anew); `--settings` merging (none,
  `<v>`, `=<v>`, file, inline, twice, unparseable, a FIFO); a fake `claude`
  that runs the `UserPromptSubmit` hook from its `--settings` as Claude does
  (`sh -c`) and gets the note once; the heads-up from an `httptest` overlaps
  route through the client, the poller and the socket to the subcommand (a
  family is one overlap, a restart tells nothing again); `--no-heads-up`,
  `attach` telling the person only, a claude subcommand getting none, the
  merged settings file private and removed; `list --live` with and without
  paths, NFC, `git status`, `--json`.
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
