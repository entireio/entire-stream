# Live stream architecture

How the live stream to entire-api is layered, what each layer does and hides,
and where future additions go. The behaviour itself is specified in
[the Claude live stream spec](specs/claude-live-stream.md).

## Principles

- **Deep modules.** Each layer does a lot behind a small interface. Callers
  never need to know how it works, only what it promises.
- **Dependencies point down only.** No layer imports a layer beside it or above
  it. A dependency test enforces the import table below.
- **Agent-specific code is as small as possible.** An agent layer answers
  *where* a transcript is and *when* it changed, and picks the CLI adapter.
  Nothing else.
- **The transcript is the source of truth.** Every event can be rebuilt from the
  agent's transcript, so the protocol layer keeps only a thin state
  (`streamId`, `lastSeq`, `lastAck`) and its buffer is a cache.
- **No shared helpers across layers.** Code a layer needs from the ACP prototype
  is copied, not imported; there is no common "utils" package. The one
  exception is `internal/localfs`, a few rooted, no-symlink file helpers with no
  behaviour of either side.
- **The final implementation and the prototype are separate.** The live stream
  (these layers, `cmd/entire-live`, `tools/live-stream-replay`) never imports the
  ACP prototype, and the prototype never imports it, directly or transitively.
  Each has its own command: `entire live` here, `entire stream` there.

## Layers

```text
            ┌────────────────────────────────────────────────────────────┐
command     │ livecmd       flags, `entire live claude`, wiring          │
            └───────┬───────────────┬────────────────────────┬───────────┘
                    │               │                        │
            ┌───────▼──────┐        │                ┌───────▼───────┐
agent       │ claude       │        │                │ entireapi     │  credentials
            │ (codex, …)   │        │                │ token, target │  & routing
            └───────┬──────┘        │                └───────┬───────┘
                    │ Transcript    │                        │ satisfies
            ┌───────▼───────────────▼───┐                    │ Credentials
transcript  │ sessionsource             │                    │
            └───────┬───────────────────┘                    │
                    │ Source                                 │
            ┌───────▼────────────────────────────────────────▼───────┐
protocol    │ livestream                                             │ ──▶ entire-api
            └────────────────────────────────────────────────────────┘
```

| Layer | Package | Imports | Must not know |
| --- | --- | --- | --- |
| Command | `internal/livecmd` (binary `cmd/entire-live`) | everything below, `localfs` | any layer's internals |
| Agent | `internal/claude` | `sessionsource`, `cli/transcript` (adapter constructor only), `localfs`, `fsnotify`; `net/http` only for the loopback hook receiver | remote HTTP, seq/ack, event shapes |
| Credentials | `internal/entireapi` | stdlib (`os/exec`) | everything else |
| Transcript | `internal/sessionsource` | `livestream`, `cli/transcript` (`Record`) | which agent, hooks, file watching, HTTP |
| Protocol | `internal/livestream` | stdlib | agents, transcripts, the CLI library, the `entire` binary |
| Shared | `internal/localfs` | stdlib | everything: rooted file helpers only, used by both the live stream and the ACP prototype |

`internal/archtest` checks each row, and the separation from the ACP prototype
(`internal/streamobserver`, `internal/acpdebug`, `internal/acpchat`,
`internal/acpclient`, `internal/stream`, `internal/streamcmd`,
`internal/claudehooks` and their commands): no package of the live stream
depends on one of them, directly, transitively or in its tests, and none of
them depends on the live stream. Every package of the module must be listed
as final, prototype or shared, so a new one is placed on purpose.

### Protocol: `livestream`

**Does:** speaks entire-api's live-session ingest for any number of streams on
one HTTP/2 connection.

**Interface:** `NewClient(Config)` (`Credentials`, `StatePath`, `Report`, and
for tests `HTTPClient`, `FlushDelay`, `MinBackoff`, `MaxBackoff`),
`Client.Err()` (the state lock failed: `ErrStateLocked`, or a symbolic link
where the state goes), `Client.Open(ctx, sessionID, Source)`,
`Client.Close()`, `Stream.Flush(ctx)` (once the stream ended, why),
`Stream.Stop()`, `Stream.Done()`. It consumes a `Source` (`ResetTo`, `Next`, `Ready`, `Format`;
an error matching `ErrSourceChanged` starts a new stream) and `Credentials`
(`Token`, `Target`, `RefreshToken`, `RefreshTarget`).

**Hides:**

- Numbering events (`seq`), the send buffer and its flush triggers, splitting
  into POSTs within the server's limits, one POST in flight per stream.
- Every server response: acks, retries with backoff, token refresh on 401,
  re-routing on `wrong_cell`, resending from a lower ack by seeking the source,
  terminal refusals.
- The thin stream state on disk (`.entire/tmp/streaming.json`), its lock
  (neither ever used through a symbolic link), resuming after a restart, and
  deciding when a new stream is needed (also when the server holds an
  earlier run's `session.close` whose ack was lost).

**Promises:** the server ends up with the source's events exactly once, in
order, or the stream stops with a visible reason.

### Transcript: `sessionsource`

**Does:** turns one agent transcript into a deterministic event sequence: event
N is always the same content for the same transcript.

**Interface:** `NewStarter(client, Options)`, `Starter.Start(ctx, Transcript)` returning a
`Session` (`Changed`, `Ended`, `Flush`, `Stop`). `Transcript` is `{SessionID,
Agent, CWD, NewAdapter, Open, ParentSessionID, Subagents}`, where the optional
`Subagents` (`SubagentNaming`: `ChildSessionID(agentID)`, `Describe(toolName,
input)`) is the agent-specific part of `subagent.spawned`. It implements `livestream.Source` internally and
opens the stream itself, so agent layers never see the protocol.

**Hides:**

- Reading complete lines incrementally, feeding the CLI adapter, and the event
  rule (`session.open`, one `records` event per producing line, then one
  `subagent.spawned` per subagent launch in that line's records,
  `session.close`).
- Finding launches generically (a tool result with `agent.id`, never a tool
  name or input field), remembering launching calls' descriptions (bounded),
  and sending each launch once.
- `ResetTo(n)`: rereading from line 1 with a fresh adapter, because adapter keys
  are only stable from line 1, and resuming inside a line's events.
- Deterministic size caps, transcript shrink detection, the format version.
- Later: redaction of each line before the adapter sees it.

**Promises:** the records it emits fold, with the CLI's `Folder`, to exactly what
`transcript.Convert` produces for the same transcript.

### Agent: `claude`

**Does:** knows where Claude keeps transcripts and when they change.

**Interface:** `Run(ctx, Config, Starter)`, where `Starter` is its own
one-method interface (`Start(ctx, Transcript) (Session, error)`) that
`*sessionsource.Starter` satisfies, so the package is tested with a fake.
`Config` holds `Repo`, `ClaudeHome`, `Ready` (receives the `ENTIRE_LIVE`
value, `claude.Env`, whose path is `HookPath`, `/live-hook`), `HookState`, `Active`,
`Report` and `FinalFlush` (the bound for flushing ended sessions when `Run`'s
context ends). `HandleHook` is the `entire live hook` callback that sends
to it. The hook installer is here too, because where Claude's hooks go is
Claude-specific: `ResolveCheckout(ctx, cwd)` returns a `Checkout` with
`HooksInstalled`, `ChangeHooks(ctx, install)` (one `HookCommand`, `entire
live hook`, per hook event in `.claude/settings.local.json`) and
`EnsureExcluded` (git's local `info/exclude`).

**Hides:** the hook receiver and opt-in token, native file notifications, safe
transcript paths, subagent discovery, debouncing and the end settle, which
CLI adapter to build (`transcript.NewClaudeAdapter`), and how a root's
subagents are named (`<parent>:agent:<agentId>`, the child stream's ID) and
described (`Agent` input's `subagent_type` and `description`). It also keeps its own
small state across restarts (`Config.HookState`): the receiver's port and
token, so Claude processes started with an earlier observer's
`ENTIRE_LIVE` keep delivering hooks, and the opted-in sessions whose stream
isn't closed yet (with the directory each was launched in), which are streamed again at once after a restart (those
Claude ended are ended again at once, so their `session.close` is sent). `Config.Active`
tells a caller that launched Claude when its sessions' `SessionEnd`
arrived. It maps all of it onto
`Start`, `Changed`, `Ended` and `Stop`. Its only HTTP is loopback: the
receiver, and the hook command's post to it.

**Promises:** only opted-in sessions of this checkout (launched in its root or
any directory inside it; each launch directory has its own Claude project
store, at most 32 watched at once) are started; a session is
ended only when the agent ends it. The installer changes only its own exact
command: the ACP prototype's installer may keep its hooks (`entire stream
hook`) in the same file, and each keeps the other's entries (they share the
lock file's name, so they never write it at once).

### Credentials and routing: `entireapi`

**Does:** gets a bearer token and the repo's ID and cell URL from the `entire`
CLI.

**Interface:** `New(entireBin, context, repoDir, opts...)` (`WithAPIURL`,
`WithRepoID` for a local entire-api) with `Token`, `Target`,
`RefreshToken`, `RefreshTarget` (satisfies `livestream.Credentials` without
importing it); `ErrNotLoggedIn`, `ErrRepoNotOnboarded`.

**Hides:** running `entire auth token` and `entire repo view --json`, caching,
and turning their failures into clear errors.

### Command: `livecmd`

**Does:** parses flags, builds the layers and connects them; runs the agent
(`entire live claude`) opted in. No logic of its own beyond wiring and
printing status: hook consent (`--install-hooks`, or the first-use prompt on
a terminal), `entire live hooks install|uninstall`, keeping `.entire/tmp/` out
of git, running `claude` in the same terminal with its exit code, the bounded
wait for its `SessionEnd`, the status log while claude runs, the summary, and
`entire live hook` (to `claude.HandleHook`, reading only `ENTIRE_LIVE`,
never the ACP observer's `ENTIRE_STREAM`, and only for a value whose path is
`claude.HookPath`). It refuses a symbolic link at `.entire` or
`.entire/tmp`, and writes the status log without following one. `cmd/entire-live` is its `main`: it detects a terminal and exits
with claude's exit code.

## Where future additions go

| Addition | Where | What changes elsewhere |
| --- | --- | --- |
| A new agent that writes a JSONL transcript the CLI has an adapter for (Cursor, Droid) | A new agent package next to `claude`: its paths, its triggers, its adapter constructor | Nothing; `livecmd` wires it |
| A new agent whose transcript the CLI can't adapt yet (Codex, Pi, OpenCode) | First an adapter in the CLI's `transcript` package, then an agent package | Nothing here beyond the agent package |
| An agent driven over ACP | An agent package whose trigger is the ACP connection instead of file watching | Nothing; it calls the same `Changed` / `Ended` |
| Redaction | `sessionsource`, on each complete line before `Feed` | Format version bump (streams restart once) |
| Turn lifecycle (`turn.start`, `turn.end`) | Markers from the CLI adapter, turned into events in `sessionsource` | Format version bump; agent packages unchanged |
| `subagent.spawned` for another agent | Its agent package sets `Transcript.Subagents`; its CLI adapter sets `result.agent.id` | Nothing in `sessionsource` |
| New event kinds in general | Produced in `sessionsource`, sent unchanged by `livestream` | `livestream` only if the kind needs special handling (it shouldn't) |
| Heartbeat | `livestream` (outside the seq space) | Needs the server's empty-batch support first |
| Remote control (v2 commands: prompt, cancel, permissions) | A downstream path in `livestream` delivering commands to the agent layer through a new small interface | Agent packages that can drive their agent implement it; observe-only ones don't |
| Another transport (WebSocket) | Inside `livestream` | Nothing above it |
| Another backend or a local debug sink | A second implementation behind the same `Client` shape | Nothing above it |

If an addition seems to need a layer to import a sibling or something above it,
the interface is missing something: change the interface, not the direction.
