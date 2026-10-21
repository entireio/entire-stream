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
  is copied, not imported; there is no common "utils" package.

## Layers

```text
            ┌────────────────────────────────────────────────────────────┐
command     │ streamcmd     flags, `entire stream claude`, wiring        │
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
| Command | `internal/streamcmd` | everything below | any layer's internals |
| Agent | `internal/claude` | `sessionsource`, `cli/transcript` (adapter constructor only), `claudehooks`, `localfs`, `fsnotify`; `net/http` only for the loopback hook receiver | remote HTTP, seq/ack, event shapes |
| Credentials | `internal/entireapi` | stdlib (`os/exec`) | everything else |
| Transcript | `internal/sessionsource` | `livestream`, `cli/transcript` (`Record`) | which agent, hooks, file watching, HTTP |
| Protocol | `internal/livestream` | stdlib | agents, transcripts, the CLI library, the `entire` binary |

### Protocol: `livestream`

**Does:** speaks entire-api's live-session ingest for any number of streams on
one HTTP/2 connection.

**Interface:** `NewClient(Config)` (`Credentials`, `StatePath`, `Report`, and
for tests `HTTPClient`, `FlushDelay`, `MinBackoff`, `MaxBackoff`),
`Client.Err()` (the state lock failed: `ErrStateLocked`), `Client.Open(ctx,
sessionID, Source)`, `Client.Close()`, `Stream.Flush(ctx)`, `Stream.Stop()`,
`Stream.Done()`, `Stream.Status()`. It consumes a `Source` (`ResetTo`, `Next`, `Ready`, `Format`;
an error matching `ErrSourceChanged` starts a new stream) and `Credentials`
(`Token`, `Target`, `RefreshToken`, `RefreshTarget`).

**Hides:**

- Numbering events (`seq`), the send buffer and its flush triggers, splitting
  into POSTs within the server's limits, one POST in flight per stream.
- Every server response: acks, retries with backoff, token refresh on 401,
  re-routing on `wrong_cell`, resending from a lower ack by seeking the source,
  terminal refusals.
- The thin stream state on disk (`.entire/tmp/streaming.json`), its lock,
  resuming after a restart, and deciding when a new stream is needed.

**Promises:** the server ends up with the source's events exactly once, in
order, or the stream stops with a visible reason.

### Transcript: `sessionsource`

**Does:** turns one agent transcript into a deterministic event sequence: event
N is always the same content for the same transcript.

**Interface:** `NewStarter(client, Options)`, `Starter.Start(ctx, Transcript)` returning a
`Session` (`Changed`, `Ended`, `Flush`, `Stop`). `Transcript` is `{SessionID,
Agent, CWD, NewAdapter, Open, Parent}`. It implements `livestream.Source` internally and
opens the stream itself, so agent layers never see the protocol.

**Hides:**

- Reading complete lines incrementally, feeding the CLI adapter, and the event
  rule (`session.open`, one `records` event per producing line,
  `session.close`).
- `ResetTo(n)`: rereading from line 1 with a fresh adapter, because adapter keys
  are only stable from line 1.
- Deterministic size caps, transcript shrink detection, the format version.
- Later: redaction of each line before the adapter sees it.

**Promises:** the records it emits fold, with the CLI's `Folder`, to exactly what
`transcript.Convert` produces for the same transcript.

### Agent: `claude`

**Does:** knows where Claude keeps transcripts and when they change.

**Interface:** `Run(ctx, Config, Starter)`, where `Starter` is its own
one-method interface (`Start(ctx, Transcript) (Session, error)`) that
`*sessionsource.Starter` satisfies, so the package is tested with a fake.
`Config` holds `Repo`, `ClaudeHome`, `Ready` (receives the `ENTIRE_STREAM`
value, whose path is `HookPath`, `/live-hook`), `HookState`, `Active`,
`Report` and `FinalFlush` (the bound for flushing ended sessions when `Run`'s
context ends). `HandleHook` is the `entire stream hook` callback that sends
to it.

**Hides:** the hook receiver and opt-in token, native file notifications, safe
transcript paths, subagent discovery, debouncing and the end settle, and which
CLI adapter to build (`transcript.NewClaudeAdapter`). It also keeps its own
small state across restarts (`Config.HookState`): the receiver's port and
token, so Claude processes started with an earlier observer's
`ENTIRE_STREAM` keep delivering hooks, and the opted-in sessions not ended
yet, which are streamed again at once after a restart. `Config.Active`
tells a caller that launched Claude when its sessions' `SessionEnd`
arrived. It maps all of it onto
`Start`, `Changed`, `Ended` and `Stop`. Its only HTTP is loopback: the
receiver, and the hook command's post to it.

**Promises:** only opted-in sessions of this checkout are started; a session is
ended only when the agent ends it.

### Credentials and routing: `entireapi`

**Does:** gets a bearer token and the repo's ID and cell URL from the `entire`
CLI.

**Interface:** `New(entireBin, context, repoDir, opts...)` (`WithAPIURL`,
`WithRepoID` for a local entire-api, `WithTimeout`) with `Token`, `Target`,
`RefreshToken`, `RefreshTarget` (satisfies `livestream.Credentials` without
importing it); `ErrNotLoggedIn`, `ErrRepoNotOnboarded`.

**Hides:** running `entire auth token` and `entire repo view --json`, caching,
and turning their failures into clear errors.

### Command: `streamcmd`

**Does:** parses flags, builds the layers and connects them; runs the agent
(`entire stream claude`) opted in. No logic of its own beyond wiring and
printing status: hook consent, keeping `.entire/tmp/` out of git, running
`claude` in the same terminal with its exit code, the bounded wait for its
`SessionEnd`, and routing `entire stream hook` to the right receiver by the
`ENTIRE_STREAM` path (`/live-hook` here, `/hook` for the ACP observer).

## Where future additions go

| Addition | Where | What changes elsewhere |
| --- | --- | --- |
| A new agent that writes a JSONL transcript the CLI has an adapter for (Cursor, Droid) | A new agent package next to `claude`: its paths, its triggers, its adapter constructor | Nothing; `streamcmd` wires it |
| A new agent whose transcript the CLI can't adapt yet (Codex, Pi, OpenCode) | First an adapter in the CLI's `transcript` package, then an agent package | Nothing here beyond the agent package |
| An agent driven over ACP | An agent package whose trigger is the ACP connection instead of file watching | Nothing; it calls the same `Changed` / `Ended` |
| Redaction | `sessionsource`, on each complete line before `Feed` | Format version bump (streams restart once) |
| Turn and subagent lifecycle (`turn.start`, `turn.end`, `subagent.spawned`) | Markers from the CLI adapter, turned into events in `sessionsource` | Format version bump; agent packages unchanged |
| New event kinds in general | Produced in `sessionsource`, sent unchanged by `livestream` | `livestream` only if the kind needs special handling (it shouldn't) |
| Heartbeat | `livestream` (outside the seq space) | Needs the server's empty-batch support first |
| Remote control (v2 commands: prompt, cancel, permissions) | A downstream path in `livestream` delivering commands to the agent layer through a new small interface | Agent packages that can drive their agent implement it; observe-only ones don't |
| Another transport (WebSocket) | Inside `livestream` | Nothing above it |
| Another backend or a local debug sink | A second implementation behind the same `Client` shape | Nothing above it |

If an addition seems to need a layer to import a sibling or something above it,
the interface is missing something: change the interface, not the direction.
