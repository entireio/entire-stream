# entire-stream

Tooling for streaming live agent sessions in Entire: Claude Code sessions to
entire-api's live sessions (first section), and the earlier prototype over the
[Agent Client Protocol](https://agentclientprotocol.com) (ACP, the other sections).

## Stream Claude sessions to Entire (live, read-only)

`entire live` streams this checkout's Claude Code sessions, and their
subagents (as linked child sessions), to entire-api, so entire.io shows them
live. The content is Claude's own transcript, converted with the CLI's
transcript library, so the live view folds like the checkpoint. Nothing can
prompt or control Claude, and nothing is written to Claude's settings or
files: no hooks. It is the final implementation, with its own command
(`entire live`, the `entire-live` binary from `cmd/entire-live`); it shares
nothing with the ACP prototype below (`entire stream`).

```text
entire live claude [--context NAME] [-- claude-args…]   start a Claude session and stream it
entire live attach claude:<session-id> [--context NAME]  stream a session that is already open
entire live list                                         recent sessions of this checkout, as claude:<id>
entire live agent-help [--json]
```

Prerequisites:

- `entire login` (or `entire login --context NAME`), and the checkout's repo
  onboarded to Entire: `entire repo view --json` shows its `repoId` and
  `apiUrl`. Only a GitHub `origin` remote resolves. (`list` needs neither.)
- The plugin, built from this repository:

  ```sh
  go build -o ./bin/entire-live ./cmd/entire-live && entire plugin install ./bin/entire-live
  ```

  To try a build without replacing the installed one, set `ENTIRE_PLUGIN_DIR`
  to a scratch directory before installing and keep it set while running it.

In the checkout (its root or any folder inside it; Claude runs there):

```sh
entire live claude                          # a new session; then use Claude as usual
entire live claude -- --resume <session>    # everything after -- goes to claude
entire live claude -- --continue            # the newest session of this folder
entire live list                            # claude:<id>, folder, last write, size, stream
entire live attach claude:<session>         # a Claude started without entire live; Ctrl-C stops
```

`entire live claude` checks the login and the repo, runs `claude` and exits
with its exit code. Ctrl-C goes to Claude. The session's ID must be known
before Claude starts, so it comes from Claude's arguments: none given adds
`--session-id <new uuid>`; `--session-id <uuid>` and `--resume <id>` (`-r`)
are used as given; `--continue` (`-c`) becomes `--resume <the newest session
of that folder>`. The picker (`--resume` without an ID) and `--fork-session`
without `--session-id` are refused.

`entire live attach claude:<id>` streams a session that is already running
(or ran) in this checkout: its history, then what it writes, until Ctrl-C.
A bare ID, a subagent's ID and another checkout's session are refused.

The only flag is `--context NAME` (the `entire` login context), on `claude`
and `attach`; `ENTIRE_CONTEXT=NAME entire live …` works too (the dispatcher
forwards `ENTIRE_*`), but the CLI's global form `entire --context NAME live …`
does not: the CLI rejects `live` as an unknown command. Everything else comes
from the environment:

- The checkout is the git root of the current folder; Claude runs in the
  current folder.
- `claude` and `entire` are run from `PATH`.
- Claude's home is `$CLAUDE_CONFIG_DIR`, else `~/.claude`. Entire's
  dispatcher filters `CLAUDE_CONFIG_DIR` out of a plugin's environment unless
  `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it; either way the launched
  `claude` and the observer see the same value.
- Local development: `ENTIRE_LIVE_API=URL` (an entire-api base URL) and
  `ENTIRE_LIVE_REPO_ID=ULID` replace the resolved target (with both, `entire
  repo view` isn't run). The live link is the API's event stream URL.

```sh
ENTIRE_LIVE_API=http://localhost:8082 ENTIRE_LIVE_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire live claude --context localhost:8180
```

There, `go run ./tools/live-stream-replay --context localhost:8180 --api
http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --check --session <id> --transcript ~/.claude/projects/<the directory Claude
ran in, each non-alphanumeric character as ->/<id>.jsonl` prints `MATCH` when the server's
snapshot matches the transcript (add `--expect-open` for an attached session,
which stays open).

Status never lands in Claude's terminal UI. `entire live claude`'s stderr
shows the target and the log path before `claude` starts, and after it exits
a summary per session (`session <id>: closed, N events acked`, or open, plus
anything that stopped streaming). While it runs, status (each session's live
link, retries, refusals) goes to `.entire/tmp/stream.log`. `attach` prints
status to stderr.

Only Claude exiting under `entire live claude` closes a stream. Stopping
otherwise (Ctrl-C on `attach`, a crash) leaves it open, and the next `entire
live claude -- --resume <id>` or `attach` resumes it from the last acked event,
with nothing lost or duplicated. Network and server failures are retried.
Resuming a closed session starts a new stream that sends the whole transcript.

Files, in `.entire/tmp/` (kept out of git: `/.entire/tmp/` is added to
`.git/info/exclude` unless the CLI's `.entire/.gitignore` ignores it already):
`streaming.json` and its `.lock` (each session's stream ID and acked events;
one `entire live claude` or `attach` per checkout at a time), `stream.log` and
`stream.log.1`. A symbolic link at `.entire`, `.entire/tmp` or one of these
files is refused.

Limits:

- **Content is not redacted yet**: use it only in local or trusted environments.
- `/clear`, or `/resume` of another conversation inside a running Claude,
  switches to a new session ID that isn't followed; the first session's
  stream goes quiet. `entire live list` shows the new ID at the top, to
  `attach` it.
- An attached session never gets `session.close` (there is no end signal): it
  stays open until the next run or the server's retention.
- The `--resume` picker and `--fork-session` without `--session-id` are
  refused.
- One `entire live claude` or `attach` per checkout at a time (the stream
  state's lock).
- No turn or subagent cards (lifecycle events); subagents are child sessions.
- Repo resolution needs a GitHub `origin` remote (or `ENTIRE_LIVE_API` and
  `ENTIRE_LIVE_REPO_ID`).
- Open sessions idle for 1 h drop off the session list (no heartbeat yet);
  they stay reachable by ID.
- The server caps a session at 32 MiB: past it that stream stops
  (`session_too_large`), and the checkpoint keeps the full record.
- No images.

Details: [the spec](docs/specs/claude-live-stream.md),
[the architecture](docs/live-stream-architecture.md) and
[the follow-ups](docs/live-stream-followups.md).

## Observe ordinary Claude Code sessions (read-only)

This and the following sections are the **ACP prototype** (`entire stream`,
`acp-debug-server`, `acp-chat`); the live stream above is `entire live`.

`entire stream` is an **external command built in this repository**, not a
built-in CLI feature. An ordinary Entire CLI dispatches it to `entire-stream`.
No CLI patch or `entire enable` is required.

Build and install the plugin once:

```sh
go build -o ./bin/entire-stream ./cmd/entire-stream
entire plugin install ./bin/entire-stream
```

Alternatively, put the executable on PATH as `entire-stream`. The `entire` CLI
must also be available to Claude's hook subprocesses.

1. Here, run `go run ./cmd/acp-debug-server --compact`.
2. In the checkout to observe, run `entire stream`. On first use, accept the
   offer to install local observer hooks (or pass `--install-hooks`).
3. In another terminal at that checkout's root, copy the printed
   `export ENTIRE_STREAM='…'`, then start `claude` normally.
4. Open <http://127.0.0.1:8787/debug/view>.

Hooks are merged into **`.claude/settings.local.json`**. Existing settings,
permissions and checkpoint hooks are preserved; shared `.claude/settings.json`
is untouched. When needed, a rule in git's local `info/exclude` keeps the local
file uncommitted—no `.gitignore` change. Tracked local settings and symlinked
config paths are refused.

You can manage the hooks separately:

```sh
entire stream hooks install
entire stream hooks uninstall
```

Without `ENTIRE_STREAM`, the installed callbacks do nothing. Installation alone
does not start sharing. See [the observer design](docs/observer.md) for details.

Sessions show text, thinking, tool calls and results as Claude writes its
transcript. Hooks discover sessions; native filesystem notifications wake the
reader on macOS, Linux and Windows. Brief, bounded retries handle partial writes,
then the reader sleeps—no recurring polling of idle sessions or per-tool hooks.
Subagents appear as linked, read-only conversations, including background agents
that continue after the parent stops. Root opt-in includes its child transcripts.
After upgrading, run `entire stream hooks install` to add the subagent lifecycle
hooks without replacing existing user hooks.
These sessions are marked read-only: the composer is hidden and
control requests are refused. Claude stays in your terminal, with unchanged
permissions. Only processes inheriting the opt-in variable are observed.

**Local prototype:** transcript content is unredacted and the debug server has
no authentication. Run it only while needed. Start Claude from the checkout root.
For a custom Claude home, pass `entire stream --claude-config-dir /path/to/home`;
Entire filters `CLAUDE_CONFIG_DIR` unless you explicitly forward it with
`ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR`. No token totals, guaranteed token-level
deltas, or reconnect recovery yet. A failed
POST stops the observer rather than risk silently duplicating output. After a
server restart, restart the observer and Claude with its new opt-in value.

Synthetic end-to-end test (no Claude/API calls):

```sh
go build -o ./bin/acp-debug-server ./cmd/acp-debug-server
go build -o ./bin/entire-stream ./cmd/entire-stream
python3 scripts/observer-smoke.py --entire "$(command -v entire)" \
  --plugin ./bin/entire-stream --debug-server ./bin/acp-debug-server
```

## Stream a Pi session (read-only)

The same observer streams [Pi](https://github.com/badlogic/pi-mono) sessions.
`entire stream hooks install` (or the first-use offer, or `--install-hooks`)
also writes a small Pi extension to `.pi/extensions/entire-stream/index.ts`,
kept out of git by a local `info/exclude` rule. The extension is
best-effort: if it can't be written, install warns and the Claude hooks
still work; it never overwrites an `index.ts` there that isn't
entire-stream's. A checkout whose Claude hooks are installed isn't asked
again; if the extension is missing or outdated, the observer prints a note
to run `entire stream hooks install`.

```sh
# terminal 1, in this repository
go build -o ./bin/acp-debug-server ./cmd/acp-debug-server
go build -o ./bin/entire-stream ./cmd/entire-stream
./bin/acp-debug-server --compact --addr 127.0.0.1:8790

# terminal 2, at the root of the checkout to observe
<entire-stream>/bin/entire-stream --server http://127.0.0.1:8790/acp --install-hooks

# terminal 3, same checkout root
export ENTIRE_STREAM='…'   # the line terminal 2 printed
pi
```

Open <http://127.0.0.1:8790/debug/view>; the session appears as
"Pi (extension)". (Any free loopback port works; 8787 is the default.)

The extension tells the observer when a session or turn starts and ends,
sends live previews of the answer, thinking and tool output, reports `/tree`
moves, and sends the messages of a subagent that has no session file. The
content itself comes from Pi's session file under
`~/.pi/agent/sessions/--<cwd>--/`. Previews are shown live only and are
replaced by the message once Pi writes it, so a replay never shows them. A
`/tree` move hides the messages that left the active branch and shows them
again when you move back; `/fork` starts a new session. Pi subagents (for
example Pi's `examples/extensions/subagent`) are streamed as their own
read-only sessions, linked to the parent's `subagent` tool-call card, and end
completed, failed or cancelled. A call that runs several (parallel or chain)
lists every child on its card with its own state; the card's state is the
first child that ended other than completed, else running while any runs,
else completed. The card shows the call's token totals (summed over its
children) and its agent names (`parallel: 2 tasks`, `chain: 3 steps`). A
subagent whose last messages didn't arrive is marked incomplete, and so is a
session whose events couldn't all be sent when Pi exited. A closed session
that starts again (`/reload`, a resume) is shown live again and continues
where it stopped.

Pi is optional: if its sessions can't be watched at startup, the observer
reports `Pi not observed: <err>` and streams Claude only. Hook events the
observer refuses (a stale token, another directory, a browser page) are
reported once.

Flags: `--pi-agent-dir DIR` selects Pi's agent directory (default
`$PI_CODING_AGENT_DIR`, then `~/.pi/agent`); `--pi-session-dir DIR` names
Pi's custom session directory, if Pi is configured with one. Both expand a
leading `~`.

The extension does nothing without `ENTIRE_STREAM`, and sends only to a
loopback `http://` address with the observer's long token (32+ characters),
never elsewhere, bypassing the `HTTP_PROXY` Pi applies to `fetch`. It never
blocks Pi: requests have short timeouts and errors are ignored; only a
session's shutdown (exit, `/new`, `/resume`, `/fork`, `/reload`) waits, at
most about 1 s. `entire stream hooks uninstall` removes the extension file
only when it starts with the extension's own header line, leaving the
`.pi/` folders, other extensions and the ignore rule.

Limits:

- Without `--pi-agent-dir`, `$PI_CODING_AGENT_DIR` or `--pi-session-dir`, Pi
  is observed only if `~/.pi/agent` exists when the observer starts: start
  Pi once before `entire stream`.
- The observer follows at most 64 open sessions (Claude and Pi, subagents
  included); closed ones free their slot.
- A session-file line over 4 MiB (for example a message with several large
  images) is skipped and the session marked incomplete.
- Start `pi` from the checkout root: Pi loads project extensions only from
  `<cwd>/.pi/extensions`.
- Pi subagents are streamed when their `pi` process starts inside the
  checkout (they inherit `ENTIRE_STREAM`).
- `pi --no-session` has no session file: the observer reports it once as not
  streamed. (A subagent started that way is streamed from its messages.)
- Pi writes a new session's file at its first answer, so the observer sends
  the first prompt from the extension's turn start instead. A first prompt
  with images, or over 512 Ki characters, still shows after that answer's
  live preview, and the debug server counts that turn as started by the
  agent. A `/fork` at a root user entry can show its prompt twice (rare).
  A tool's live output shows only once its call has been read from the
  file, and a late preview never reopens a finished tool.
- A session file Pi rewrites on resume (format migration) stops that
  session's stream.
- With `--pi-session-dir`, a session is observed once its file has a
  complete header naming this checkout: the first answer's previews aren't
  shown and its prompt isn't sent early.
- Pi retries a failed answer after 2 s or more, longer than the observer's
  750 ms end window: the failed turn's end shows first, then the retry.
- After 4096 entries in a session, a `/tree` move no longer hides or shows
  the older entries (reported once).
- If the CLI's own Pi extension (`entire enable --agent pi`) is installed
  too, it runs first and can delay turn-start reports by its hook time.

## Stream a Codex session and its subagents (read-only)

```sh
entire stream list                      # Claude transcripts here + Codex threads in the shared daemon
entire stream codex:<thread-id>         # history, then live, until Ctrl-C / [q]
entire stream codex:<thread-id> --plain # status lines instead of the status screen
```

`codex:<thread-id>` attaches to a root thread loaded in Codex's shared
app-server daemon (`codex app-server daemon version`) and follows every
subagent it spawned, at any depth. Each thread becomes its own read-only
session in the viewer, linked under its parent: messages, exposed reasoning,
commands, edits and other tool calls with their results, turn ends. History
is sent first (paginated `thread/turns/list`, which neither loads nor runs a
thread), then live events; a child spawned later is found from its parent's
spawn item (`spawn_agent`, or a completed `collab spawnAgent` in Codex's
older multi-agent mode) and confirmed with `thread/read`, retried for up to
two minutes while Codex has not saved the new thread yet. A closed child is
reported `completed` only when its last turn completed: `failed` when it
failed, `cancelled` when interrupted, closed mid-turn or before any turn
finished. The observer never answers
approvals, starts turns or closes agents; Ctrl-C unsubscribes it from every
thread and leaves the agents running. No Claude installation, hooks or
`ENTIRE_STREAM` are needed. `--server` defaults to `$ENTIRE_STREAM_SERVER`,
then `http://127.0.0.1:8787/acp`; like the Claude observer it accepts only
loopback endpoints (tunnel to a remote server). A refused or failed upload,
an unreadable child history or a full queue ends the stream as
`ERROR / INCOMPLETE`; restart it. **Each run sends the full history again:
for a clean view, start a fresh debug server before attaching again** (the
same server would show the history twice). With Codex 0.162.0's default
multi-agent mode a subagent's task prompt is not exposed, so the viewer labels
it unavailable; the older mode's `collab spawnAgent` call carries it.

## Try it: chat with an agent and watch it live

Terminal 1 — the debug server:

```sh
go run ./cmd/acp-debug-server --compact
```

Terminal 2 — chat with Claude Code (needs Node for `npx` and a Claude Code
login; the first run downloads the ACP adapter):

```sh
go run ./cmd/acp-chat --ask
```

Type a prompt and press Enter; the reply, tool calls and plans stream in, and
every update is mirrored to the debug server (a stand-in for `entire stream`).
`--ask` makes acp-chat ask before each tool permission (in the terminal or the
browser); without it they are auto-approved.
Ctrl-C cancels the running turn; Ctrl-C twice within 2 s, or `/quit`, exits.
SIGTERM, SIGHUP (the terminal closed) and `Ctrl-\` exit too. (macOS and
Linux: the agent runs in its own process group, which is killed on exit; a
further signal while acp-chat winds down, or a quit it cannot act on within
10 s, e.g. with stdout stalled, kills it at once. Elsewhere only the agent
process itself is killed, so an agent started through a wrapper such as
`npx` may outlive acp-chat.)

Browser — open <http://127.0.0.1:8787/debug/view>: sessions on the left, the
selected conversation on the right, updating live. Type in the box under the
conversation to message the session as someone else (set the name next to
it): the debug server relays your prompt to `acp-chat`, which runs it on the
agent just like a typed one and shows it as `@name (iss=debug-view): …`.
With `acp-chat --ask`, permission questions also appear in the browser as
buttons: answer there or with y/n in the terminal, whichever comes first. Click a tool
call to see its input and output; the footer shows the agent, model, context,
cost and rate limits. The "Debug log" tab shows the server's log (what the
terminal prints) live, filtered to the selected session unless you untick it;
"message bodies" adds each message's JSON (even with `--compact`), and
`raw #N` opens its exact bytes. A subagent's launch shows as a task card with
the calls it made inside it.

The agent's update stream doesn't carry everything a viewer needs, so
`acp-chat` also mirrors these as `session_info_update` with `_meta.entire.*`
(v1-compatible; the debug log summarizes each one):

- `agent`: the agent's `initialize` and session results (name, version,
  capabilities, settings) with the requests acp-chat sent
  (`sessionMethod`, `sessionParams`: the debug server takes the session's
  cwd from them), the login (`authenticate`) if there was one, and the
  agent's program (`command`), sent first
- `replay`: `start` and `end` around the history `session/load` replays, so
  it is not counted as new turns (and, for a session the debug server already
  tracks, is logged but not recorded or forwarded again)
- `clientRequest`: other requests acp-chat sent the agent (`session/list`,
  `session/set_config_option`, `session/set_mode`) and their answers
- `agentExit`: the agent process ended, with the error and the end of its
  stderr (the running turn ends with an error)
- `permission`: each permission request (`state: "pending"`, the tool call and
  options), then its decision (`selected` or `cancelled`, the option, and `by`:
  `auto`, `user` or `cancel`)
- `cancel`: a cancel request, with who sent it
- `turnEnd`: the stop reason, plus the agent's prompt response (with its
  token `usage`) or the JSON-RPC `error` if the prompt failed, so viewers
  can show "waiting for input"

Two notifications cover what has no session or no other channel:
`_entire/agent_error` (a failed `initialize` or session request, with the
end of the agent's stderr) and `_entire/agent_message` (any other agent
message, e.g. an extension notification, with acp-chat's answer).
`/debug/sessions` keeps each turn's token `usage` and the session's
`tokens` totals.

What the Claude ACP adapter sends (checked against claude-agent-acp
0.87): thinking only when the model streams thinking text, which current
models omit by default, so `agent_thought_chunk` usually does not appear;
`plan` only from its TodoWrite or Task* tools, when the session has them.
In plan mode the plan arrives as the `ExitPlanMode` tool call's
`rawInput.plan` (markdown), which the browser shows as text. The log and
browser render `plan` and thinking when an agent does send them.

In the chat, `/help` lists commands: `/sessions [all]` lists the agent's
sessions (here, or everywhere), `/resume ID` and `/load ID` switch to one,
`/config` shows the session's settings, `/mode`, `/model`, `/effort`,
`/fast VALUE` and `/set ID VALUE` change them (`session/set_config_option`).
Other `/commands` go to the agent.

`acp-chat` options:

- `--agent "<cmd args>"`: another ACP agent over stdio (split on spaces, no
  quoting), e.g. the Codex adapter.
- `--cwd DIR`: the agent's working directory. Default: a fresh temp dir that
  is removed on exit. Tool permissions are auto-approved unless `--ask`, so be
  careful pointing it at a real checkout.
- `--ask`: confirm each permission with y/n (or in the browser view). At a
  terminal, only what you type after a question appears answers it: a line
  typed earlier stays a prompt for later, and one typed for a question the
  browser already answered is ignored. Piped input answers questions in order.
- `--as HANDLE`: the identity the debug server shows (default `$USER`).
- `--resume ID` / `--load ID`: open an existing agent session instead of a
  new one (`session/resume`, or `session/load`, which replays its history).
  Pass the session's directory with `--cwd`.
- `--auth METHOD`: log in (ACP `authenticate`) with one of the agent's auth
  methods before opening the session. Without it, when the agent answers
  that it needs a login, acp-chat lists the methods it offers and, at a
  terminal, asks which one to use (piped input: it says to pass `--auth`),
  then retries; this also covers `/resume` and `/load` mid-chat. Lines typed
  before the question appeared are kept as prompts, not taken as the answer.
  A login may open a browser or print a code on the agent's stderr. The
  debug log notes the method used (`logged in with …`), never the agent's
  answer or its stderr.
- `--model VALUE`, `--set ID=VALUE` (repeatable): change session settings
  once the session is open, like `/model` and `/set`, e.g. when an agent's
  default model is not available to your account (Codex: `--model gpt-5.5`).
  An agent without config options gets `session/set_mode` or
  `session/set_model`. A setting the agent does not take ends acp-chat.
- `--server URL`: the debug server's `/acp` URL; `--server ""` disables
  mirroring.

Checked with Codex (`npx -y @zed-industries/codex-acp`), OpenCode
(`opencode acp`), Copilot (`copilot --acp`), Cursor (`cursor-agent acp`) and
Droid (`droid exec --output-format acp`, which needs `--auth` or a pick at
the login question). An agent that sends no `agentInfo` (Cursor) is named
by its program, e.g. `who=agent (cursor-agent)`.

acp-chat talks HTTP/2 (h2c) to the debug server, falling back to HTTP/1.1
with a warning. If its session stream breaks it says so and reconnects on the
same connection, so relayed prompts and permission answers already sent to
it still arrive. If the server answers 404 (it restarted and does not know
the connection), acp-chat initializes again and re-sends the session's agent
info with its current settings, so the server learns the session (agent,
cwd) and that acp-chat takes relayed prompts and permission answers. Mirroring
that a failed post switched off meanwhile resumes, with a warning (what
happened during the outage is missing). A 404 again right after a fresh
initialize means the server will not serve the stream: acp-chat says so and
stops retrying.

## acp-debug-server

A local ACP [Streamable HTTP](https://agentclientprotocol.com/rfds/streamable-http-websocket-transport)
endpoint that logs everything a client sends: every message, who sent it
(Entire JWT claims, decoded without verification), session lifecycle (turns,
waiting for input, resume, end), failures, tool calls, skills and subagents.
It answers just enough for spec-following clients to create, prompt, list,
load, resume and close sessions, and forwards live updates between everyone
in a session.

```sh
go run ./cmd/acp-debug-server                 # http://127.0.0.1:8787/acp
go run ./cmd/acp-debug-server --compact       # summaries and events only
go run ./cmd/acp-debug-server --full          # never abbreviate message bodies
go run ./cmd/acp-debug-server --jsonl out.jsonl --addr 127.0.0.1:0
```

Point an ACP client (e.g. `entire stream`) at `http://127.0.0.1:8787/acp`.
It serves HTTP/1.1 and unencrypted HTTP/2 (h2c) on the same port.

Debug endpoints:

- `GET /debug/view`: live session page (browser)
- `GET /debug/live?session=ID`: one session as SSE — its history replayed,
  then live updates (what the page uses; the replay includes the
  session's subagents)
- `GET /debug/log`: the pretty log as SSE, one JSON line per entry (`seq`,
  `session`, `text`, `body`): recent lines replayed, then live. The page's
  "Debug log" tab shows it, filtered to the selected session by default
- `GET /debug/sessions`: tracked state of every session (JSON)
- `GET /debug/messages/{seq}`: the exact original bytes of log entry `#seq`

`DebugHandler` routes are absolute (`/debug/view`, `/debug/live`,
`/debug/log`, `/debug/sessions`, `/debug/messages/{seq}`), so mount it at
`/debug/`.

`who=` is the ACP party that said a message (for a user message, its
author: the person, even when the agent echoes it). The agent's messages (its
`session/update` content, its requests such as `session/request_permission`,
and its prompt results) read `who=agent <name> <version>` (from the
mirrored `agentInfo`) with `via=` the authenticated client that posted them,
since a client mirroring its agent (acp-chat) posts them under its own
credential. Everything else, including a person's prompts, answers and a
mirroring client's `_meta.entire` notes, reads `who=` that client's
identity. Ownership warnings always use the authenticated identity.

Lines in a running turn (and the agent's, always) carry `turn=N`, and a
turn's usage and end lines say who prompted it and what they asked (`↳ turn
3: @alice (iss=debug-view) asked "…"`), or that the agent started it with no
client prompt, with the adapter's origin when it is not a person;
`/debug/sessions` keeps `by` and `prompt` on each turn.

Permission questions: the agent's request line shows the tool call and the
options, an answer shows the option picked, and the client's decision line
names who decided (a client reporting "user", "auto" or "cancel" is named
by its identity). `/debug/sessions` keeps the outcome on the tool call
(`toolCalls[id].permission`). (The Claude
adapter's `_meta._claude/origin` `{"kind":"human"}` on `usage_update` only
says a person, not a peer session or channel, started the turn.)

Subagents: the server recognizes a subagent launch from each agent's own
tool-call shape (Claude's `Agent` tool and its `parentToolUseId`, OpenCode's
`task` tool, Cursor's `_toolName: "task"`, Copilot's `agent_type`, the
Codex observer's `collab spawnAgent` and `spawn_agent <path>` calls, and a
labelled guess for unknown agents with a `prompt` plus a subagent type). Each
becomes a task on its session (`/debug/sessions` `tasks`, with their reported
tokens summed in `subagentTokens`: type, description, prompt, status, result,
the agent's id for the subagent, the calls it made, and duration, tool uses
and tokens when reported), logged as `● subagent started` / `■ subagent …
completed`, with `sub=` on a subagent's launching call and the calls it
made. When the agent names the subagent, it is also a child session under the
parent. When the client streams the subagent itself and announces its child
session (`subagent_spawned`, as `entire stream` does for Claude subagent
transcripts, Codex threads and Pi subagents), the task links to that session instead: it
never creates or ends it, and shows the subagent's own state, so a background
subagent shows as running after its launching call returned. The Claude
observer relays the Agent tool's own record of the run (`toolUseResult`:
the subagent's id, type, status, totals and token counters only) as
`_meta.claudeCode.toolResponse`; older Claude Code versions that put the
`agentId` and `<usage>` lines in the result text are read from there, the
record winning. A task is abandoned
when its launching call is (its turn or session ended first). Browser views
get a `task` event on `/debug/live` with the whole record whenever it changes
(ACP clients never do), and show a task card; subagent tokens are shown next
to the session's, never added to them. The ACP messages themselves are
unchanged. Limits: Codex's own ACP adapter sends nothing about its subagents
(the `entire stream` Codex observer does);
Copilot's calls are attributed only while one Copilot subagent runs; OpenCode
and Cursor stream only the launch and the result; per-subagent tokens come
from Claude and Pi only (Pi's per call, summed over its children); sessions loaded into a fresh server show past subagents as
plain tool calls; a background subagent with no streamed child session shows
as launched, never as finished, and its child session ends with the parent's
(outcome unknown); a subagent launched by a subagent links only when the
client announces its child session under the launching subagent's session.

Log markers: `●` info, `◆` waiting for input, `↻` resume/replay/forward,
`✗` failure, `⚠` warning, `■` session ended (followed by a summary).

The server accepts and logs spec violations as `spec:` notes. The only error
responses are 400 (GET without `Acp-Connection-Id`), 404 (GET for a connection
id this server did not hand out at `initialize`, as the RFD says, so a client
re-initializes after a server restart; POSTs naming an unknown id are accepted
with a note, which does not make the id streamable), 405 (other methods), 500
(non-flushing writer), 403 (on loopback, a `Host` that isn't a loopback name:
the DNS-rebinding guard), 404 from `/debug/messages` for unknown or evicted
entries, 400/404/503 from `/debug/live` (missing or unknown session, server
shutting down) and 503 from `/debug/log` (shutting down). `/debug/messages` returns the exact bytes as received, but bodies are
cut at 16 MiB and old messages are evicted (then 404). Identity labels come
from unverified JWT claims (display only), are sanitized, and raw credentials
are never logged. Ownership changes are flagged, never enforced. State is in
memory only.

Secrets: the JSONL file and `/debug/messages` contain full message bodies,
including any secrets clients put in them (e.g. MCP server headers or env).
Only the pretty log redacts them: in any `mcpServers` list in a message (e.g.
`params.mcpServers`, or the session request acp-chat mirrors), header and env
values and keys named like authorization, api key, token, secret or password
print as `[redacted]`.

There is no auth, so while it runs any local web page can POST to it (it
cannot read the responses, and answers to relayed questions count only from
session participants). Only run it when needed.

Relay: a client that drives the agent can advertise
`clientCapabilities._meta.entire.relay: true` at `initialize` (acp-chat
does). Then a `session/prompt` another participant sends to one of its
sessions is not answered by the stub: once that client has opened the
session stream, the server sends it the prompt as a request (id `relay-N`,
sender in `params._meta.entire.from`) and routes its answer back to the
sender under the original id. The relayed prompt is recorded as a
`user_message_chunk` tagged with `_meta.entire.from`. Prompts are relayed only
while the client reads its session stream (after it switched sessions, the
stub answers), and only that client's answer counts. If it goes away (DELETE,
disconnect, stops reading the session stream) or the session closes first,
the sender gets an error answer; a prompt it refuses ends its turn. A prompt
sent while a turn runs is queued (marked `_meta.entire.queued`): its turn
starts when that one ends.

Its `session/request_permission` requests are not stub-answered either: the
server offers them to the session's other participants (id `perm-N`; a live
view opened later is offered them too) and routes the first answer back,
with who answered in `result._meta.entire.from`. Only participants of the
session may answer (anyone else, including a web page's blind POST, is
logged and ignored); later answers are dropped, and the offer is withdrawn
once the client mirrors its own decision or goes away.

Agent-side clients without prompt relay: the stub answers
`session/prompt` immediately with `end_turn`, so agent output that follows
opens an extra "agent output without a prompt" turn unless the client sends
its own turn-end signal. A writer that only POSTs and never opens its session
stream receives no relayed messages.

Limits: stream queue 256 msgs / 64 MiB; log replay 5 000 lines / 32 MiB; history 10 000 msgs / 64 MiB per
session; stored messages 10 000 / 256 MiB; POST body 16 MiB; batch 1 000;
disconnect grace 2 s.

### Testing

Tooling is pinned in `mise.toml` (Go, golangci-lint, shellcheck, Python, uv); `mise install` sets it up, and Python dependencies go into a project-local `.venv`.

```sh
mise run test           # unit tests
mise run test:smoke     # curl replay + state checks against a fresh server
mise run test:interop   # official ACP Python SDK interop (installs scripts/interop/requirements.txt)
mise run test:ci        # all three, unit tests with -race (what CI runs)
mise run lint           # golangci-lint, gofmt, go mod tidy, shellcheck
mise run check          # fmt + lint + test:ci
```

`test:smoke` and `test:interop` start their own server on a free port. To run either against a server you started yourself, pass its URL: `scripts/smoke.sh http://127.0.0.1:8787/acp`, or `python scripts/interop/client.py <url>` with the mise environment active.

golangci-lint uses the linter set from entireio/cli but only reports issues introduced since the merge base with `origin/main` (see `.golangci.yaml`); run `git fetch origin main` if it complains that the ref is missing.

`--addr 127.0.0.1:0` picks a free port and prints it. Keep the host part: a bare `:0` listens on every interface, and the debug endpoints (no auth) serve logged messages with MCP secrets unredacted. On loopback the server also rejects requests whose `Host` isn't `localhost` or a loopback address, which blocks DNS-rebinding pages from reading them.

## Session streaming PoC

The commands above are the v3 session-streaming PoC: main's Claude observer,
which also streams Pi sessions, plus `list` and Codex attachment (`internal/streamcmd`,
`internal/stream`).
