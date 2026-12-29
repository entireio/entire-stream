# Stream follow-ups

What is left after [the Claude stream spec](specs/claude-stream.md)
([plan](specs/claude-stream-plan.md)) and the Pi, Droid, Cursor, Codex
and OpenCode commands, most critical first. Each item says what, why, and where it
goes, following [the architecture](stream-architecture.md), and names its
area. The numbers are fixed IDs (code and docs cite them): a new item takes
the next free number, and a done one is deleted, not renumbered. 25, 74, 85
and 96 were dropped when the earlier attach prototype was removed; `entire
stream attach` returned in `entire-stream/100` (see 118 and 119 below).

## Critical

Content the stream must not send, or a stream that silently sends nothing.

- **118. Attached sessions do not auto-close (`entire stream attach`).** _(Command shape)_
   What: end or close an attached stream once the agent session is gone (or
   after an idle timeout), instead of leaving the stream unclosed on the
   server. Why: `agentrun.Attach` passes `end == nil` because it does not own
   the agent process, so Ctrl-C / `SIGTERM` stops following without sending
   `session.close`. A `--detach` worker also keeps holding the session lock
   until explicitly stopped (`kill <pid>` / `taskkill /PID <pid>`). Agent
   plugins like Claude Code's `$.process.spawn` terminate the worker process
   on `session.end` (so no worker leaks), but because that stops via `SIGTERM`
   the server still never receives `session.close`. Where:
   `internal/stream/agentrun` (`Attach`, `DetachAttach`) and
   `plugins/claude-code` (e.g. a dedicated close path or idle timeout).

- **170. Tie `entire stream attach` lifetime to parent stdin EOF for plugin hosts.** _(Command shape)_
   What: add an opt-in flag (e.g. `--exit-on-stdin-eof`) to `entire stream attach`
   so plugin hosts (Pi, OpenCode) can pass stdin as a pipe and guarantee the
   `attach` worker exits immediately if the host crashes or is killed with
   `SIGKILL`. Why: plugin extensions spawn `entire stream attach` in a detached
   process group on POSIX so `/entire stream off` can terminate both the `entire`
   dispatcher and `entire-stream` worker together; `SIGTERM`/`SIGHUP`/`SIGINT`
   handlers cover normal kills and terminal closes, but `SIGKILL` or a hard host
   crash cannot be caught and would leave the worker holding the session lock.
   Where: `internal/stream/attach.go`, `internal/stream/agentrun/attach.go`,
   `internal/agentguide/pi-extension.ts`, and `plugins/opencode/entire-stream.ts`.

- **119. Contract tests for agent session-ID environment variables.** _(Agent contracts)_
   What: verify in the nightly agent contract tests that real Codex,
   OpenCode, Pi and Cursor shell tools still set `CODEX_THREAD_ID`,
   `OPENCODE_SESSION_ID`, `PI_SESSION_ID` and `CURSOR_CONVERSATION_ID` (and
   check if Droid adds one). Why: `entire stream attach --detach` with no
   argument relies on these variables, so an upstream rename would silently
   break env-based attach. Where: `internal/codex`, `internal/opencode`,
   `internal/pi`, `internal/cursor` (`contract_test.go`).

- **66. A session launched in a subfolder: the transcript is under the git
    root's folder.** _(Agent contract tests)_ What: predict, and look for, a Cursor transcript in
    the projects folder named after the workspace Cursor picks (the git
    root of the folder it runs in), not after that folder. Why: the agent
    contract test (`internal/cursor/contract_test.go`, `subfolder`) found
    that cursor-agent 2026.11.05, launched in `<repo>/pkg/sub`, writes
    `projects/<folderName(repo)>/agent-transcripts/<id>/<id>.jsonl`, while
    its chat stays in the subfolder's bucket (`chats/<md5(pkg/sub)>`,
    `meta.json` cwd `pkg/sub`). `Expect` uses `folderName(pkg/sub)`, so
    `entire stream cursor` run from a subfolder waits for a transcript that
    never appears; `Locate` and `List` derive the same folder from the
    chat's cwd. The root, a symlinked checkout and other folder names
    match. Where: `cursor` (`Expect`, `Locate`, `List`: the transcripts
    folder from the workspace root, the bucket from the cwd); the fix
    removes the contract test's skip of `subfolder`.

- **11. A refused stream is resumed on every run.** _(Client robustness)_ What: remember a terminal
    refusal (`stream_superseded`, `session_too_large`, other 4xx) in the stream
    state, and decide per code whether a later run skips the session or starts
    a new stream. Why: the state entry stays open, so every restart resumes the
    refused stream and is refused again, with the same message. Where:
    `livestream` (state entry and `begin`).

- **40. Rewrites the tail check can't see.** _(Rewrites)_ What: detect a transcript
    rewritten while no stream reads it, and one that keeps every line's
    length. Why: `sessionsource` tells a rewrite from an append by the last
    1 KiB it read, the 1 KiB before its last line boundary and the file's
    identity, and verifies a replay against a digest it keeps only in
    memory. A rewrite that leaves those bytes in place is read on as an
    append: one that changes no length (a same-length title), or whose
    length changes cancel out before them (a line 1 longer and a line 2
    shorter by as much, over 1 KiB before the end). A resume (`ResetTo`,
    after a restart or a lower ack) rereads from line 1 with nothing to
    compare and no grace period for a file caught half written, so a
    transcript compacted or rewound while nothing streamed it resumes the
    old stream with other events, and one caught half written starts a new
    stream. Where:
    `sessionsource` (a digest of the acked events in the stream state, via
    `livestream`'s saved entry, or a digest of every line read); state
    format change. Rewrite handling is also opt-in
    (`Transcript.RewritesInPlace`, set by Droid and Cursor), so Claude and
    Pi keep the append-only reading; once it has run in the field, make it
    the default for every agent and drop the flag.

## High

Sessions or content users lose in ordinary use, and what blocks a wider release.

- **24. `/clear` and `/resume` inside Claude switch sessions.** _(Command shape)_ What: follow
    the session Claude switches to. Why: `/clear`, or `/resume` of another
    conversation inside a running Claude, starts a new session ID that
    `entire stream claude` doesn't follow; the first session's stream goes
    quiet (the new session streams only once it is quit and resumed under
    `entire stream claude`; `entire stream list --unstreamed` shows it). Where: `claude` (`Follow`: notice a new transcript in the store
    whose first lines continue the followed one) and `stream/claude`; needs
    evidence of what Claude writes on a switch.

- **29. `/new`, `/resume` and `/fork` inside a running Pi.** _(Pi)_ What: follow the
    file Pi switches to. Why: Pi then writes another session file, which
    isn't followed (as Claude's `/clear`, item 24); the first stream goes
    quiet, and the new one (found with `entire stream list --unstreamed`)
    streams only once it is quit and resumed under `entire stream pi`. Where:
    `pi` (`Follow`: notice a new file in the folder) and `stream/pi`.

- **43. Session switches inside a running Droid.** _(Droid)_ What: follow the file a
    running Droid switches to (its new-session or resume commands). Why: as
    for Claude's `/clear` (item 24), the first stream goes quiet, and the new
    session streams only once it is quit and resumed under `entire stream
    droid`. Where: `droid` (`Follow`) and
    `stream/droid`; needs evidence of what Droid writes.

- **63. Rethink how a run's session is known: stop inferring it from the
    agent's arguments.** _(Command shape)_ A large redesign, its own PR (or several), not a
    patch to `args.go`.

    What is done now. Before launching the agent, each agent command
    decides which session the agent will open, from the agent's
    command line, and then makes the agent open that one:
    - a session named in the arguments (`--resume <id>`, Pi's
      `--session`, Droid's `-r <id>`, Cursor's `--resume <id>`) is read,
      completed from a prefix and passed on;
    - "the newest" (`-c`/`--continue`, Droid's `--resume --last`,
      Cursor's `resume`) is predicted by `Latest`, a copy of each agent's
      own rule (most recent transcript of the folder's store, Cursor's
      `updatedAtMs` and its session scan in `chat.ts`, …), and the flag
      is replaced by `--resume <id>` / `--session <file>`;
    - a new session gets an ID we make (`--session-id`,
      `--new-session-id`, a new Pi session file), except Droid, which
      takes none: the first new file in the launch folder is followed
      (`Expect`);
    - what can't be known before launch is refused: the pickers, forks,
      `--worktree`/`-w`, `--cwd`, `--workspace`, `--data-dir`, subcommands
      in some positions.

    Why it is wrong. It is a second, partial parser of four programs'
    command lines and a second copy of four programs' session rules, kept
    by hand, that nothing checks when an agent changes:
    - arguments are misread without the option tables (item 62): an
      option's value that looks like a session option, grouped short
      options, `-r<id>`; Cursor's `resume --model m <x>` still sends `<x>`
      as a prompt to the newest session (only `resume <x>` is refused);
    - the rewrite changes what the user typed: an invalid command
      (`cursor-agent resume <x>` takes no arguments) becomes a valid one
      that does something else;
    - `Latest` can drift from the agent's rule: `--continue` then opens
      another chat than plain `--continue` would (streamed correctly,
      but not what the user asked);
    - Droid's new sessions are matched by timing, so a second droid in
      the same folder can be followed instead;
    - every refusal is a use of the agent `entire stream` can't stream
      (items 26, 27, 30, 44, 54, 55), and switches inside a running agent
      (`/clear`, `/resume`, `/new`, `/fork`: items 24, 29, 43) are missed,
      since the session is fixed before launch.

    What to look for: a way to learn the session from what the agent
    does, not from what it was told, without prompting or configuring it
    (passive observation). Candidates, per agent:
    - the agent says so: a hook, an environment variable, a status or
      session file, its output, an option that names the session file;
    - the launched process says so: the session file it creates or opens
      (by its pid: `lsof`/`/proc/<pid>/fd`, fsevents/inotify on its
      session folders, filtered by the process), which also follows
      switches inside the run;
    - the agent's own listing right after start, if it has one.

    Constraints: the ID is needed before the stream opens (its lock, its
    log, following from the first line), so a late-learned ID must still
    stream from the start of the transcript, with nothing lost or
    duplicated; session isolation holds with several agents in one
    folder; macOS and Linux (Windows: item 14).

    Decide, per agent: which signal is reliable, what of `args.go`,
    `Latest` and `Expect` can go, which refusals then disappear, and
    whether arguments are passed through untouched. Outcome: the agent
    commands pass the agent's arguments on as typed, and items 62 and
    the related refusals close or shrink.

    Where: `stream/claude`, `stream/pi`, `stream/droid`, `stream/cursor`
    (`args.go`), the agent packages (`Locate`, `Latest`, `Expect`) and
    possibly `agentrun` (a shared "find the process's session file"
    helper, if one works for several agents).

- **3. Live and stored must not differ for oversized content.** _(Protocol and content)_ What: today
   `sessionsource` cuts strings over 256 KiB and replaces records over 1 MiB
   or events over 2 MiB with placeholders, while checkpoints keep the full
   content, so a session with a huge tool output renders differently live and
   stored. Decide: apply the same caps in the CLI library when it writes
   checkpoints (identical by construction), or have entire-api raise its
   per-record limit (it no longer caps a session's size). Where: the CLI's transcript
   library, or entire-api's ingest limits.

- **20. Distribution.** _(Dependencies, release and cleanup)_ What exists: a `v*` tag runs
    `.github/workflows/release.yml`, goreleaser (`.goreleaser.yaml`) publishes
    darwin, linux and windows (amd64, arm64) archives and `checksums.txt` as a
    GitHub release, and `entire stream version` (and each run log's first
    line) names the build. `entire-plugin.yml` names the plugin `stream`,
    describes it, and sets `agent_help: true`, so a CLI with entireio/cli#3180
    lists it under the plugins with agent guidance in `entire agent-help` and
    points agents at `entire agent-help stream` (which runs `entire stream
    agent-help`)
    (`cmd/entire-stream/plugin_test.go` keeps the file to the CLI's rules).
    The CLI reads that file from the repository's root at the release tag and
    downloads `entire-stream_<version>_<os>_<arch>` archives, checked against
    `checksums.txt`: what goreleaser already publishes, so no `download_url`
    is needed. Users install with `gh release download` and `entire plugin
    install <path>` (README), which records none of that: such an install is
    listed by name only, with no description and no pointer. What is left:
    listing `stream` in the plugin index, so `entire plugin install stream`
    and `entire plugin upgrade stream` work. Why: the CLI downloads release
    assets without a GitHub login, so while the repository is internal the
    index and URL installs fail. Where: either make the repository public
    (first audit the git history: secrets, fixtures, the `docs/superpowers`
    specs that are in it) or have the CLI download release assets with a
    login (entireio/cli, e.g. the `gh` token; it would help any internal
    plugin); then add `stream` to entireio/plugin-index, with the same
    description as `entire-plugin.yml` (`entire plugin info` and `search`
    show the index entry's; only `entire agent-help` shows the file's), and
    drop the README's
    `gh release download` steps. Windows archives are `.zip` (holding
    `entire-stream.exe`; the CLI tries `.zip` first on Windows), macOS and
    Linux ones `.tar.gz`: check `entire plugin install` unpacks the Windows
    `.zip` on Windows (that is the CLI's code, not verified here).

- **19. Viewers.** _(Dependencies, release and cleanup)_ What: commit the v2 viewer's fixes (one multiplexed
    connection instead of one per session; subagent ids sent with plain `:`)
    and finish production viewer polish. (`stream/agentrun`'s `liveLink` now
    prints `<web>/<forge>/<owner>/<repo>/live/<id>` when the web origin and
    repo path are known, falling back to the API's event stream URL.) Where:
    `web-viewer-v2` and entire.io.

- **17. Server: the live-to-stored handover** _(Dependencies, release and cleanup)_ (for entire-api's owners).
    Done: the ingest and viewer routes (`soph/live-session-stream`,
    `soph/live-session-snapshot-state`, the percent-encoded session ID fix
    `1107756b3`) are merged on entire-api's `main`, and its sweeper deletes
    live sessions `LIVE_SESSIONS_RETENTION` (7 days) after they close or go
    silent. Left (entire-api's `docs/live-sessions.md`, "Not done yet"):
    deleting a session once a checkpoint written after its close lands, so
    a viewer moves from the live view to the stored one. Not checked here:
    whether production runs that `main`. Where: entire-api.

- **2. Turn events.** _(Protocol and content)_ `subagent.spawned` is done (`sessionsource/2`: from
   the CLI's `result.agent.id`, named through `Transcript.Subagents`; see
   the spec). Postponed: `turn.start` and `turn.end`. What: send them, with
   turn numbers on events (every event has `turn` 0 today). Why: the viewer
   shows "turn: none yet". Where: once the CLI's transcript library has
   settled turn markers (its first `turn_end` record op was withdrawn),
   `sessionsource` derives the events generically from the records; format
   bump; agent packages unchanged.

- **6. Model.** _(Protocol and content)_ What: show which model ran. Why: `session.open` leaves it
   out (it must be identical on every run, and the model is only known
   after the first reply), and the model changes within a session
   (`/model`, `--fallback-model`, `opusplan`). Done here, two ways: the
   CLI pin's Claude adapter puts the model in each assistant record's
   per-call usage snapshot (`usage.model`, repeated on the appends and
   usage records that replace the snapshot), so the stream sends it per
   message (so does the CLI's Pi adapter, `NewPiAdapter`); and the
   session's current model is sent as a `config` event
   (`{"models":{"currentModelId":…}}`, `sessionsource/4`) whenever a
   line's records name a new one in `usage.model`. A `/model` switch with
   no reply after it shows no new model until the next reply (Pi's
   `model_change` entries are not read: no call ran on that model). Left: entire-api now
   pins a CLI whose records carry `usage` (`68c520d89`), but doesn't
   render the model: it needs it rendered (on
   `TranscriptMessage`, or a current model in the snapshot's session
   metadata), and the viewer has to show it, falling back from
   `open.model` to the snapshot's `config.models.currentModelId`. The
   model in list rows needs entire-api to include `config` in the list
   summary, which carries only `session.open`. `tools/live-session-fake` sends the model per message (no
   model in `session.open`, `usage.model` on each assistant message's
   records, a switch halfway through its `long` scenario and a subagent
   on its own model in `tools`), to try the viewer with. Where:
   entire-api, the viewer and `sessionsource` (`produce`).

- **61. Remove the self-update after the testing phase.** _(Distribution)_ What: delete
    `internal/selfupdate` and its call, `agentrun.SelfUpdate`, which
    `internal/stream` runs before `claude`, `pi`, `droid`, `cursor` and
    `codex`. A released
    build's `claude`, `pi`, `droid`, `cursor` and `codex` start `entire
    plugin upgrade stream` in the background, at most once an hour (stamp,
    log and last-run version in `os.UserCacheDir()/entire-stream`; always
    on for a release, with no switch to turn it off yet). Why:
    it keeps testers current, but a plugin that upgrades itself is the
    CLI's job, not this one's. Where: `internal/selfupdate`,
    `stream/agentrun`, `internal/stream`, the archtest table, and its end
    to end test (`scripts/selfupdate-e2e`,
    `.github/workflows/selfupdate-e2e.yml`). Before relying
    on it, check that `entire plugin install`/`upgrade` works while entireio/entire-stream is internal: the
    CLI lists tags with git's credentials but downloads release assets with
    a plain HTTPS GET, so an upgrade from a non-public repo may fail (it
    would show in `self-update.log`). And `entire plugin upgrade` only
    upgrades plugins installed from the index or a repository: for the
    README's `gh release download` install (a local plugin) it fails ("has
    no install manifest", logged to `self-update.log` at most hourly),
    so until the index install exists (follow-up 20) testers update by
    running the download again. On Windows this needs a CLI with
    entireio/cli#3074: earlier ones can't replace a running
    `bin\entire-stream.exe`, so the upgrade fails while any run is going.

## Medium

Missing features, gaps for less common options, and robustness.

- **22. Subagents of subagents.** _(Subagents)_ What: link a Claude subagent's own launches
    (`subagent.spawned` on the child's stream). Why: for Claude only root
    sessions get `Transcript.Subagents` (OpenCode's and Codex's subagents
    get the naming too), so a Claude subagent that launches another one streams
    it, but its card isn't linked. And the CLI's exported Claude adapter
    sets `agent.id` only from `toolUseResult.agentId`, which Claude Code
    2.1.311+ no longer writes in subagent transcripts (the CLI reads the
    `agentId: <id>` trailer of an `Agent` call's result only in unexported
    code). Where: first a CLI PR (the exported adapter falls back to the
    last `agentId:` trailer in an `Agent` call's result text when the
    structured field is missing; `Convert` and the adapter stay identical),
    then `claude`, pinning that CLI: every transcript, children included,
    gets a `Subagents` naming whose `ChildSessionID` builds from the root;
    a child's `ParentSessionID` stays the root (a subagent file is opened
    before the record naming its launcher is read; the launch card on its
    launcher's stream shows the nesting).

- **28. Pi subagents.** _(Pi)_ What: stream the sessions of Pi's subagents as linked
    child sessions. Why: Pi has none built in; subagent extensions start
    separate `pi` processes, whose sessions `entire stream pi` doesn't
    follow. Where: phase 2 of the subagent work, with a spec of its own,
    after the CLI's Pi support: the CLI's Pi converter rebuilding a
    subagent from the extension's tool result (`details.results[].messages`;
    the example extension runs `pi --no-session`, so there is no child
    file), then `pi`; needs evidence of what the extensions write.

- **41. Droid's Workers.** _(Droid)_ What: stream a Worker's session (a Droid
    subagent) as a linked child session. Why: Droid writes each Worker's
    session as a sibling file whose header has `callingSessionId` and
    `callingToolUseId`; `entire stream droid` leaves them out (and `list`
    hides them), and the CLI's Droid adapter sets no `result.agent.id`, so
    no `subagent.spawned` can name them. Where: the CLI's Droid adapter
    (mark the launching tool call), then `droid` (find and follow the
    sibling, as `claude` does its subagents, with `Transcript.Subagents`).

- **50. Cursor subagents.** _(Cursor)_ What: stream the transcripts Cursor's subagents
    write (`agent-transcripts/<parent>/subagents/<id>.jsonl`) as linked
    child sessions, with `subagent.spawned`. Why: the parent's transcript
    shows a subagent only as a `Task` tool call without an ID or a result,
    so the adapter can't set `result.agent.id`; `entire stream cursor`
    follows the parent alone. Where: `cursor` (`Follow`: find and follow
    the child files, as `claude` does) and the CLI's Cursor adapter (an ID
    for the launch); the child files get the same in-place rewrites.

- **53. Tool results and images.** _(Cursor)_ What: stream what a Cursor tool returned.
    Why: Cursor's transcript has the tool calls but no results; those and
    images live only in its SQLite `store.db`, as for the CLI's
    checkpoints. Where: the CLI's Cursor adapter first (checkpoints have
    the same gap), then nothing here.

- **39. Claude's tool results with blocks lose their text.** _(Content caps)_ What: keep the
    text blocks of a `tool_result` whose content is an array (an MCP tool
    returning text and a screenshot) in the result's output. Why: the CLI's
    Claude adapter reads `content` only as a string, so such a result has an
    empty output, live and in checkpoints (and its image is dropped, which
    the live stream would otherwise have to cap). Where: entireio/cli
    (`transcript`, `extractUserContent`), then `go.mod`.

- **36. A Pi line of 10 MiB or more streams, but the checkpoint fails.** _(Pi)_
    What: lift the CLI's 10 MiB line limit in Pi's `Convert` (`pijsonl`'s
    scanner), as its Pi adapter already does. Why: the adapter reads a long
    line whole, so the live view shows it, but `Convert` fails on the
    session, so its checkpoint has no transcript (as before the adapter).
    Where: entireio/cli (`transcript`, `pijsonl`), then `go.mod`.

- **57. The CLI's Cursor folder name.** _(Cursor)_ What: collapse runs of `-` in the
    CLI's `SanitizePathForCursor`, as Cursor does (`/a/.b` is `a-b`). Why:
    the CLI looks for a transcript in the wrong folder when the path has
    two non-alphanumeric characters in a row. Where: entireio/cli
    (`agent/cursor`).

- **7. Image externalization.** _(Protocol and content)_ What: stream images as references, not
   inline base64. Why: the CLI's adapters pass images through inline, so
   one that would put its message over 1 MiB is replaced by a note
   (`sessionsource`'s caps) instead of shown. Where: the CLI's image
   externalization in its adapters, then entire-api to serve them;
   `sessionsource` only if the records change shape.

- **4. `session.open` capabilities and repo.** _(Protocol and content)_ What: send
   `capabilities: {mode: "observe", prompt: false, cancel: false,
   permissions: false, config: false}` and `repo` (the repo ID). Why: the
   protocol has every session declare its capabilities and the server puts
   them in the snapshot for viewers; `repo` catches misrouting. Where:
   `sessionsource` (`session.open` body); format bump.

- **5. `notice` events.** _(Protocol and content)_ What: send the stream's user-relevant diagnostics as
   `notice {level, text}`: content capped, transcript replaced (new stream),
   stream refused. Why: today they only reach the run's local status log, so a
   viewer can't tell why content is missing. Where: `sessionsource` and
   `livestream` emit; never transcript content.

- **8. Heartbeat.** _(Protocol and content)_ What: a seq-less liveness signal for open sessions. Why:
   open sessions silent for more than 1 h drop out of the session list (still
   reachable by ID), and a stream left open with nothing following it (a
   second Ctrl-C, a SIGTERM or SIGHUP, a crash or `kill -9`) shows live on
   entire.com until the server gives up on it: about 25 minutes for a Codex
   session on 2026-12-01, when a Ctrl-C after `codex` quit still left it
   open (now it ends the session). A Codex turn quiet for 5 minutes after
   codex exited is still left open, not closed (nobody ended it): only a
   heartbeat (or an "observer gone" state) can show such a session as not
   followed without ending it. Where: entire-api first (the server side's empty-batch
   proposal), then `livestream`, outside the seq space.

- **34. Pi migrates old session files while `follow` reads them.** _(Pi)_ What: don't
    stream a half-migrated file. Why: Pi rewrites a session file older than
    version 3 when it opens it, while `Follow` may already be reading it, so
    such a session can stream mixed content; start a new session (or set `Transcript.RewritesInPlace` for Pi, which
    replays such a rewrite and starts a new stream when its events differ).
    Where: `pi` (`Follow`; detect the header version).

- **42. Telling a new Droid session apart.** _(Droid)_ What: identify the session
    `droid` creates without relying on timing. Why: Droid takes no session
    ID for a new interactive session, so `droid.Follow` takes the first new
    file of the launch folder's session folder whose header isn't a
    Worker's and names the launch folder. Two at once are refused, and the
    folder's files are noted just before droid is launched (not before
    the stream starts, which waits on the network), but another `droid`
    starting a session there between that and ours writing its file would
    still be taken for ours. Where: `droid` (`Expect`, `discover`),
    e.g. by the child's PID if Droid records it, or a session ID option if
    Factory adds one.

- **26. The `--resume` picker and an ID-less `--fork-session`.** _(Command shape)_ What: support
    them under `entire stream claude`. Why: both are refused, since the
    session's ID must be known before Claude starts. Where: `stream/claude` plus
    `claude` (follow the transcript that appears in the store after launch),
    if users need them.

- **27. Other claude options that change where the session is.** _(Command shape)_ What:
    decide for `--worktree` (`-w`), `--from-pr`, `--teleport`, `--cloud`,
    `--bg` and `--no-session-persistence`. Why: they run the session in
    another folder, elsewhere, or without a transcript; `entire stream claude`
    passes them through and then streams nothing ("wrote no transcript").
    Where: `stream/claude` (`chooseSession`: refuse them with a hint, or follow).

- **44. Refused Droid options.** _(Droid)_ What: decide for the picker (`-r` or
    `resume` without an ID), `--fork`, `resume --fork`, `--cwd`,
    `-w`/`--worktree`, session links, `--last` without `--resume`
    and `resume --last` with more operands. Why: each is refused because the
    session, or its folder, isn't known before droid starts (or, for the
    last two, Droid's reading of the arguments is unverified). Where:
    `stream/droid` (`chooseDroidSession`), with `droid` following a file that
    appears after launch, as for a new session.

- **54. Cursor's other folders and modes.** _(Cursor)_ What: follow sessions under
    `CURSOR_DATA_DIR`, `--data-dir`, `--workspace` and `--worktree`
    (`-w`, `--worktree-base`), and print mode (`-p`). Why: all are refused:
    the first two move the transcripts, the next two run Cursor in another
    folder (named after it), and print mode is not an interactive session
    (it could be streamed, but its exit is the session's end). Where:
    `cursor` (`Config.DataDir`, `Expect` with the workspace folder) and
    `stream/cursor` (`chooseCursorSession`).

- **55. `--resume -1`, `ls` and the model subcommands.** _(Cursor)_ What: accept
    `--resume -1` (Cursor's latest, as `--continue`), and check the hidden
    `opus`, `sonnet`, `gpt5` and `gpt-5` subcommands (a session with that
    model). Why: `--resume -1` is refused with the picker; `-1` is
    `cursor.Latest`. The model subcommands are passed on (only the session
    options are read) and need checking that they honour
    `--new-session-id`. Where: `stream/cursor` (`chooseCursorSession`).

- **30. Pi's `--session-dir`, `PI_CODING_AGENT_SESSION_DIR` and `sessionDir`
    setting.** _(Pi)_ What: follow sessions in the folder they name. Why: all three
    are refused, since `pi` looks only in
    `<PiHome>/sessions`. Also, `CheckSessionDir` checks Pi's two settings
    files separately, while Pi merges the project's over the global one,
    and Go's JSON decoding matches `sessionDir` case-insensitively, so it
    can refuse a setting Pi cancels or ignores (conservative: it never lets
    one through). Where: `pi` (`Config`, `Expect`, `Locate`, `List`,
    `CheckSessionDir`) and `stream/pi` (`choosePiSession`).

- **32. A relative agent home.** _(Pi)_ What: pass the agent its home as the
    absolute path the stream uses. Why: a relative `PI_CODING_AGENT_DIR`
    (or `CLAUDE_CONFIG_DIR`) is resolved against `entire stream`'s folder,
    but the agent inherits it unchanged and may run in another folder (a
    resumed session runs where it ran), so they can read different homes.
    `entire stream droid` already does this for `FACTORY_HOME_OVERRIDE`
    (`agentrun.LaunchConfig.Env`). Where: `stream/claude` and `stream/pi`
    (`Run`: set `LaunchConfig.Env`).

- **68. Windows: a Pi or Droid session started through a link.** _(Agent contract tests)_ What: find,
    in `Locate`, `Latest` and `List`, a session whose recorded cwd is a
    link (or junction) to a folder of the checkout: resolve the header's
    cwd before checking it is inside the checkout and, for Pi, look in the
    session folder named after it. Why: Windows doesn't resolve links in a
    process's current folder, so pi 1.5.2 and droid 1.8.0 started directly
    (not through `entire stream`, whose `LaunchDir` starts them in the
    resolved folder) in `C:\...\linked`, a link to the checkout, write
    `linked` as the header's cwd, and Pi without `--session` also names
    its session folder after it (`--C--...-linked--`); Droid names its
    folder after the resolved path. A resume by ID, `list` and a
    `--continue` miss those sessions. On Unix the cwd is the resolved path,
    and Claude resolves it on Windows too (its case passes). Found by the
    contract tests' `symlink` case on `windows-latest`, which Pi and Droid
    skip there until this is fixed. Where: `pi` and `droid` (`locate.go`,
    `checkout.contains`), the tests' skips.

- **15. Human check of the interactive TUI.** _(Client robustness)_ What: check permission prompts,
    Ctrl-C and `/resume` under `entire stream claude` behave exactly as
    without it. Why: interactive sessions stream (checked by hand), but these
    interactions were never checked. Where: the plan's phase 7 item; fix in
    `stream/agentrun` (`Launch`) if anything differs.

- **60. "0 of 0 events acked" while events wait.** _(Run summary)_ What: count, in the
    summary of a session left open, the events read but not yet acked from
    the stream itself, not from the saved state. Why: `Status.Summary`
    (`stream/agentrun`) prints `LastAck` of `LastSeq` from the state file, which
    `livestream` saves only on an ack (at most every 15 s, or once 16 MiB wait), a reset, a new
    stream, close or the stream's end. When
    the server refused every send (a local entire-api whose auth was down
    returned 503 throughout), four events waited and the summary read "0 of
    0 events acked", as if there were nothing to send. Nothing was lost:
    the next run resumed the same stream and all four were acked. The line
    before it ("Gave up sending the last events …") says so; the count
    contradicts it. Where: `livestream` (expose the numbered and acked
    counts, or save `lastSeq` when events are numbered) and
    `stream/agentrun` (`Status.Summary`).

- **38. Stream state files are never pruned.** _(Local state)_ What: remove the state of
    closed sessions after a while (e.g. closed and untouched for 30 days),
    at the start of an `entire stream <agent>` run. Delete a session's
    `.json` only while holding its lock, and never delete the `.lock`. Why:
    `.entire/tmp/streams/` keeps a `<session>.json` (a few hundred bytes)
    and an empty `<session>.lock` for every session and subagent ever
    streamed, so it only grows. A lock file can't be deleted safely: a
    process that opened it before the unlink would hold a lock on a file
    that is gone while another creates and locks a new one, so two
    observers would stream the same session. An open session's state must
    stay, since the next run resumes it. Where: `livestream` (a prune of
    the state directory, using `claim` for the lock) and `stream/agentrun`
    (call it from `StartStreaming`). An earlier build's `streaming.json` and
    `streaming.json.lock` in `.entire/tmp/` stay for now: a run of that
    build may still hold the lock, so they can go only once no such run
    can be left (so do its `stream.log`, `stream.log.1` and per-run logs in
    `.entire/tmp/logs/`; nothing removes them now).

- **14. Windows: fake-agent tests.** _(Client robustness)_ What: run the `stream` packages' fake-agent tests
    on Windows (fakes as `.cmd` files or Go helpers). Why: the state locks,
    Droid's folder name, batch file agents and the unit suite work on
    Windows (checked on Windows Server 2025 with real Claude, Pi, Cursor and
    Droid), but the fake agents and `entire` are shell scripts, so those
    tests skip there. Where: `stream/streamtest` (`Script`), and the
    tools' `fakeEntire`.

- **64. Windows: renames over a transcript while it is read.** _(Run summary)_ What: make an
    agent's rename over a transcript wait for the reader instead of failing,
    if the agents need it: first check whether Droid and Cursor replace
    their transcript by rename or rewrite it in place (truncate and write,
    which never conflicts); if by rename, hold a read-handle oplock
    (`FSCTL_REQUEST_OPLOCK`, READ|HANDLE caching, through
    `syscall.DeviceIoControl`, still standard library only) and close the
    file on its break, so the rename waits for the close. Why: Windows
    refuses to rename a file over one another process has open, and
    `sessionsource` has the transcript open while it reads it (it is closed
    between reads). On Windows Server 2025 (e909a31), with a real Droid
    transcript appended every 15 ms: a rename after every append was
    refused 66 and 58 times of 300 (about 20%), a rename every 25th append
    5 of 20; with no observer 0 of 20 and 0 of 50. The 31 of 300 measured
    with 523dcf2 is not a lower rate: that run's stream died about 10 s in
    (a rename racing its reopen, "changed while opening"; 198 of 303
    records), so it held no handle for the rest of the run. e909a31 keeps
    the stream alive through those races (`localfs.OpenRead` tries 4 times,
    a failed reopen is retried), and opens the path no more often per wake
    than 523dcf2, which also reopened it at each end of file to compare
    identities. The stream itself
    stayed whole (303 records folding byte for byte). Droid 1.5.0's Windows
    build renames a temporary file over a session file at least when it
    claims a session for an organization (`renameSync(tempPath,
    sessionPath)`, an error returned, no retry); its header rewrites were not
    traced. graceful-fs (in `write-file-atomic`) retries such a rename,
    Node's plain `fs.rename` doesn't. Where: `sessionsource` (`line`,
    `park`), with the Windows part in a `_windows.go` file.

- **65. Windows: the state file's rename retry.** _(Run summary)_ What: retry a stream
    state file's rename without holding the store's lock, and report a
    real permission error without the retry's 1 s. Why: on Windows a
    rename over a state file another process has open (an editor, a backup
    tool; this repository's readers share deletion and never block it) is
    refused, so `stateStore.rename` retries for up to `renameWait` inside
    `put`, holding `st.mu`, which every session's put and claim share.
    `retryRename` retries every `ErrPermission`: the refusal is
    `ERROR_ACCESS_DENIED`, the same code as a real permission error, so
    narrowing it to sharing violations would not tell them apart.
    Releasing `st.mu` needs the writes of one session kept in order (an
    older entry renamed after a newer one would win). Acks alone are now
    written at most every 15 s per session (`stateStore.put`), so the lock
    is taken for a rename far less often than once per ack. Where:
    `livestream` (`state.go` `put`/`save`/`rename`, `lock_windows.go`
    `retryRename`).

- **67. Cursor's contract test on Windows.** _(Agent contract tests)_ What: run
    `internal/cursor/contract_test.go` on `windows-latest`: a Windows
    `RunTTY` in `agentcontract` that gives cursor-agent a pseudo-console
    (ConPTY: `CreatePseudoConsole` in `golang.org/x/sys/windows`), and a
    Cursor entry for Windows in `agents-nightly.yml` with Cursor's Windows
    installer. Why: Claude, Pi and Droid's contract tests run on Windows,
    but Cursor's needs a terminal, since with `--print` cursor-agent
    ignores `--new-session-id`, and its `RunTTY` uses `script(1)`, which
    Windows lacks. Cursor's Windows naming (its MD5 of the path, the drive
    letter in the projects folder) is checked against a real cursor-agent
    only by hand (follow-up 14). Where: `internal/agentcontract`
    (`run_windows.go`), the Cursor test's `unix` build tag,
    `.github/workflows/agents-nightly.yml`.

- **70. Resume from a saved offset.** _(Client robustness)_ What: resume a stream (`ResetTo` at
    `Open` or a resync) from a saved transcript offset and adapter state
    instead of rereading the transcript from line 1. Why: a resume's cost
    grows with the transcript: `TestResumeCostOnALargeTranscript` reads
    1 MiB to resume after the last event of a 1 MiB transcript and 64 MiB
    for a 64 MiB one (0.05 s without -race on an M-series Mac, about 0.3 s
    with it; a real Claude transcript also pays its adapter and redaction
    per line). Adapter keys are stable only when fed from line 1, so the
    adapter's state would have to be saved, or proved not needed for the
    events after the offset. Where: `sessionsource` (`ResetTo`, `source`),
    the stream state (`livestream`'s entry, or a file of the source's own),
    possibly the CLI's adapters. Then flip `resumeReadsFromTheStart` in
    `internal/sessionsource/perf_test.go`.

- **71. Windows: keep Claude's transcript open between reads.** _(Client robustness)_ What: check
    whether Claude Code ever replaces its transcript (a rename over it, a
    delete and create; e.g. through `write-file-atomic`) and, if it never
    does, set `Transcript.NeverReplaced` in `internal/claude`, as Pi does.
    Why: on Windows a transcript that may be replaced is closed at each end
    of file and reopened at the next wake, about 6 ms per wake with
    Defender and up to 1 s with 50 sessions on 2 cores (windows-test, Pi,
    before Pi kept it open). Claude's transcripts are append-only to the
    stream, but whether its code ever replaces one was not traced, and a
    held transcript would make such a rename fail. Droid and Cursor do
    replace theirs. Where: `internal/claude` (`claude.go`, the
    `sessionsource.Transcript`), checked against a real Claude on Windows.

- **75. Edits spelled through a link outside the checkout.** _(Edited files)_ What: send a
    `files.edited` path that Claude wrote through a link outside the
    checkout (a session launched from `~/link/sub` where `~/link` points at
    the checkout, editing `~/link/sub/a.go`). Why: such a path isn't sent
    today. Only the resolved working folder and the root (as given and
    resolved) place a path, because the launch folder as given differs from
    the transcript's cwd that a resume knows: using it would give
    a launch an event that a resume doesn't, shifting seqs. Relative paths
    and paths under the root are sent either way, except that relative
    paths are not sent when the working folder can't be resolved (removed,
    a broken link): `claude` then leaves `DirResolved` empty rather than
    fall back to the folder as given. So a working folder removed between
    a launch and a resume changes the relative-path events (sent at
    launch, not on resume), and so does one relinked to another folder
    (placed against the new one): the sequence is a pure function of the
    transcript only given the same folder layout. Rare, but a seq shift
    for that stream. Where: `sessionsource`
    (`edits.relPath`), for instance by recording the link's spelling in the
    transcript-derived state (the agent's first absolute path) rather than
    the launch, or by the agent package passing a spelling taken from the
    transcript.

- **76. Claude worktrees outside the checkout.** _(Edited files)_ What: send the edits made in
    a worktree of the repo that is not under the checkout (`git worktree
    add ../other`, or a Claude worktree of another checkout). Why: only
    Claude's own `.claude/worktrees/<name>/` inside the checkout is
    re-rooted (`claude.rebaseWorktree`); a path anywhere else outside the
    root is dropped, so two sessions editing one file through different
    worktrees don't meet. Mapping it needs the worktree list of the repo
    (`git worktree list`), which changes over time, and the events must
    stay a pure function of the transcript. Also: a subagent running with
    worktree isolation has the parent's working folder in its edit hook,
    so its relative paths (Claude's tools use absolute ones) would be
    placed against the parent's folder. Where: `internal/claude`
    (`edits.go`), with the worktree list fixed when the stream starts or
    taken from the transcript.

- **77. A lean live-session listing.** _(Edited files)_ What: ask entire-api for a listing
    without each session's `open` (the stream's `session.open` body,
    verbatim), at least when `touching` is given, or with a field
    selection. Why: an `open` body can be up to 2 MiB and the list holds up
    to 200 sessions, so one answer can run to hundreds of MiB, while
    `entire stream list --live` shows none of it. The client reads at most
    64 MiB of a listing (`livestream.maxListBytes`) and fails beyond that,
    for everyone of the repo, until the large sessions close; it keeps no
    `open` in `LiveSession.Raw`. Where: entire-api's list route
    (`internal/httpapi/live_sessions.go`, `LiveSessionSummary.Open`), then
    `livestream.LiveSessions` (a smaller bound once the server omits it).

- **78. Other agents' edits.** _(Edited files)_ What: `Transcript.Edits` for Droid
    and Cursor; Codex's, Pi's and OpenCode's are done
    (`internal/codex/edits.go`, its file changes; `internal/pi/edits.go`,
    its built-in `edit` and `write`; tools that Pi extensions add under
    other names aren't counted, one replacing `edit` or `write` is;
    `internal/opencode/edits.go`, its edit tools and patches). Why: only
    Claude, Pi, Codex and OpenCode sessions send `files.edited`, so
    `list --live --touching` never finds a Droid or Cursor session. Where: each agent package (an `edits.go` like
    `internal/claude`'s: its edit tools and path fields, its working
    folder); nothing in `sessionsource` or `livestream`.

- **83. Telling the person or the agent while streaming.** _(Edited files)_ What:
    while `entire stream claude` streams a session, tell its
    person (the status log, a desktop notification) and perhaps the agent
    (a note at its next prompt or edit) when another live session of the
    repo edits a file this one edited, once per session and file. Why:
    today the stream sends `files.edited` and `list --live --touching`
    answers when asked, but nothing tells anyone on its own. It is left out
    of this change to be designed together with collaboration and comments
    (people commenting on and talking to each other's live sessions), so
    one model decides who is told what, where and when, instead of a
    heads-up channel that the collaboration design would replace. Telling
    the agent is also the one exception to passive observation and needs
    its own review. PR #47 (and this change's earlier revisions) is the
    prototype to take from: a poller of entire-api's overlaps route (`GET
    …/stream/sessions/{id}/overlaps`, every 10 s and soon after each
    `files.edited`), what was told kept beside the stream state
    (`<state>.heads-up.json`) so a restart doesn't repeat it, desktop
    notifications (argv only, at most one a minute), `--no-heads-up`, and
    for the agent `UserPromptSubmit`/`PostToolUse` hooks passed with
    `--settings` for the run. Its open questions: a root session idle over
    an hour has no overlaps in entire-api's answer while a subagent still
    edits. Where: `internal/stream/agentrun` (the run's background work),
    `livestream` (the overlaps read and what was told), `internal/claude`
    (the agent's note), and entire-api; designed with collaboration and
    comments. The agent can already be asked to check before it edits:
    `entire stream init-agents` puts a guide saying so in the repo's
    `AGENTS.md` and `CLAUDE.md` (follow-ups 95 to 99).

- **95. A per-edit check through hooks, opt-in.** _(Agent guide)_ What: an
    `entire stream init-agents --hooks` that also adds a Claude Code
    `PreToolUse` hook for `Write`/`Edit`/`MultiEdit`/`NotebookEdit` (as
    brain's `init-agents` adds `hook pre-edit`), running the `--touching`
    check on the file about to be edited and giving the agent the answer.
    Why: the guide relies on the agent following it; a hook checks every
    edit. It writes `.claude/settings.json`, so it stays opt-in and needs
    its own review (a second exception to passive observation). Where:
    `internal/agentguide`, a hidden `entire stream` subcommand the hook
    runs. Pi's has been built this way (97: `init-agents --pi`, the
    user's explicit opt-in, writing a project file, not Pi's settings).

- **97. Hooks for the other agents.** _(Agent guide)_ What: the per-edit
    check of 95 for Codex, Droid, Cursor and Pi, through each one's own
    hook or extension mechanism where it has one. Why: 95 covers Claude
    Code only, and Pi needs it most: in live runs Pi (0.70.2, on
    claude-haiku-4-5 and on claude-opus-4-5) had the guide's block in its
    context from AGENTS.md (it quoted it when asked), and with the same
    text passed through `--append-system-prompt`, yet edited a file another
    live session had edited without running the check, every time.
    Claude Code and Codex ran it. Where: `internal/agentguide`, per agent.
    Pi's is done, opt-in: `entire stream init-agents --pi` writes
    `.pi/extensions/entire-stream.ts`, which runs `list --live --json
    --touching` before Pi's `edit` and `write` and asks the user (blocks
    with no UI) when another live session edited the file; `--remove`
    deletes it. Left: Codex, Droid and Cursor; and for Pi, its `bash`
    tool's file changes, a Pi started below the checkout's root (Pi
    loads `.pi/extensions` from the folder it starts in only), and paths
    that differ from a teammate's only in letter case on a case-insensitive
    disk (macOS): the server compares paths exactly, so `SRC/a.ts` and
    `src/a.ts` don't match (the same holds for the guide's check).

- **98. Plugins in the CLI's `entire agent-help`.** _(Agent guide)_ What:
    list installed plugins, with a one-line "when to use", in the CLI's
    top-level `entire agent-help`. Why: an agent reading it today doesn't
    learn that `entire stream` exists unless the repo carries the guide
    (`init-agents`); `entire agent-help stream` already passes through to
    `entire stream agent-help`. Where: entireio/cli,
    `cmd/entire/cli/agent_help_cmd.go`.

- **99. Per-command audience in plugin agent-help.** _(Agent guide)_ What:
    let a plugin's `agent-help --json` say per command whether an agent may
    run it on its own (`entire stream list`, read-only) or should only
    suggest it (`init-agents`, the agent commands). Why: the format has one
    `audience` per plugin, so `entire stream agent-help --json` says
    `user-owned` for the whole plugin while its guide tells the agent to run
    `list --live --touching` unprompted; the guide says so in words for now.
    Where: entireio/cli's plugin agent-help contract
    (`cmd/entire/cli/agent_help_cmd.go`), then `internal/stream/stream.go`'s
    `agentHelp`.
- **100. What a teammate's session is about now, not only how it began.**
    _(Agent guide)_ What: a latest prompt, or a short summary, per live
    session in entire-api's list (and so in `list --live`'s TASK column and
    `--json`). Why: the guide compares only `firstPrompt` with the agent's
    own task, so a session that moved on to another issue, or began with
    something vague ("hi", "continue"), is judged by its first message.
    Where: entire-api's live-session list (the session row keeps
    `firstPrompt` from ingest; a `lastPrompt` the same way, or a summary
    computed server side), then `livestream.LiveSession`,
    `agentrun.ListLive`'s TASK column and the guide
    (`internal/agentguide`).
- **111. Instruction files `init-agents` reads differently from a
    renderer.** _(Agent guide)_ What: treat a lone CR as a line ending
    (CommonMark does; `splitLines`, `eolOf` and goldmark take only LF), and
    refuse a file ending inside a raw HTML block (`<pre>`, `<script>`,
    `<style>`, `<textarea>`, `<?`, `<![CDATA[`). Why: a classic-Mac file
    ending in an open fence, or one ending in such a block, takes the
    appended guide in as code or raw HTML; agents read the raw text, so it
    still reaches them, and both are rare. (111: #41 holds 101-110.) Where:
    `internal/agentguide` (`block.go`).
- **84. Word-by-word Codex streaming.** _(Codex)_ What: stream an agent message as
    Codex generates it, and a command's output as it runs. Why: Codex
    writes each item to its rollout once it completes (a live measurement
    with 0.166.0: within 0.1–0.4 s of the TUI showing it), so the stream
    shows completed messages, as for Claude, Pi, Droid and Cursor. Deltas
    exist only in the app-server protocol (`item/agentMessage/delta`,
    `item/commandExecution/outputDelta`), which needs codex to run on an
    app-server the stream can join (`--remote`): that changes how codex
    runs, and carried most of the earlier design's size and risk. That
    design (`server.go`, `rpc.go`, `protocol.go`, `follow.go`,
    `discover.go`, `adapter.go`, `log.go` and the `codextest` fake, PR #34
    up to `b2f90b4`) is in git history to copy from. Where: `codex`, as a
    second source, only if Codex offers a passive way to observe a running
    session.

- **86. Telling a new Codex session apart.** _(Codex)_ What: identify the session
    `codex` creates without relying on its folder and timing. Why: Codex
    takes no session ID for a new session and saves its rollout only at
    the first prompt. A live run (0.166) showed the race: another `codex`
    in the same folder that prompted first was streamed as ours, ours was
    reported as another session, and when ours exited the other's stream
    was closed while it still ran. Now `codex.Follow` takes the first new
    first file of the day folders from the launch day's on whose
    `session_meta` names the launch folder, is a terminal TUI's (originator
    and source) and whose ID (a UUIDv7) was made after launch (5 s slack);
    and when it appears, `internal/stream/codex`'s `otherCodex` (`ps`, then `lsof` or
    `/proc/<pid>/cwd`) looks for another interactive `codex` in the folder,
    not this run's descendant: if there is one, nothing is streamed and the
    terminal says why. What is left: a `codex` the check doesn't see (its
    folder unreadable, so the check fails and the log says so; a binary not
    named `codex`; one that runs elsewhere but saves sessions with this
    folder as cwd) whose session is made after ours was launched and
    prompted first is still taken for ours; and an idle `codex` left open
    in the folder makes every new session there refused. Where: `codex`
    (`Expect`, `discover`), `internal/stream/codex` (`otherCodex`); better, a session
    ID option or the TUI's PID in `session_meta` if Codex adds one.

- **88. Codex's resumed-session logs are never cleaned up.** _(Codex)_ What: remove
    old logs from `.entire/tmp/codex/`. Why: a session saved in more than
    one file (Codex 0.156's continuations; 0.166 appends to one file, which
    is read in place) is streamed from `<id>.redacted.jsonl`, which grows
    with the session and stays after it ends; it holds the session's lines
    redacted, so it is only disk, and a run writes it again from the files,
    so it is never needed between runs. An unredacted `<id>.rollout.jsonl`
    an earlier build left is removed only when its session is streamed
    again. Where: `codex` (or `agentrun`, as `RunLog` prunes the status
    logs, keeping a session being streamed by its lock record): remove a
    log, and any `<id>.rollout.jsonl`, whose session no run holds.

- **89. Compressed (`.zst`) Codex sessions.** _(Codex)_ What: stream a session whose
    rollout Codex compressed (`rollout-…-<id>.jsonl.zst`), and resume one
    under `entire stream codex`. Why: Codex compresses inactive rollouts,
    and `entire stream codex -- resume` refuses them
    (`codex.ErrCompressed`: resuming the session with plain `codex`
    restores the `.jsonl`); `resume --last` and `list` skip compressed
    sessions, so if the folder's newest session is compressed, `--last`
    resumes the newest plain one (the status names it) where codex's own
    `--last` might pick the compressed one: check against a live Codex. Streaming one needs the zstd reader on the whole file, and a
    compressed file doesn't grow. Where: `codex` (`LocateRollout`,
    `Latest`, and `Resume` waiting for Codex to restore the file).

- **90. Check `entire stream codex` against a live Codex.** _(Codex)_ Done in part
    (0.166.0, 2026-11-06): the TUI hands its sessions to Codex's managed
    daemon (auto-updated to 0.167.0), whose rollouts say source `vscode`,
    originator `codex-tui`, and `session_meta.cwd` the launch folder with
    links resolved; a new session's stream MATCHed `--check` exactly;
    `resume <id>` appended to the same file; `resume --last` picked the
    same session codex did; `attach` (since removed) MATCHed. Again on 0.167.0
    (2026-11-16, after the port to `internal/stream/codex`): a new
    session, `resume <id>` and `attach` MATCHed; `/quit` mid-turn left the
    turn running in the daemon, which the stream then closed early on
    (26 of 29 messages), so a turn running at exit is now drained
    (`lineScan`). Left: a session started
    before midnight and first prompted after; `/new` (0.166 asks where the
    new conversation should run first) creating a new first file; a session
    resumed with a continuation file under `entire stream codex`; and the
    other-codex check (`otherCodex`) against real TUIs and the daemon on
    macOS and Linux. Where: `codex` (`Expect`, `discover`, `Latest`),
    `internal/stream/codex` (`otherCodex`).

- **91. Checkpoints and a resumed Codex session's continuation files.** _(Codex)_ What: check that the CLI's Codex checkpoints hold every turn of a
    resumed session. Why: Codex 0.156 saves a resumed session's new turns
    to `rollout-…-<id>_<window id>.jsonl`, not to `rollout-…-<id>.jsonl`;
    the CLI finds a session's file by the glob `rollout-*-<id>.jsonl`
    (`ResolveSessionFile`), which never matches a continuation, and
    `transcript.Convert` reads one file. `--check` against the first file
    was 6 messages short of the stream's 8, and the files' concatenation
    matched. Where: entireio/cli `cmd/entire/cli/agent/codex/codex.go` and
    `transcript.Convert`'s callers: read the session's files in order, as
    the stream does.

- **92. Usage after a Codex resume.** _(Codex)_ What: keep showing each call's usage
    after a session is resumed. Why: a resumed session's totals start
    again from zero; the CLI's `codexUsageTracker` halts usage on a
    counter going down, and the adapter halts with it, so the resumed
    calls show no usage, live and stored alike. Where: entireio/cli
    `transcript/codex_usage.go` (reset the baseline at a continuation's
    `session_meta`).

- **93. The dispatcher's filtered environment and Codex.** _(Codex)_ What: decide
    whether `entire stream codex` should see the variables plain `codex`
    sees. Why: Entire's plugin dispatcher passes only an allowlist
    (`pluginEnvAllowed`: `PATH`, `HOME`, `TERM*`, locale, proxies,
    `ENTIRE_*`, `XDG_*`, … and what `ENTIRE_PLUGIN_ENV` names), so
    `CODEX_HOME`, `OPENAI_API_KEY`, `CODEX_*`, `EDITOR` and tools'
    variables don't reach codex, while a plain `codex` in the same shell
    has them. The README and the spec ("Flags and environment") say how to forward them. Where: entireio/cli
    (`cmd/entire/cli/plugin_env.go`: an allowlist per plugin, or the whole
    environment for an agent wrapper).

- **94. Streams recorded from the app-server restart once.** _(Codex)_ What: nothing
    to do unless it matters to someone. Why: a stream recorded by the
    earlier, app-server-based `entire stream codex` (format tag
    `codex-daemon`) is not resumed by the rollout path (`codex-rollout/3`),
    whose events differ: its next run starts a new stream that sends the
    whole transcript. So does one recorded from the rollouts before file
    changes were sent as `files.edited` (`codex-rollout`), or before
    subagents were sent as `subagent.spawned` (`codex-rollout/2`). Where: `codex` (`formatRollout`).

- **101. Verify a streaming reply against real OpenCode.** _(OpenCode)_ What:
    run `entire stream opencode` (1.18 and 2.2) with a working model and
    check a long reply streams as it grows (replacements, no duplicates),
    and export time and CPU on a long session (one export a second at most,
    while the database changes for any session). Why: the live runs against
    a local entire-api (1.18.33 and 2.2.6) checked a new session,
    `--session`, `--continue`, undo and redo while streaming, an undo while
    nothing streamed, close, and that 2.2.6 accepts `session list
    --standalone --max-count 1000` and its TUI writes the same
    `opencode.db`, each matching `stream-replay --check`; but no model login
    worked then, so every reply was an error message. Where: a manual run;
    fixes in `opencode`.

- **102. OpenCode session logs pile up and grow.** _(OpenCode)_ What: prune
    old `.entire/tmp/opencode/` logs and the subagent folders
    `<root>.subagents/` (as the status logs are, keeping those
    of sessions being streamed and those whose stream is open), and bound a
    log's growth. Why: a message is written again whole each time it changes
    (at most once a second while it streams), so a long reply with large
    tool output can write it many times; the log is kept for a later run to
    resume from, and `list` shows OpenCode's streamed sessions from it.
    Where: `opencode` (store) and `stream/agentrun` (`pruneLogs`).

- **103. An OpenCode session log lost while its stream is open.**
    _(OpenCode)_ What: start a new stream when the log is gone but the
    stream state is not (a root's, and one in the subagent folders
    `<root>.subagents/`). Why: a new log, rebuilt from the latest export,
    gives fewer and different events than the stream sent (the superseded
    snapshots are missing), and `sessionsource` treats the log as
    append-only: a shorter one is `ErrTranscriptShrunk` (a new stream, which
    is right), but one rebuilt longer than what was acked resumes inside
    different events. Where: `opencode` (`Follow`: a missing log with an
    open stream state means a new stream), with `livestream` exposing the
    saved state per session.

- **105. What OpenCode's contract test leaves out.** _(OpenCode)_ Done:
    `internal/opencode/contract_test.go` (`mise run test:agents`, and a
    nightly job each for the latest OpenCode 1.x and 2.x) runs the real
    `opencode run` in each checkout case (a subfolder and a link
    included) and checks the version read, `db path` / `debug paths db`,
    `session list`, the export's shape, and that `Expect` and `Follow` take
    the new session, with and without a relative `OPENCODE_DB`, and
    `TestContractSubagent` that a running `task` call (OpenCode 2's
    `subagent`) names its subagent, whose export names the root as its
    parent, and that the CLI's adapter links the completed call to it
    ([docs](agent-contract-tests.md)). What is left: the terminal UI's
    session (the test runs `opencode run`, which writes to the same
    database), an absolute `OPENCODE_DB`, a build of another release
    channel (`opencode-<channel>.db`, which only such a build can show),
    and OpenCode on Windows and macOS in the nightly. Why: the stream
    command runs the terminal UI, and a Windows user's paths go through
    the same commands untested. Where: `internal/opencode/contract_test.go`
    (the UI in a pseudo-terminal, as Cursor's `RunTTY`) and
    `.github/workflows/agents-nightly.yml`.

- **115. Resuming a session still open in its agent.** _(Commands)_ What:
    have `entire stream <agent>:<id>` (and `entire stream <agent> --
    <resume>`) refuse when an agent process still has that session open.
    Why: `list`'s `stopped` means only that no stream holds the session;
    an agent started without entire stream (or one left running after an
    earlier stream stopped) may still write it, and resuming launches a second
    agent on the same transcript. The list's hint says so for now. Where:
    each agent's command package (a process check like Codex's
    `otherCodex`), before launch.

- **169. `list` leaves out a root's subagents.** _(OpenCode)_ What: count
    a root's subagents' unacked events in `list`'s counts, and show a
    subagent's failed export in its root's transcript status. Why: `list`
    shows root sessions only and reads only the root's stream state and
    log, so a root whose subagent still has events to send, or whose
    subagent's last export failed (`<child>.export-failed`), shows as all
    sent. Codex's `list` likewise reads only the root's stream state.
    Where: `internal/stream/list.go` and each agent's `List`
    (`opencode.List`: the child folder; `codex.List`: the subagents'
    stream states, `<root>:agent:<thread>`).

- **121. A nested subagent's failed first export isn't retried after its
    launcher's last export.** _(OpenCode)_ What: retry a subagent whose
    first export (or start) failed on the next change, not only when its
    launcher names it again. Why: a subagent is followed only from its
    launcher's export (`adopt`), and one that failed isn't tracked, so
    only that export names it again; the root is exported on every change, but a
    subagent launcher, once final-exported, isn't exported again until it
    is active again, so its failed subagent is never streamed. Where:
    `opencode` (`follow.go`, `follow`: keep the failed ones, with their
    launcher, to try on the next change).

- **124. What the subagent tests leave out.** _(OpenCode)_ What: test, at
    the ingest level, an undone launching message in the middle of a run;
    resuming a half-streamed subagent through the command (nothing lost or
    duplicated, and an identical seq 1 when its `session.open` was never
    acked); `--unstreamed` showing the root only; and a `metadata.background`
    call from a real OpenCode. Why: the unit tests of `internal/opencode`
    cover these with the fake `opencode`, not through the command and the
    `httptest` ingest, and no real OpenCode has run a background subagent
    under test. Where: `internal/stream/opencode` (`opencode_test.go`) and
    `internal/opencode/contract_test.go`.

- **129. A finished OpenCode subagent changed between task calls.**
    _(OpenCode)_ What: stream, during the run, a change to a finished
    subagent that no new task call names (the user switches into the child
    session in OpenCode and prompts it, or reverts in it), e.g. by reading
    which sessions the database change touched (`session list`'s
    `updated`) and exporting those. Why: a finished subagent is exported
    again only when a launcher's new call names it, or once more at the
    end (within the final flush's 5 s); such a change shows only at the
    end, or not at all past that time. We have not confirmed OpenCode
    lets a user do this (tests never run real OpenCode). Where: `opencode`
    (`follow.go`, `look` and `due`; `cli.go`'s session list).

- **161. A resumed Codex subagent's continuation isn't followed.**
    _(Codex)_ What: follow a Codex subagent's continuation files
    (`rollout-…-<thread>_<window id>.jsonl`, which Codex saves when a
    subagent is resumed), as the root's are, through a redacted log of its
    files' lines. Why: only a subagent's first file is located and
    streamed, so the turns Codex saves to a resumed subagent's
    continuation are missing from its stream, which ends with the root as
    if complete.
    The same holds when a resumed root re-activates a subagent of an
    earlier run (the resumed root sends it a message): its
    spawn record is old, its first file is found and streamed again from
    its stream's last ack, but its new turns, saved to a continuation,
    are not. Where: `codex` (`subagents.go`: `locateChildIn`, `startChild`;
    a `rolloutChain` per subagent, as `rollout_follow.go` keeps the
    root's), with a contract test that resumes a subagent, and one that
    resumes a root whose subagent is then messaged again, to see where
    Codex saves their next turns.

- **162. A Codex subagent stopped by the item-path guard is left open.**
    _(Codex)_ What: close a subagent's stream without reading on, when its
    rollout turns out to take the item path after its stream started.
    Why: a subagent streams with the response_item adapter from its
    start, before its first turn decides its path, so what was sent before
    the decision used that adapter; the guard (`itemPath`) then stops the
    stream so nothing more is, which leaves it open: the viewer shows it
    live with nothing following it. Closing it needs a way to end a
    `sessionsource.Session` without reading on (`Ended` and `Flush` send
    what the transcript has first, through the wrong adapter). Where: `sessionsource` (an end
    that sends only `session.close`), then `codex` (`subagents.go`,
    `itemPath`); or, better, an item-path adapter for subagents once a
    Codex writes them so.

- **163. The Codex root follower's read-failure lines alternate.**
    _(Codex)_ What: say "can't read its saved file for now" and "its saved
    files can be read again" once each per failure. Why: while the rescan
    for continuations fails to read (a day folder unreadable, say) but the
    session's files sync, each tick's rescan reports the failure
    (`readError` sets `unread`) and the next sync clears it
    (`copyChain` and `startStream` report it readable again), so the two
    lines alternate every second in the log. On `main` too, before
    subagents. Where: `codex` (`rollout_follow.go`: `fire`'s rescan, a
    separate flag for the rescan's failure from the files' own).

- **166. A Codex subagent's file rewritten in place mid-read is read on.**
    _(Codex, sessionsource)_ What: check a subagent's `session_meta`
    before every read, not only at each open. Why: every open its stream
    makes checks it (`openChild`), and a rewrite seen at the file's end
    (`checkTail`) starts a new stream, whose open fails, so the stream
    stops; but a file truncated and rewritten in place, longer, while the
    stream is mid-read (a backlog larger than a batch, a send in flight)
    is read on from the stream's offset through the handle it holds, with
    no open, until the follower's own check (`reverified`, at the file's
    next change) stops it. Codex only appends, so this takes a rewrite
    no Codex makes. Where: `sessionsource` (a `Transcript` hook run
    before each read of a held file, or `checkTail` at every read as
    `RewritesInPlace` does, without its replay), then `codex`
    (`subagents.go`, `startChild`).

- **167. A subagent never streamed still gets its launcher's card.**
    _(Codex, Claude, OpenCode, sessionsource)_ What: send no
    `subagent.spawned`, or one marked not streamed, for a subagent the
    follower won't stream. Why: the CLI's adapter makes the cards from the
    launcher's transcript (the spawn call), before and apart from what the
    follower decides, so a Codex subagent refused for its parent, written
    only after codex exited, or named by a fork's copied spawn records
    gets a card whose `childSessionId` never has a stream; the viewer
    links to a session that never exists. The same holds for Claude and
    OpenCode subagents (120 is OpenCode's refusals). Where:
    `sessionsource` (a `SubagentNaming` hook the follower answers, to
    withhold or mark a card for a child it won't stream, the card held
    until it decides), then `codex` (`subagents.go`), `claude` and
    `opencode`; or entire-api and the viewer, showing a card whose child
    never streamed as "not streamed".

- **168. A resume streams a Codex subagent closed before again in full.**
    _(Codex)_ What: skip a subagent whose stream is already closed on the
    server when a resumed root finds it again. Why: on a resume the spawn
    records are read from line 1, so every subagent of the earlier runs is
    tracked and started again; a closed stream isn't resumed
    (`livestream` starts a new one from seq 1), so its events are sent
    again in full and it is closed again. The stored result is right, but
    the viewer shows the subagent live again for a moment, and the
    closing line counts its events as delivered (as "N resent": the
    closed stream's events but its `session.close`; a new stream started
    for another reason, a format change or a transcript rewritten, says
    none resent, as its events aren't the earlier stream's). Where: `codex` (`subagents.go`, `startChild`: ask the stream
    state, through `Config`, whether the child's stream is closed, and
    leave it unstarted, said once, unless its file grew since), with
    `livestream` telling a closed saved stream (`ReadSaved` has it).

- **173. `--detach` returns before the first ack.** _(Command shape)_ What:
    have `DetachAttach` wait, bounded, for the worker's first ack (the
    worker writes a second line on its startup pipe before closing it), or
    reword its message to "started in the background". Why: foreground
    attach now says `entire stream: streaming` only once the server has
    the session (cli#3392), but the agent guide's `attach --detach` still
    reports success at the `ok` line, before any ack; the worker only logs
    it. Where: `stream/agentrun` (`Attach`, `DetachAttach`),
    `internal/agentguide` (the guide's wording).

- **174. OpenCode can say streaming before its first export is sent.**
    _(OpenCode)_ What: start OpenCode's root stream after its first export
    has filled the log, or have the delivered `Flush` wait for it. Why:
    `opencode` `follower.open` creates an empty log and starts the stream,
    and only then `exportTracked` exports into it, so on a first attach the
    first `Flush` can resolve on `session.open` alone; the plugins show
    `streaming` about one export early. Where: `internal/opencode`
    (`follow.go`: `start`, `open`, `exportTracked`).

- **177. Prove the Devin stream with Devin itself.** _(Devin)_ One session on
    Linux reached Entire's server, read back through the API. What: with a
    Devin login, run `entire stream devin` (new, `--resume`, `--continue`,
    `--print`) on Linux, macOS and Windows, see the stream on
    entire.com, and add a contract test (`internal/devin/contract_test.go`). To check: the folder recorded for a
    session launched in a subfolder or through a link; the unit of
    `sessions.last_activity_at`; a compacted session; `/new`, `/fork` and a
    revert; when Devin changes the folder of a session resumed in another
    repository, before or after its first message there, and whether one
    session can be open in two repositories at once; the
    background daemon, which may write after `devin` exits.
    Why: everything was built on two recorded turns and tested with a
    stand-in. Until then the README says experimental. Where:
    `internal/devin`, `internal/stream/devin`.

- **178. What the Devin stream leaves out.** _(Devin)_ What: attaching to a
    running session and what was said before a resume, which need proof of
    where each message was written (as entire-agent-devin gets from the
    repository's hooks); Devin Desktop's sessions; subagents as
    child sessions; edits by `notebook_edit` and `apply_patch`;
    `DEVIN_SESSION_STORE=files`; following `/new` or `/resume` within a run (it says
    so when it ends);
    `list` telling that a streamed session changed since its last run; and
    `stream-replay --check`, which needs a Devin adapter in the CLI. Why: none
    was recorded, or the CLI has no counterpart. Where: `internal/devin`.

## Low

Edge cases, checks and tidying.

- **16. Pin a CLI release tag.** _(Dependencies, release and cleanup)_ What: `go.mod` pins
    entireio/cli#3343's merge on `main`
    (`transcript.NewCodexResponseRolloutAdapter`, for Codex's subagents),
    after the nightly `v0.13.8-nightly.202612110619.1cbf12a83`, which
    includes
    `v0.13.7-nightly.202612040616.f95c480b1`, the first with
    entireio/cli#3278 (turn anchors: `anchor` records from the Claude, Pi
    and Codex adapters; it includes #2953, the Codex rollout adapter and
    `CodexItemRolloutDecider`, #2904, the Pi adapter, and #2858, #2859 and
    #2862, per-call usage and model on the Claude, Codex and Pi records).
    Pin the first release that contains it. Why: a nightly names
    a build of `main`, a release a tested one. A pseudo-version pin must
    stay on its repo's default branch: `mise run lint:pins` (run by `mise
    run lint` in CI) fails otherwise. Where: `go.mod` (the format string
    includes the CLI version, so streams restart once), checked with
    `stream-replay --check`.

- **116. `stream-replay --check` once entire-api folds anchors.**
    _(Dependencies, release and cleanup)_ What: change the check's anchor
    rule when entire-api pins a CLI that knows the `anchor` op. Why: the
    stream sends `anchor` records since the CLI bump to
    `v0.13.7-nightly.202612040616.f95c480b1` (entireio/cli#3278), and
    entire-api (change 1054) stores them without folding them, so the check
    leaves anchor-only keys out of creation order and `messageCount`, as
    the server does. A server that folds anchors gives them a position and
    counts them (and may render them), and the check would then report a
    mismatch on every anchored session. Where: `tools/stream-replay`
    (`expect`, and the `httptest` model's ingest in `check_test.go`),
    and the spec's "When a snapshot matches a transcript".

- **62. Agent arguments read without the agents' option tables.** _(Command shape)_ What:
    watch for the cases the session options are misread in, now that each
    agent command reads only those options (`--resume`, `--session-id`,
    `--continue`, Pi's `--session`, …) as whole arguments, and passes the
    rest on unread. Why: the tables of every agent's options (which of them
    take a value, grouped short options, the subcommands) were copied from
    one version of each agent and nothing checked them when it changed;
    they are gone. What they caught and is now passed on: a value of
    another option that looks like a session option (`-p --resume`, Pi's
    `--name -c`, Claude's `--append-system-prompt -c`) is taken for it;
    Claude's grouped short options (`-pc`) aren't read (claude refuses
    them itself, since the `--session-id` added for a new session goes
    with neither `-c` nor `-r`); Claude and Droid refuse `-r<id>`, Droid
    and Cursor `-w<path>`, Cursor an argument right after `resume`, and Pi
    its subcommands; Droid's `exec` and subcommands, and Cursor's
    `--print`, `--cloud`, `--background`, `-v` and subcommands, run, and
    the stream finds no session (or, for `--print`, a non-interactive
    one); `resume` is Droid's and Cursor's subcommand only as their first
    argument. Where: `stream/claude`, `stream/pi`, `stream/droid` and
    `stream/cursor` (`args.go`), if a case matters in use; item 63 is the
    redesign that would retire them.

- **23. Spawns in the replay tool.** _(Subagents)_ What: have `tools/stream-replay` set
    `Subagents` and `--check` compare the snapshot's `subagents` list with the
    transcript's `result.agent.id`s. Why: replays send no `subagent.spawned`
    today, so the contract check doesn't cover it. Where:
    `tools/stream-replay` (`main.go`, `check.go`).

- **33. `pi.Latest` reads at most 16 384 entries of a folder.** _(Pi)_ What: find the
    newest session of a larger folder. Why: it reads the folder's first
    `maxFolderFiles` entries in directory order and picks the newest of
    those, so with more files `--continue` can pick an older session than
    Pi does. Where: `pi` (`Latest`).

- **47. `droid.Latest` picks by modification time.** _(Droid)_ What: pick what `droid
    --resume --last` picks. Why: `Latest` takes the most recently written
    non-Worker file of the folder (of its first 16 384 entries, as `pi`'s,
    item 33); Droid's own rule may differ (it is given the chosen ID, so it
    can't pick another, but it may not be the one the user meant). Where:
    `droid` (`Latest`).

- **49. `droid.List` keeps a folder's first 16 384 entries, not its newest.** _(Droid)_
    What: list the newest sessions of a large session folder. Why: `scan`
    cuts each folder's listing at `maxFolderFiles` entries in directory
    order before `List` sorts newest first, so with more entries `entire
    stream list` can leave out the newest sessions; and Droid writes an
    `<id>.settings.json` beside each `<id>.jsonl`, so the bound is about
    8 000 sessions, not 16 384 (`Locate` refuses such a folder instead, and
    `Latest` has the same cut, item 47). Where: `droid` (`scan`, `List`,
    `Latest`): read the whole listing, keeping only the newest files.

- **59. Folders past 16 384 entries.** _(Cursor)_ What: make `--continue` and
    `Expect` exact in a folder with more than 16 384 chats or session
    folders: read the whole bucket
    (bounded some other way, or refused, as `eachBucket` does past
    `maxBuckets`). Why: `chatsIn` and `place.dirs` read at most
    `maxChats` / `maxKnown` entries in directory order, not by time, so
    past that `Latest` can resume a chat other than Cursor's newest, and
    `Expect` can miss an existing transcript folder of the ID (its chat
    is still found) and remember too few known folders, so the end
    report may name an old session as new. Where: `cursor` (`chatsIn`,
    `Latest`, `Expect`, `place.dirs`).

- **46. Droid's `--settings` and `FACTORY_HOME_OVERRIDE`.** _(Droid)_ What: check that a
    runtime settings file can't move the sessions folder, and whether the
    `entire` dispatcher forwards `FACTORY_HOME_OVERRIDE`. Why: `--settings`
    is passed through on the belief that it only merges runtime settings;
    if the dispatcher filters the variable out, `droid` and the observer
    still agree (neither sees it), but not with a `droid` run outside
    `entire`. Where: `stream/droid` (`chooseDroidSession`, the spec's "The other agents' commands").

- **48. Droid's `btw` side sessions.** _(Droid)_ What: decide whether to stream the
    `btw` forks Droid keeps in `sessions/btw/`. Why: they are not in
    the launch folder's session folder, so they are neither followed nor
    listed. Where: `droid`.

- **51. Rewrites within a turn.** _(Cursor)_ What: check, with a real session, how often
    Cursor rewrites the whole transcript: at each turn's start (seen), on
    `--resume` and compaction (from its code), or at each step (if the last
    message's blob ID changes, the writer rewrites everything). Why: each
    rewrite makes `sessionsource` replay the transcript from line 1, which
    is cheap per turn but grows with the session if it happens at each
    step; a rewrite that changes an earlier line (compaction, rewind,
    `--resume` by a Cursor that writes the lines differently) starts a new
    stream. Where: a real session (watch the file's size and inode through
    a turn with tool calls), then `sessionsource` if replays are frequent
    (hold back a trailing `turn_ended` line instead of replaying).

- **52. Cursor IDE sessions and chats without a meta.json.** _(Cursor)_ What:
    verify a Cursor IDE session's exact checkout folder from the IDE's own
    session store (rather than the lossy `folderName` of the projects folder),
    and handle CLI chats whose `meta.json` is missing outside the checkout
    root's bucket. Done: `List` and `LocateAttach` (`entire stream attach
    cursor:<id>`) now discover Cursor IDE transcripts directly in the checkout
    root's projects folder (`projects/<folder>/agent-transcripts/<id>/<id>.jsonl`),
    while `Locate` (`entire stream cursor -- --resume`) stays CLI-only since
    `cursor-agent` requires a `chats/` `store.db`. Why: the transcript itself
    has no folder header, and `.workspace-trusted` appears to be written by
    `cursor-agent` rather than the IDE (unverified for IDE-only folders), so
    two paths that collide under `folderName` (non-ASCII or punctuation mapped
    to `-`) cannot be told apart reliably without the IDE's own session store,
    and Cursor rebuilds a missing CLI `meta.json` from `store.db`, which this
    package doesn't read. Where: `cursor` (`List`, `Locate`, `LocateAttach`),
    with the IDE's own session store.

- **56. Verify the rest of the design against a real Cursor.** _(Cursor)_ What: check
    that `--add-dir` doesn't change the projects folder, and `--resume <id>`
    from another folder of the checkout. Why: the design comes from
    cursor-agent 2026.10.19's code and file metadata, and the tests use a
    fake. Done: a manual run on 2026-10-27 (cursor-agent 2026.10.19) showed
    that `--new-session-id` names an interactive session (so `Follow`
    streams that ID only) and that the rewrite at the second turn kept one
    stream (`stream-replay --check` matched apart from item 58); the
    nightly contract tests check that `CURSOR_DATA_DIR` moves the
    transcripts and the folder of a symlinked checkout. Where: a manual run
    (or a contract test case); fixes in `cursor` or `stream/cursor`.

- **58. Messages with several text blocks flatten differently.** _(Cursor)_ What: make
    `stream-replay --check` and entire-api's live snapshot flatten a
    message's text blocks the same way. Why: the checker joins them with
    a blank line (then collapses whitespace), the snapshot concatenates
    them with nothing between, so a Cursor reply written as two text
    blocks reads `[REDACTED]done …` on the server and `[REDACTED] done …`
    in the check; the streamed blocks themselves match `Convert`. Where:
    `tools/stream-replay` (`check.go`), or entire-api's snapshot text.

- **72. Windows: a transcript kept open and renamed away.** _(Rewrites)_ What: see a
    transcript kept open between reads (`NeverReplaced`) that was renamed
    to another name, e.g. by comparing the handle's final path
    (`GetFinalPathNameByHandle`) with the transcript's. Why: its link count
    (`samePath`) shows a delete or a POSIX rename over it, but not a rename
    of it elsewhere with a new file then created at its path: the source
    would read on in the moved file. Pi never does that; nothing else is
    expected to. Where: `sessionsource` (`park_windows.go`; the path would
    have to come with the `Transcript`).

- **73. Windows: Pi's transcript held if Pi starts renaming over it.** _(Pi)_ What:
    recheck Pi's session writes on each Pi upgrade, and drop
    `NeverReplaced` in `internal/pi` if Pi ever replaces its session file
    by a rename (e.g. `write-file-atomic`). Why: on Windows Pi's transcript
    is kept open between reads, and a rename over a held file fails in the
    writer (windows-test, 4f0fb6b: Node `renameSync` EPERM, the stream read
    on in the old file); Pi 0.x appends (`appendFileSync`) and rewrites in
    place (`openSync(file, "w")`), both checked to stream whole. Where:
    `internal/pi` (`follow.go`), Pi's `dist/core/session-manager.js`.

- **79. Branches.** _(Edited files)_ What: name each session's branch in
    `list --live`. Why: transcript records carry no branch, so two sessions
    on different branches touch a file as if on one, and the list can't
    say whether that matters. Where: `session.open` (`sessionsource`, a
    format bump) or the server's own lookup, then `internal/stream/agentrun`
    (`listlive.go`).

- **80. Shell-command edits.** _(Edited files)_ What: count files changed by `rm`, `mv`,
    `sed -i` and editors run through a shell, by any agent. Why: only the
    agents' edit tools count (Claude's `Write`/`Edit`, Codex's
    `apply_patch`), so a file rewritten by a shell command is not in
    `files.edited`, and `list --live --touching` (and so the agents' guide,
    `init-agents`) finds nothing for it: seen in a live run where one agent
    edited with `sed -i` and the other's check came back empty. Where: an
    agent-side parser in each agent package (`internal/claude`,
    `internal/codex`), behind `EditNaming`, deterministic from the
    transcript (a format bump); or, coarser, the stream comparing `git
    status` before and after each shell command.

- **81. `files.edited` in the replay tool.** _(Edited files)_ What: have `tools/stream-replay` set
    `Edits` (the root and working folder from flags) and `--check` compare
    the server's stored paths (`stream_session_paths`) with the
    transcript's edits. Why: replays send no `files.edited` today, so the
    contract check doesn't cover it; only unit tests and the local
    end-to-end run do. Where: `tools/stream-replay` (`main.go`, `check.go`).

- **82. Case-insensitive filesystems.** _(Edited files)_ What: fold path case on macOS and
    Windows checkouts, or let the server match paths without case. Why:
    `Src/A.go` and `src/a.go` are one file there but two paths here, so
    two sessions spelling it differently don't meet. Where:
    `sessionsource` edits (`edits.editPath`, a format bump) and
    `agentrun.ListLive`'s `--touching` paths, or entire-api's path
    match.

- **106. A change made while a confirming OpenCode export ran.**
    _(OpenCode)_ What: a cheaper and exact change signal. Why: a change of
    the session made while `opencode` ran is taken for the run's own (the
    database's state when it exited is the baseline). An export that changed
    something is followed by 10 s of exports every 2 s, and one that changed
    nothing while the database changed under it by one confirming export; a
    write landing during that confirming export (which asks for no other, or
    opencode's own touch would loop) waits for the session's next change or
    the export at the end. The fingerprint is shared by the root and its
    subagents, so a write to one session landing while another's export
    runs waits the same way when that export is a confirming one or itself
    changed something (only the session that changed is exported again).
    Nothing is lost; the session lags until its next change or the end.
    Where: `opencode` (`follower.look`, `take`): OpenCode's own
    `time.updated` of each session, via `session list` (roots only: a
    subagent's from its export).

- **107. OpenCode's other modes.** _(OpenCode)_ What: stream `opencode run`,
    `mini`, `--server` (OpenCode 2), a project path, and `-s <new id>`
    (OpenCode 2 creates a session of a given ID, which would let a new
    session be known before launch, as Cursor's `--new-session-id`). Why:
    all are refused or unsupported: `run` and `mini` take other arguments,
    `--server` may keep sessions elsewhere, and a project path runs opencode
    in another folder. Where: `stream/opencode` (`chooseOpenCodeSession`)
    and `opencode` (`Expect` with a given ID).

- **108. `--pure` for the OpenCode exports.** _(OpenCode)_ What: run
    OpenCode 1's `export` with `--pure` (no external plugins). Why: an
    export loads the project's plugins, the CLI's Entire plugin among them;
    it fires no hooks for an export today, but a passive observer should
    load none. Not done because yargs is strict and older 1.x versions may
    lack `--pure`. Where: `opencode` (`exportArgs`, with a fallback).

- **109. OpenCode's output files on Windows.** _(OpenCode)_ What: keep an
    `opencode` run's output off the disk on Windows too (a file opened with
    delete-on-close, `FILE_FLAG_DELETE_ON_CLOSE`, or one marked for deletion
    while open). Why: where a Windows file system refuses to unlink an open
    file (CI's runners allow it: Go opens files with delete sharing), the
    unredacted export sits in `.entire/tmp/opencode/opencode-output-*`
    while the run lasts (at most 30 s), and one a killed process left stays
    until the next run in that checkout removes it (once it is older than
    two command timeouts). Unix and macOS unlink it at once. And who can
    read it: Go ignores 0600 and 0700 on Windows, so the file takes the
    checkout's access rules, which may let other local users read it,
    where `%TEMP%` was the user's own (an ACL of the user's only, or the
    user's own temporary folder for this file alone, would fix both).
    Where: `opencode` (`outputFile`, a `_windows.go` file of its own).

- **110. OpenCode 1.2.x's one-time migration cut short.** _(OpenCode)_
    What: run nothing of OpenCode 1 under a time limit while
    `<data>/opencode.db` is missing, or wait for its migration. Why:
    OpenCode 1.2.x (gone by 1.19) migrates its old JSON sessions into the
    database before any command when that file is missing, creating the
    file as it starts; a run killed by a time limit rolls the migration
    back but leaves the file, so OpenCode never migrates again and the old
    sessions are lost to it. `FindDatabase` no longer asks `db path` then,
    but `session list` (30 s, for a new session or `--continue`) and the
    exports still may run first, before the user's own `opencode` did.
    Where: `opencode` (`run`, `sessions`), `stream/opencode` (`Run`).

- **112. Stream state git tracks.** _(Stream state)_ What: leave out, or
    refuse, the files of `.entire/tmp/streams/` (and the rest of
    `.entire/tmp/`) that git tracks, as `entire stream opencode` refuses
    tracked OpenCode session logs. Why: the state folder is kept out of git
    by `ExcludeState`, but a file committed there anyway is checked out
    for whoever clones the repository: a planted state can make `list`
    show a session as streamed from the checkout, or a run try to resume a
    stream ID that isn't the user's (entire-api refuses another user's
    stream, so no content goes astray, but the run starts a new stream
    after a refusal). OpenCode's logs are the one state whose content is
    streamed, so they are refused first. Where: `agentrun` (`ReadSaved`,
    `StartStreaming`, with `Tracked`).

- **113. An `entire` CLI that kills the plugin 5 s after a Ctrl-C.**
    _(Stream)_ What: require, or tell of, an `entire` CLI with
    entireio/cli#3211, which waits for a plugin the terminal's Ctrl-C
    reached (a second Ctrl-C still forces it). Why: the stream leaves
    Ctrl-C to the agent, and one within 2 s of its exit still closes the
    session; an older CLI kills the plugin 5 s after any Ctrl-C it gets
    (the terminal sends it one too), and OpenCode's wind-down (the settle,
    a last export of 1 to 3 s on 1.19, the flush) can take longer, so a
    double Ctrl-C at quit can leave an OpenCode session open on the server,
    shown live until it expires. Seen live on OpenCode 1.19.6. Such a CLI
    also prints "Failed to run plugin entire-stream: context canceled" and
    exits 1 after a Ctrl-C that wound the session up cleanly (checked
    2026-12-01 with a 2026-10-28 nightly: the session closed, the message
    showed). cli#3211 is merged (2026-11-26); what is left is a CLI release
    that contains it, then requiring it. Where: `agentrun` (`Launch`), or
    the plugin's minimum CLI version.

- **114. Downstream messages through the agent's TTY.** _(Command shape)_ What:
    deliver messages from entire-api to a streamed session through the
    terminal `entire stream` passes down to the agent. Why: the reason
    attach was removed: `entire stream` streams only sessions whose TTY it
    owns, so that TTY can later carry messages to the agent (a teammate's
    comment, a note that another live session edited the same file, item
    83). Where: `stream/agentrun` (`Launch`), with a server channel
    to design in entire-api.

- **117. Queued prompts in the CLI's Claude adapter.** _(Dependencies,
    release and cleanup)_ What: move the reading of a prompt Claude
    absorbed mid-turn (a `queued_command` attachment, `commandMode`
    `"prompt"`) as a user message from `internal/claude` (`queued.go`)
    into the CLI's `transcript.NewClaudeAdapter` and `Convert`, then drop
    `claude.NewAdapter`, `claude.Export` and the `claude/2` tag. Also
    decide, with a real sample, whether other modes a user types (Claude's
    `!` bash mode, if it is queued as a `queued_command` too) are prompts.
    Why: `Convert` drops these prompts for checkpoints as well, so a
    checkpoint's transcript shows the answer without its prompt; the
    stream reads them only because its adapter wraps the CLI's. The shape
    has held from 2.1.295 to 2.1.339 (a review scan of 174 such prompts
    across 18 versions, string and text-block prompts, none in subagent
    files); an agent contract test that types mid-turn into the real
    `claude` would catch a change of shape.
    Where: the CLI's `transcript/jsonl_records.go` and `compact.go`; here
    `internal/claude/queued.go`, `tools/stream-replay` (`agents`), and
    `internal/agentcontract`.

- **119. The CLI's subagent file locations in an exported package.**
    _(Dependencies, release and cleanup)_ What: move the CLI's logic that
    finds a subagent's file (Codex's `rolloutsBySessionID` and
    `loadVerifiedRollout`, Claude's `ResolveSubagentTranscriptPath`) into
    an exported CLI package. Why: it is unexported (under `cmd/`), so
    entire-stream copies it, and the copies can drift from the CLI's
    checkpoints. Where: entireio/cli, then `claude` and `codex` import it.

- **120. Cards for refused OpenCode subagents link to no stream.**
    _(OpenCode)_ What: send no `subagent.spawned`, or one marked as not
    streamed, for a subagent the follower refused. Why: `subagentNaming`
    names any valid ID within 128 characters, so a subagent refused for
    its parent (`info.parentID`) or by the cap of 256 still gets a card
    whose `childSessionId` has no stream. Where: `opencode`
    (`subagents.go`, `subagentNaming`, told the follower's refusals).

- **122. An OpenCode subagent whose export or start keeps failing.**
    _(OpenCode)_ What: back off, or give up after some failures, when a
    subagent's export or start keeps failing (one deleted, say), and bound
    the closing summary's lines for subagents never started. Why: a failed
    subagent is exported again on every change of the database while it is
    due, and one never started (`unstarted`, its first export or its start
    failed) every time its launcher is exported, one `opencode` run (about
    0.4 s, at most 30 s) each time; and each never started gets its own
    `NotStreaming` line at the end, so many can pass the 32 serious lines
    `agentrun`'s `Status` keeps, crowding out other ones. Where: `opencode`
    (`follow.go`, `due`, `follow` and `finish`).

- **123. A resume exports every seeded OpenCode subagent at once.**
    _(OpenCode)_ What: export the subagents seeded from the child folder
    lazily (when a launcher names them, or when the database changes for
    them). Why: a resume's first look exports each one once, up to 256
    exports of about 0.4 s each, so the root's next changes wait until
    that look is done. Where: `opencode` (`follow.go`, `seed`).

- **125. A resume can export a seeded nested OpenCode subagent twice.**
    _(OpenCode)_ What: export a seeded subagent once on a resume even when
    it is listed before its launcher. Why: seeded subagents are exported in
    the child folder's order; a nested one listed before its launcher is
    exported first, then its launcher's first export (which has no task
    parts noted yet) takes its call for a new one and asks for another
    export. One extra `opencode` run; no event is duplicated. Where:
    `opencode` (`follow.go`, `seed` and `adopt`: seed a launcher's parts,
    or order seeded subagents after their launchers).

- **126. The OpenCode subagent cap is reported once per refused
    subagent.** _(OpenCode)_ What: say the cap of 256 subagents once a
    session. Why: each refusal names its subagent, so `reportOnce` says the
    cap again for every subagent past it. Where: `opencode` (`follow.go`,
    `follow` and `seed`, through `skip`).

- **164. A Codex spawn's task isn't shown.** _(Codex)_ What: send the
    spawn's task (its `message` argument) as `subagent.spawned`'s `task`.
    Why: in the rollouts of Codex's own model provider the `message` is
    encrypted, and a plain string can't be told from an encrypted one by
    its shape, so `describeSpawn` sends an empty task rather than risk
    showing ciphertext; the card shows the task name only. Where: `codex`
    (`subagents.go`, `describeSpawn`), once the encrypted form is known
    (a marker or a field beside it), or the task read from the subagent's
    own first user message.

- **165. Old day folders are watched for a late-resumed session's
    subagents.** _(Codex)_ What: nothing, unless it costs. Why: a
    subagent's day folders come from its thread ID's time, so a session
    resumed weeks after a subagent ran watches that subagent's old day
    folders (three a subagent: its day and the days either side, fewer
    as they share days) for as long as it streams; with kqueue each
    watched folder holds a descriptor per entry. Bounded: at most 768
    day folders are watched for subagents in a run (`foldersPer` times
    the limit, refused subagents' included, as a watch is never
    released), past which a subagent's file is read every second
    instead. Harmless so far. Where: `codex` (`subagents.go`,
    `childDays` and `watchChild`: stop watching a located subagent's
    other day folder, or a finished subagent's).

- **118. The agent outlives a killed `entire stream`.** _(Client robustness)_
    What: end the agent's process tree when `entire stream` dies with the
    agent running. On Windows: a job object with
    `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` (and `JOB_OBJECT_LIMIT_BREAKAWAY_OK`,
    never silent breakaway), either the CLI's around each plugin
    (`TerminateJobObject` on its force-quit and cancel timeout, the kill
    cleared when the plugin exits by itself) or this plugin's around the
    agent (cleared when the agent exits). On Linux, `Pdeathsig`; macOS has
    no equivalent. Why: nothing ties the agent's life to this process's.
    When `entire` kills it (a second Ctrl-C, then up to 5 s; on Windows one
    Ctrl-C, then 30 s), when it is ended alone (Task Manager, `taskkill /F`
    without `/T`) or crashes where no panic is recovered, the agent runs on
    unobserved and its session stays open (shown live until an hour idle).
    On Windows it shares the console with the shell. Rare: a raw-mode TUI
    reads Ctrl-C as a key, so the console sends no Ctrl-C event; the
    triggers are headless runs (`claude -p`, `pi -p`) whose agent ignores
    Ctrl-C, scripts sending console control events, and kills of this
    process alone. A panic in the follow or in a stream's loop (the
    transcript's parsing) no longer triggers it: `Launch` and `livestream`
    recover them. Recovery: close the console or end the agent, then
    resume the session (stop the agent first: nothing keeps a resume from
    running a second agent on the session). Side effects to check before
    either job object: OpenCode 2's shared background service (killed, or
    refused a breakaway), `internal/selfupdate`'s background upgrade and
    the CLI's detached hook workers (`execx.SpawnDetached`), killed on a
    force-quit. Where: the CLI's `cmd/entire/cli/plugin.go`
    (`runTrackedPlugin`, `ForceQuitPlugins`, `configurePluginCancel`), or
    here `stream/agentrun` (`Launch`, `launch_windows.go`).
    Decision (2026-12-14): reactive. No job object until a real report
    needs one. In place: panics in the follow and in a stream's loop are
    recovered, so the agent keeps its parent, and crashes are written to
    the session's status log. Kills (force-quit, cancel timeout, Task
    Manager) still orphan the agent and leave no trace in the log.

- **175. A failed first send leaves the plugins on starting, silently.**
    _(Plugins)_ What: when the attached session's first `Flush` fails for
    good (a refusal, a stream stopped by an error), print `entire stream:
    not streaming: <why>` on foreground stdout and show it in the plugins.
    Why: the plugins now stay `● streaming (starting)` honestly, but say
    nothing about why until the child exits. Where: `stream/agentrun`
    (`LinkStarter`, `Attach`), the three plugins.

- **176. Foreground attach dies on SIGPIPE if its reader is gone.**
    _(Command shape)_ What: ignore SIGPIPE in foreground attach too, or
    write the streaming line without letting EPIPE kill the process. Why:
    foreground attach used to write nothing to stdout after startup; the
    streaming line can now come much later, and if the reader is gone
    (`attach … | head -1`, an orphaned child) Go's default for fd 1 ends
    the process at the first ack, before its summary (the stream stays
    open and resumes). Where: `stream/agentrun` (`Attach`,
    `detach_unix.go`'s `ignoreDetachedSignals`).
