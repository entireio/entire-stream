# Stream follow-ups

What is left after [the Claude stream spec](specs/claude-stream.md)
([plan](specs/claude-stream-plan.md)) and the Pi, Droid, Cursor, Codex
and OpenCode commands, most critical first. Each item says what, why, and where it
goes, following [the architecture](stream-architecture.md), and names its
area. The numbers are fixed IDs (code and docs cite them): a new item takes
the next free number, and a done one is deleted, not renumbered. 25, 74, 85
and 96 were dropped: attach was removed (stream only sessions whose TTY
entire stream owns).

## Critical

Content the stream must not send, or a stream that silently sends nothing.

- **1. Redaction: the repo's settings.** _(Protocol and content)_ Built-in rules are done
   (`sessionsource/5`): each complete line goes through
   `redact.JSONLBytes` before the adapter reads it, a redaction error stops
   the stream, and `stream-replay --check` compares with the redacted
   transcript (see the spec's event sequence). The console (`--console`)
   applies the repo's settings already, in its host's process only
   (`internal/stream/console/redaction.go`, `ConfigureRedaction`: its own
   reading of the few keys, not the CLI's settings package, which pulls in
   go-git; fail closed), so its reports and its transcript stream redact
   with them; the OpenAI Privacy Filter is left out there, as the CLI's
   per-turn writes leave it out. Left: the passive commands apply none of
   what the repo's `.entire/settings.json` (and `settings.local.json`) and
   `.entire/redactors/` choose: the scanner set (betterleaks, goredact), PII
   detection, inline `custom_redactions` and rule packs. Why: a team that
   added rules for its own secrets or turned on PII gets them in its
   checkpoints but not in its live stream: the live view shows what the
   checkpoints hide. Where: a small exported helper in the CLI that loads one repo's
   redaction config from a given checkout root and calls the `redact.Configure*`
   setters (today only `strategy.EnsureRedactionConfigured` does, and it
   pulls in the strategy package and go-git and reads the repo of the
   current folder), called by the agent commands (`stream/agentrun`, `StartStreaming`) once before streaming, and by the console in place of its own loader; then decide
   whether the stream format includes `redact.ConfigFingerprint()`, so that a
   change to the rules starts a new stream instead of resuming with events
   redacted under other rules (the format already restarts streams when the
   CLI library changes). That fingerprint matters for the console today: a
   console session resumed by the passive `entire stream claude:<id>`
   (built-in rules only), or by a console after the settings changed,
   resumes its stream with events redacted under other rules, the
   passive one without the repo's rules (the gap this item closes); the
   format has no fingerprint because the stream's format comes from
   `sessionsource` (`Transcript.FormatTag`), which the console can't set
   without changing the passive path. Where: with the passive commands'
   loader, the fingerprint in the format for every command at once. Until then, for the passive commands, betterleaks always runs, so
   `redact.ErrScannerDegraded` (goredact failing with betterleaks off) does
   not occur; a replacement that did not land
   (`redact.ErrRedactionIncomplete`) still stops a stream. Also: the CLI's redaction pulls in
   betterleaks and its rules, which took `entire-stream` from 11 MB to 27 MB.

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

- **13. An unknown `--context` or `ENTIRE_CONTEXT` doesn't fail fast.** _(Client robustness)_ What:
    treat `entire` failing because the context isn't saved like a missing
    login: refuse before Claude starts. Why: today `entire stream claude`
    prints it as transient ("cannot get a token yet (retrying while
    streaming)", with the CLI's own hint `entire auth contexts`), then
    launches Claude anyway, and nothing is ever sent: the retries keep
    failing for the whole session. Where: `entireapi` (`fetchToken`: a
    distinct error for an unknown context, like `ErrNotLoggedIn`), which
    `stream/agentrun` already refuses before launching.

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
   per-record and 32 MiB per-session limits. Where: the CLI's transcript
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
    connection instead of one per session; subagent ids sent with plain `:`),
    give it per-session URLs so `entire stream` can print a deep link, and have
    entire.io's production viewer render live sessions. Why: the v2 fixes are
    uncommitted in `web-viewer-v2`, the live link today is the API's event
    stream URL, and production has no live view yet. Where: `web-viewer-v2`,
    then `stream/agentrun` (`liveLink`), and entire.io.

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

- **22. Subagents of subagents.** _(Subagents)_ What: link a subagent's own launches
    (`subagent.spawned` on the child's stream). Why: only root sessions get
    `Transcript.Subagents`, so a subagent that launches another one streams
    it, but its card isn't linked. Where: `claude` (`start`: pass the naming
    for child sessions too, with the child's id as the parent).

- **28. Pi subagents.** _(Pi)_ What: stream the sessions of Pi's subagents as linked
    child sessions. Why: Pi has none built in; subagent extensions start
    separate `pi` processes, whose sessions `entire stream pi` doesn't
    follow. Where: `pi` (find and follow the child's file, as `claude`
    does its subagents) and the CLI's Pi adapter (mark launches with
    `result.agent.id`); needs evidence of what the extensions write.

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
   each one counts toward the server's 32 MiB per session, and one that
   would put its message over 1 MiB is replaced by a note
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

- **87. Codex subagents.** _(Codex)_ What: stream a Codex session's subagents as
    linked child sessions. Why: out of scope for the first version: their
    rollouts are skipped by discovery and `list`, and a spawn shows as a
    tool call without a linked child. Where: `codex` (find the children's
    rollouts by `session_meta`'s parent thread and follow them as `claude`
    does its subagents), `Transcript.Subagents`, and the CLI's mapping
    (`result.agent.id` is set for spawns already).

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
    (`turnState`). Left: a session started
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
    `codex-daemon`) is not resumed by the rollout path (`codex-rollout/2`),
    whose events differ: its next run starts a new stream that sends the
    whole transcript. So does one recorded from the rollouts before file
    changes were sent as `files.edited` (`codex-rollout`). Where: `codex` (`formatRollout`).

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
    old `.entire/tmp/opencode/` logs (as the status logs are, keeping those
    of sessions being streamed and those whose stream is open), and bound a
    log's growth. Why: a message is written again whole each time it changes
    (at most once a second while it streams), so a long reply with large
    tool output can write it many times; the log is kept for a later run to
    resume from, and `list` shows OpenCode's streamed sessions from it.
    Where: `opencode` (store) and `stream/agentrun` (`pruneLogs`).

- **103. An OpenCode session log lost while its stream is open.**
    _(OpenCode)_ What: start a new stream when the log is gone but the
    stream state is not. Why: a new log, rebuilt from the latest export,
    gives fewer and different events than the stream sent (the superseded
    snapshots are missing), and `sessionsource` treats the log as
    append-only: a shorter one is `ErrTranscriptShrunk` (a new stream, which
    is right), but one rebuilt longer than what was acked resumes inside
    different events. Where: `opencode` (`Follow`: a missing log with an
    open stream state means a new stream), with `livestream` exposing the
    saved state per session.

- **104. OpenCode subagents.** _(OpenCode)_ What: stream the `task` tool's
    child sessions (OpenCode 2's `subagent`) as linked child sessions, with
    `subagent.spawned`. Why: they are separate sessions (`parentID`), left
    out of `session list` (roots only), so only the parent is streamed, and
    a child's edits send no `files.edited`. Where: `opencode` (export each
    child the parent's tool parts name, `state.metadata.sessionId`, into its
    own log, with `Transcript.Subagents`) and the CLI's OpenCode adapter
    (`result.agent.id`, which it sets).

- **105. What OpenCode's contract test leaves out.** _(OpenCode)_ Done:
    `internal/opencode/contract_test.go` (`mise run test:agents`, and a
    nightly job each for the latest OpenCode 1.x and 2.x) runs the real
    `opencode run` in each checkout case (a subfolder and a link
    included) and checks the version read, `db path` / `debug paths db`,
    `session list`, the export's shape, and that `Expect` and `Follow` take
    the new session, with and without a relative `OPENCODE_DB`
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

- **116. A console for Codex.** _(Console)_ What: `entire stream codex
    --console`, Codex driven headless (its app-server or `codex exec
    --json` with approvals on stdin) under the same session host. Why: the
    console drives only Claude; Codex is a stable-release agent. Where:
    `internal/codex` (the headless process and its events) and
    `internal/stream/codex` (a `console.Driver` over it), nothing in
    `stream/console`.

- **117. A console for OpenCode.** _(Console)_ What: `entire stream
    opencode --console`, OpenCode driven through `opencode serve`'s HTTP
    API. Why and where: as 116, in `internal/opencode` and
    `internal/stream/opencode`.

- **118. A console for Pi.** _(Console)_ What: `entire stream pi
    --console`, Pi driven over its RPC mode. Why and where: as 116, in
    `internal/pi` and `internal/stream/pi`.

- **119. Full takeover between machines.** _(Console)_ What: let a session
    whose host runs on another machine be taken over from here (the old
    host told to stop driving, Claude there ended or kept local). Why:
    today the second machine is refused ("running on <machine>: reattach
    there with `entire stream claude:<id> --console`"), and a host
    replaced after a crash only stops reporting. Where: entire-api (a takeover request the current host honours) and
    `stream/console` (`run.go`'s registration, the host's refusal
    handling).

- **120. A resumed console's conversation so far.** _(Console)_ What: show
    a session resumed with `--console` its earlier messages, read from its
    transcript, before the new ones. Why: a reattached terminal gets the
    host's kept entries, but a host started on a resumed session starts
    with none, so the terminal begins empty. Where: `internal/claude` (the
    transcript's messages) and the `Driver` (an optional history), seeding
    the message list in `stream/console`.

- **121. Keep-awake on Windows.** _(Console)_ What: keep a Windows machine
    from idle-sleeping while a console turn runs
    (`SetThreadExecutionState`). Why: macOS and Linux have it; Windows
    sleeps mid-turn. Where: `stream/console` (`awake_windows.go`).

- **122. A hung host holding its socket.** _(Console)_ What: when a host
    of the session holds the socket's lock but doesn't answer within 2 s,
    offer to stop it (its pid is in the registry) instead of refusing. Why:
    a host stuck in a system call keeps its session unreachable until the
    person finds and kills it. Where: `stream/console` (`run.go`,
    `registry.go`).

- **123. The headless contract tests' login in the nightly.** _(Console)_
    What: set `ANTHROPIC_API_KEY` for the Claude job of
    `agents-nightly.yml` (the workflow passes it when the secret exists).
    Why: the headless contract tests need a model's reply and skip
    without a login, so the nightly checks only Claude's version until the
    secret is set. Where: the repository's secrets.

- **124. The model of entire-api validates less than the server.**
    _(Console)_ What: make `streamtest.Model` enforce the rest of
    entire-api's schema (`host/state/report`'s lists, their caps and
    `background_tasks`' 64 KiB, `turn_id`'s pattern, `machine`'s and the
    agent's lengths, an open's `tool`) and its order of checks (the
    schema's 422 before the session's 404 and 403; the model checks the
    session first). It already has the event rules, the keys, the
    first `turn.end`, `last_error`, the permission body's rules and the
    caps. Why: the host's tests pass against a model that accepts what
    the server would refuse. Where:
    `internal/stream/streamtest/consolemodel.go` (`answer`, `checkBody`),
    with fixtures from entire-api.

- **140. A state sent again after the server ended its turn.**
    _(Console)_ What: when entire-api settled a silent host offline mid-turn
    (its `turn.end` `failed`) and the turn went on locally, the host's
    state sent again on its return still says `active` with that
    `turn_id`: have the page trust the log's `turn.end` for a turn id
    that has one, or entire-api refuse to revive a turn it ended (or the
    host start a new turn id on its return). Why: the page shows the
    session working on a turn its log says failed. Where: entire.io's
    console page or entire-api's `host/state/report`; `stream/console`
    (`resendState`) for the host's side.

- **125. A failed agent start after registration posts no `ended`.**
    _(Console)_ What: when `Driver.Start` fails after the host registered,
    post `host/state/report` with phase `ended` before the host returns. Why: the
    session's page shows the host live until it times out offline. Where:
    `console.RunHost`'s `Driver.Start` error path.

- **126. The sockets' `.lock` files pile up.** _(Console)_ What: remove a
    session's `<socket>.lock` when its host ends, and prune old ones.
    Why: each console session leaves one in the per-user folder. Where:
    `console/socketlock_unix.go` (`claimSocket`'s release).

- **127. The handshake reader goroutine outlives `StartHost`'s failures.**
    _(Console)_ What: stop the goroutine that reads the host's stdout
    when `StartHost` returns an error or a timeout. Why: it waits for the
    pipe's end, which only the host's exit brings. Where:
    `console/hostproc.go` (`StartHost`).

- **128. The host's stdout is closed, not redirected.** _(Console)_ What:
    point the host's file descriptor 1 at the null device (`dup2`) once
    the handshake ends, instead of closing it. Why: a descriptor 1 that
    is closed is the first one the next `open` returns, so a stray
    `fmt.Print` could write into a socket or log. Where: `console/run.go`
    (`handshake`) and `hostproc_unix.go`.

- **129. Refusals the host only logs.** _(Console)_ What: a registration
    refused with 400, 413 or 422 is only logged and a refused heartbeat
    stops the presence silently: say both on the terminals. Why: the page
    shows the session offline with no word on the terminal. Where:
    `console/host.go`, `console/heartbeat.go`.

- **130. The message list's entries have no size cap.** _(Console)_ What:
    cap an entry's text, and delete the oldest entries in one slice, not
    one at a time. Why: a 16 MiB line is kept whole, up to 5,000 times,
    and trimming is quadratic. Where: `console/msglist.go`.

- **131. The host's loop never finishes if the agent can't end.**
    _(Console)_ What: when `Driver.End` fails and the agent never exits,
    end the loop after a bound (kill the agent's process, say so). Why:
    `/exit` then hangs the host and the command. Where: `console/host.go`
    (the end's `Driver.End` call).

- **138. A paste that never ends.** _(Console)_ What: when a terminal
    sends a bracketed paste's start marker and no end marker, end the
    paste after a bound (a pause in the input, or Enter typed alone), or
    let Ctrl-C end it. Why: until the end marker comes, the view's input
    filter and the line editor take Enter, Ctrl-C and Ctrl-D as pasted
    text, so the terminal can neither send, interrupt nor detach until the
    view exits. Where: `console/view.go` (`ctrlWatch.filter`).

- **139. A per-prompt acknowledgement for the end of piped input.**
    _(Console)_ What: end a session whose terminal's input ended once
    every prompt sent was taken by a turn, from an acknowledgement per
    prompt (e.g. `--replay-user-messages`, once checked against real
    Claude), instead of counting turn starts with a 30 s quiet bound; and
    extend `internal/claude/contract_headless_test.go` to count the
    init/result lines for back-to-back prompts, a prompt sent mid-turn
    and `/cost`. Why: Claude may merge queued prompts into one turn, and
    a local command may start none, so the count can be off and the end
    then waits for the bound, or a mid-turn prompt run as a turn of its
    own after a merged one may be cut short; and a background task's turn
    start can use up a user prompt's count. Where: `internal/claude`
    (headless output), `console/host.go` (`endIfIdle`).

- **141. One request helper for the host's and the queries' calls.**
    _(Console)_ What: merge `livestream/host.go`'s retry of a 401 and a
    `wrong_cell` (`hostPost`/`hostDo`) with `query.go`'s get and read into
    one helper, and fold `HostError` into the existing error types. Why:
    the loop was copied; two copies of the token refresh and the cell
    redirect can drift. Behaviour stays the same and the tests stay
    green. Where: `livestream` (`host.go`, `query.go`).

- **142. Dead code in the console's first cut.** _(Console)_ What: remove
    what production doesn't use: `HostRegistration.Web` (return only the
    error), `PostHostEvents`' batching, ids and `MaxHostEvents` if the
    host never batches, `OpenPermission`/`ResolvePermission`'s unused
    results, `CodeHostNotRegistered`, `CodeNoPermission`, `Headless.Err`,
    the message list's attach and detach counts if unread, and
    `exitStatus`'s always-nil error. Why: each is a second path to keep
    in step with no caller. Where: `livestream/host.go`,
    `internal/claude/headless.go`, `stream/console` (`msglist.go`,
    `hostproc.go`).

- **143. Small shared helpers.** _(Console)_ What: share
    `processRunning` with `agentrun`, one `or` (first non-empty) helper,
    and one set of UTF-8 cut helpers (the failure values', the host's
    reports' and the view's). Why: copies of the same small functions.
    Where: `stream/console`, `stream/agentrun`, `livestream`.

- **144. A watched folder costs a descriptor per entry on macOS.**
    _(Watching)_ What: watch a large session folder on macOS without
    one open file per entry, or refuse it with a clear message before
    watching. Why: fsnotify's kqueue backend opens every file of a
    watched folder (and each new one), so a Droid session folder of
    more entries than the open-file limit (about 10 240 on GitHub's
    macOS runners) fails the watch with "too many open files" instead
    of streaming, and a folder that grows past it while watched stops
    the follow with that error. `droid`'s
    `TestFollowRefusesAFolderGrownPastTheBound` (16 385 entries) fails
    on macOS for this reason (it reproduces on any machine under
    `ulimit -n 8192`); CI does not run Droid's tests on macOS, only the
    console's packages there. A fix was tried on the console branch
    (refuse a folder past `maxFolderFiles` before watching) and taken
    out so that branch leaves passive Droid code alone. The same holds
    for every agent's watched folders (Claude's project folder holds
    every transcript of the project). Where: `internal/trigger`
    (`filewatch.go`: on macOS, watch the folder alone, or FSEvents),
    `internal/droid` (`follow.go`), `.github/workflows/ci.yml`
    (`test-macos`: widen to `./...` once fixed).

- **145. PII custom patterns the redact package left out, counted.**
    _(Console)_ What: ask the CLI's `redact` package for a count of the
    PII custom patterns it took (an `ActivePIICustomPatterns()`, as
    `ActiveCustomRules()` counts the custom rules), and use it in
    `console.ConfigureRedaction`. Why: today the console tells a
    `redaction.pii.custom_patterns` entry left out by counting the
    warnings `ConfigurePII` logs (its only one, "skipping invalid custom
    PII pattern"); a new warning there would refuse the console, and a
    pattern dropped without a warning would let it start with fewer rules.
    Where: the CLI's `redact` (`pii.go`), then
    `internal/stream/console/redaction.go`.

- **146. Machine names compared after redaction.** _(Console)_ What:
    compare a session's host machine with this machine's by something
    redaction can't change (or redact both sides with the rules of the
    moment). Why: the console sends its machine's name redacted (the
    repo's rules apply to it), and the crash takeover (`takeover.go`)
    compares the `already_running` answer's machine with the one this
    host registers: two machines whose names redact the same (a custom
    rule matching both) take each other for this one, and a name whose
    redaction changed between the crash and the resume (rules edited) is
    taken for another machine's, refused instead of waited out. Where:
    `internal/stream/console` (`takeover.go`, `run.go`).

- **147. The page isn't told the events a long outage dropped.**
    _(Console)_ What: tell the session's page that the host dropped
    control events, and how many: a `host/state/report` field (the count since
    the session started, sent with the latest state, which is never
    dropped) or an event kind the viewer renders that the queue never
    drops. Why: past the call queue's 1,000 waiting events the oldest are
    dropped (`callqueue.go`); the terminals are told once entire-api takes
    a call again, but the page shows the outage's history with silent
    gaps (a turn.end without its turn.start). Where: entire-api (the field
    or kind, and its model in `streamtest/consolemodel.go`), entire.io's
    viewer, then `console/hoststate.go` and `host.go`.

- **148. A code for entire-api's "repo not in this region" 404.**
    _(Console, Stream)_ What: have entire-api give its 404 for a repo its
    cell doesn't hold a code (as `wrong_cell`), match that code in
    `livestream` instead of the message, and treat it in the ingest as
    the host calls do (refresh the target once, then a clear final
    error). Why: today only the message ("repo not in this region (…)")
    tells it from a missing route, and only the console's host calls
    refresh on it; the passive stream's ingest still stops with the
    server's 404. Also not done: finding the repo's cell from the login's
    `/me` jurisdiction, as the error suggests, when `entire repo view`
    still names the wrong one (today the console only says so, with the
    fix). Where: entire-api (the error's code), `livestream`
    (`host.go`'s `notInRegion`, `stream.go`'s `send`), `entireapi`
    (`Resolver.Target`, or the entire CLI's `repo view`).

- **149. Pin what /compact gives on stdout.** _(Console)_ What: extend
    `internal/claude/contract_headless_test.go` (nightly, real Claude) to
    run `/model`, then `/compact`, and record the stream-JSON lines the
    compaction gives: whether the replies it repeats carry
    `local_command_run` and which command, their `uuid` (kept or new),
    `isReplay`, and where `compact_boundary` comes; then narrow
    `streamReader.reply` to that shape. Why: the console's dedupe
    (`streamjson.go`) is built from the terminal seen live (the replies
    printed again before "Compacted") and the SDK's documented
    `compact_boundary` (its `trigger`) and `uuid`, not from a captured
    line. It doesn't depend on their order, but it assumes the repeats
    carry `local_command_run` naming their own command (not `compact`);
    a repeated reply outside a /compact turn waits for the next output
    (the turn's result at the latest); and a genuine reply of another
    command queued inside a /compact turn that repeats an earlier one
    (the same /model again, typed while /compact runs) is dropped with the
    replays. Where: `internal/claude` (`streamjson.go`, the contract
    test).

- **150. OpenCode's failed-export retry test times out under load.**
    _(Stream, tests)_ What: make `TestFollowRetriesAFailedExport` (each
    OpenCode version) wait on the retry with a bound that holds under the
    full suite's `-race` load, or drive the retry from the trigger
    directly instead of a file notification of `o.touch`. Why: it timed out
    once in `mise run check` on peyton/console-v1 ("timed out waiting for
    the retry", 1.18.33, 10 s bound) and passed on rerun; `internal/opencode`
    is the same as main's there and the trigger's code too, so the flake
    is the test's, not the console's. `TestFollowTimingPollAndActive`
    did the same once in `mise run check` on peyton/console-b2
    (`manualClock.Armed`'s 15 s wall-clock wait, "Follow asked for no
    timer"), passing 5 of 5 alone under `-race`. Where: `internal/opencode`
    (`follow_test.go`: `waitFor`, the retry step;
    `follow_timing_test.go`: `Armed`).

- **133. Two terminals starting the same session at once.** _(Console)_
    What: when a second `--console` of a session gets `already_running`
    naming this machine from its own host's registration (the first
    terminal's host won the socket's lock a moment before), attach to that
    host instead of refusing or, if the lock was still free, waiting as for
    a crash. Why: the second command refuses a session that is running fine
    here. Where: `stream/console` (`run.go`'s registration, `registry.go`).

- **134. The takeover notice says "(crashed)" on a guess.** _(Console)_
    What: reword "waiting for the previous host (crashed) to time out". Why:
    the host is only known to hold no lock and still be online on entire-api
    (killed, or its machine slept); the notice states a cause. Where:
    `console/takeover.go` (`noticeTakeover`), the spec and the e2e test.

- **135. A gap before the watcher on macOS.** _(Console)_ What: close the
    window between the agent's `cmd.Start` and `startWatcher` on non-Linux
    unix, where a host killed in between leaves the agent to its own end
    (stdin's EOF, after its current turn). Why: Linux has Pdeathsig from the
    start; macOS has only the watcher. Where: `console/agentproc_start_unix.go`
    (start the watcher first, handing it the group once it exists).

- **136. A gap before the agent joins its job on Windows.** _(Console)_ What:
    start the agent suspended (`CREATE_SUSPENDED`), put it in the job,
    then resume it. Why: between `CreateProcess` and
    `AssignProcessToJobObject` a child the agent starts is not in the job,
    and a host killed then leaves the agent. Where:
    `console/agentproc_windows.go`.

- **137. Windows doesn't follow a terminal's resizes.** _(Console)_ What:
    tell the view when the console's size changes (a poll of
    `term.GetSize`, as Windows has no SIGWINCH). Why: the line editor keeps
    the width it started with. Where: `console/view.go`, `resizeSignals`
    in `hostproc_windows.go`.

- **154. Page prompts a silent host leaves claimed.** _(Console)_
    What: page prompts the host holds and never reports stay `claimed`
    (or `sent`) on entire-api when the host's final state doesn't reach
    it. The host leaves unreported, by design, a prompt its poll claimed
    after the session began to end, the prompts held (claimed, not yet
    written) at the end, a write cut off by the end, and the held prompts
    `goQuiet` drops when it stops reporting (`not_owner`, an expired
    login, a refusal for good): entire-api's `session_ended` closes them
    on `host/state phase: "ended"`, and `host_replaced` when a new host
    registers. Why: if that state never arrives (the host offline at the
    end, the end's drain bound hit, or a quiet host, which sends nothing
    more), they stay claimed for good: settling a silent host offline
    cancels waiting prompts only (`host_offline`; "a claimed prompt stays
    the host's"), and they count against the page's cap of 32 unsent
    prompts until a new host takes the session. The host can't help:
    its reports travel the same queue as the final state. Where: the fix
    belongs in entire-api's offline settle: close a silent host's
    claimed and sent prompts too (`host_offline`), or close them when a
    host that never reported `ended` is settled offline for good.
    entire-stream's side: `console/prompts.go` (`pagePrompt`'s `ending`
    case, `promptFailed`), `console/host.go` (`goQuiet`, `finish`), and
    the model's settle (`streamtest/consolemodel.go`) once entire-api
    changes.

- **155. Expanding the page's slash-command allowlist.** _(Console)_
    What: v1 uses a fail-closed allowlist (`pageAllowedCommands`:
    `/compact`, `/cost`, `/model`, plus `/exit`), refusing all other slash
    commands from the page. In v1.1, consider allowing safe custom
    commands or additional built-in commands once verified headless.
    Where: `internal/stream/claude/console.go` (`pageAllowedCommands`).

- **156. A page prompt's bypass turn is stopped after it started.**
    _(Console)_ What: keep a page prompt from starting a turn in
    `bypassPermissions` at all, rather than interrupting the turn once
    it reported its mode. Why: Claude reports its permission mode only
    with a turn's start, so a page prompt held while control was on,
    whose turn starts in bypass (the mode changed after the claim:
    settings, or a plan's exit), runs until the interrupt lands, and
    Claude may run a tool without asking meanwhile; entire-api refuses
    page prompts in bypass, so only this window is open. Where:
    `console/prompts.go` (`pageTurnStarted`, `nextPagePrompt`); needs a
    way to read Claude's mode before writing (a headless status request,
    if Claude adds one), tested by
    `console.TestHostBypassPagePromptStoppedAfterTheFact`.

## Low

Edge cases, checks and tidying.

- **160. A socket probe shows as a terminal.** _(Console)_ What: the
    probe that tells a live host from a stale lock (`answers`, a dial then
    a close: before a host takes the lock, and while one waits for its
    session's previous host) is served by that host as a terminal: it
    sends `terminal.attached`, then `terminal.detached`, and host/state
    counts it for that moment. Why: the session's page shows a terminal
    that never was (seen in `e2e.TestConsoleConcurrentResumesStartOneClaude`'s
    control log); harmless otherwise. Where: `console` (`answers`,
    `host.terminal`): a probe that says it is one (a first line the host
    reads before counting), or a host that counts a terminal once it
    reads from it.

- **16. Pin a CLI release tag.** _(Dependencies, release and cleanup)_ What: `go.mod` pins the
    nightly tag `v0.13.7-nightly.202612040616.f95c480b1`, the first with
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

- **52. Cursor IDE sessions and chats without a meta.json.** _(Cursor)_ What: list and
    resume sessions that have a transcript but no chat in the CLI's
    session list (the Cursor IDE's agent writes to the same projects
    folder), and chats whose `meta.json` is missing outside the checkout
    root's bucket. Why: the session's folder comes from its chat's
    `meta.json`, since the transcript has no header; without it the
    folder can't be told from the lossy projects folder name, so `list`
    leaves them out and a resume refuses them (Cursor rebuilds a missing
    `meta.json` from `store.db`, which this package doesn't read). Where:
    `cursor` (`List`, `Locate`), with the IDE's own session store.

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
    the export at the end. Where: `opencode` (`follower.look`): OpenCode's
    own `time.updated` of the session, via `session list`.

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
