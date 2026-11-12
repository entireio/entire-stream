# Stream follow-ups

What is left after [the Claude stream spec](specs/claude-stream.md)
([plan](specs/claude-stream-plan.md)), `entire stream pi` and `entire
stream droid`. Each item says
what, why, and where it goes, following
[the architecture](stream-architecture.md).

## Protocol and content

1. **Redaction: the repo's settings.** Built-in rules are done
   (`sessionsource/5`): each complete line goes through
   `redact.JSONLBytes` before the adapter reads it, a redaction error stops
   the stream, and `stream-replay --check` compares with the redacted
   transcript (see the spec's event sequence). Left: what the repo's
   `.entire/settings.json` (and `settings.local.json`) and
   `.entire/redactors/` choose: the scanner set (betterleaks, goredact), PII
   detection, inline `custom_redactions` and rule packs. Why: a team that
   added rules for its own secrets or turned on PII gets them in its
   checkpoints but not in its live stream: the live view shows what the
   checkpoints hide. Where: a small exported helper in the CLI that loads one repo's
   redaction config from a given checkout root and calls the `redact.Configure*`
   setters (today only `strategy.EnsureRedactionConfigured` does, and it
   pulls in the strategy package and go-git and reads the repo of the
   current folder), called by the agent commands (`stream/agentrun`, `StartStreaming`) once before streaming; then decide
   whether the stream format includes `redact.ConfigFingerprint()`, so that a
   change to the rules starts a new stream instead of resuming with events
   redacted under other rules (the format already restarts streams when the
   CLI library changes). Until then betterleaks always runs, so
   `redact.ErrScannerDegraded` (goredact failing with betterleaks off) does
   not occur; a replacement that did not land
   (`redact.ErrRedactionIncomplete`) still stops a stream. Also: the CLI's redaction pulls in
   betterleaks and its rules, which took `entire-stream` from 11 MB to 27 MB.

2. **Turn events.** `subagent.spawned` is done (`sessionsource/2`: from
   the CLI's `result.agent.id`, named through `Transcript.Subagents`; see
   the spec). Postponed: `turn.start` and `turn.end`. What: send them, with
   turn numbers on events (every event has `turn` 0 today). Why: the viewer
   shows "turn: none yet". Where: once the CLI's transcript library has
   settled turn markers (its first `turn_end` record op was withdrawn),
   `sessionsource` derives the events generically from the records; format
   bump; agent packages unchanged.

3. **Live and stored must not differ for oversized content.** What: today
   `sessionsource` cuts strings over 256 KiB and replaces records over 1 MiB
   or events over 2 MiB with placeholders, while checkpoints keep the full
   content, so a session with a huge tool output renders differently live and
   stored. Decide: apply the same caps in the CLI library when it writes
   checkpoints (identical by construction), or have entire-api raise its
   per-record and 32 MiB per-session limits. Where: the CLI's transcript
   library, or entire-api's ingest limits.

4. **`session.open` capabilities and repo.** What: send
   `capabilities: {mode: "observe", prompt: false, cancel: false,
   permissions: false, config: false}` and `repo` (the repo ID). Why: the
   protocol has every session declare its capabilities and the server puts
   them in the snapshot for viewers; `repo` catches misrouting. Where:
   `sessionsource` (`session.open` body); format bump.

5. **`notice` events.** What: send the stream's user-relevant diagnostics as
   `notice {level, text}`: content capped, transcript replaced (new stream),
   stream refused. Why: today they only reach the run's local status log, so a
   viewer can't tell why content is missing. Where: `sessionsource` and
   `livestream` emit; never transcript content.

6. **Model.** What: show which model ran. Why: `session.open` leaves it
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
   `model_change` entries are not read: no call ran on that model). Left: entire-api still
   pins a CLI whose records have no `usage`, so it drops the per-message
   model; it needs that pin bumped and the model rendered (on
   `TranscriptMessage`, or a current model in the snapshot's session
   metadata), and the viewer has to show it, falling back from
   `open.model` to the snapshot's `config.models.currentModelId`. The
   model in list rows needs entire-api to include `config` in the list
   summary, which carries only `session.open`. `tools/live-session-fake` sends the model per message (no
   model in `session.open`, `usage.model` on each assistant message's
   records, a switch halfway through its `long` scenario and a subagent
   on its own model in `tools`), to try the viewer with. Where:
   entire-api, the viewer and `sessionsource` (`produce`).

7. **Image externalization.** What: stream images as references, not
   inline base64. Why: the CLI's adapters pass images through inline, so
   each one counts toward the server's 32 MiB per session, and one that
   would put its message over 1 MiB is replaced by a note
   (`sessionsource`'s caps) instead of shown. Where: the CLI's image
   externalization in its adapters, then entire-api to serve them;
   `sessionsource` only if the records change shape.

8. **Heartbeat.** What: a seq-less liveness signal for open sessions. Why:
   open sessions silent for more than 1 h drop out of the session list (still
   reachable by ID). Where: entire-api first (the server side's empty-batch
   proposal), then `livestream`, outside the seq space.

## Other agents

9. **Codex on the final path.** Pi, Droid and Cursor are done (`internal/pi`, `entire stream pi`; `internal/droid`, `entire stream droid`; `internal/cursor`, `entire stream cursor`). What: an agent package for Codex, next to `internal/claude`: where its transcripts live, when they change (its hooks or file events), and which CLI adapter to build. Why: the ACP prototype streamed Codex; it is deleted, and nothing streams Codex now. Where: a new `internal/codex` and its command package, `internal/stream/codex` (on `agentrun`); nothing changes in `sessionsource` or `livestream`, except that the CLI has no records adapter for Codex yet: it needs one (its converter already writes per-call usage and model on checkpoint lines, and the adapter should carry them in `usage` as Claude's does, so live and stored agree). Copy what helps from git history: commit `ef1e35c` is the last with the prototype: its `internal/stream` (Codex attachment over its app-server, Codex event mapping; native Codex fixtures in the root `testdata/stream/`). Copy, don't restore it as a package.

## Client robustness

11. **A refused stream is resumed on every run.** What: remember a terminal
    refusal (`stream_superseded`, `session_too_large`, other 4xx) in the stream
    state, and decide per code whether a later run skips the session or starts
    a new stream. Why: the state entry stays open, so every restart resumes the
    refused stream and is refused again, with the same message. Where:
    `livestream` (state entry and `begin`).

12. **`begin` rereads the transcript under the client mutex.** What: position
    the source (`ResetTo(lastAck+1)`, which rereads from line 1) outside
    `Client.mu`. Why: resuming a large session blocks every other `Open` until
    the reread ends. Where: `livestream.Client.Open`/`begin`.

13. **An unknown `--context` or `ENTIRE_CONTEXT` doesn't fail fast.** What:
    treat `entire` failing because the context isn't saved like a missing
    login: refuse before Claude starts. Why: today `entire stream claude`
    prints it as transient ("cannot get a token yet (retrying while
    streaming)", with the CLI's own hint `entire auth contexts`), then
    launches Claude anyway, and nothing is ever sent: the retries keep
    failing for the whole session. Where: `entireapi` (`fetchToken`: a
    distinct error for an unknown context, like `ErrNotLoggedIn`), which
    `stream/agentrun` already refuses before launching.

14. **Windows: fake-agent tests.** What: run the `stream` packages' fake-agent tests
    on Windows (fakes as `.cmd` files or Go helpers). Why: the state locks,
    Droid's folder name, batch file agents and the unit suite work on
    Windows (checked on Windows Server 2025 with real Claude, Pi, Cursor and
    Droid), but the fake agents and `entire` are shell scripts, so those
    tests skip there. Where: `stream/streamtest` (`Script`), and the
    tools' `fakeEntire`.

15. **Human check of the interactive TUI.** What: check permission prompts,
    Ctrl-C and `/resume` under `entire stream claude` behave exactly as
    without it. Why: interactive sessions stream (checked by hand), but these
    interactions were never checked. Where: the plan's phase 7 item; fix in
    `stream/agentrun` (`Launch`) if anything differs.

## Dependencies, release and cleanup

16. **Pin a CLI release tag.** What: `go.mod` pins the CLI's merge commit on `main` (`68c520d89`, "Merge pull request #2891 from entireio/soph/pi-image-codec"; it includes #2858, per-call usage and model on the Claude adapter's records, and #2859 and #2862, the same on the Codex and Pi converters' lines); no nightly tag contains it yet. Pin the first v0.12.2 nightly (or release) that contains it. Why: a commit on `main` can't disappear, but a tag names a tested build. A pseudo-version pin must stay on its repo's default branch: `mise run lint:pins` (run by `mise run lint` in CI) fails otherwise. Where: `go.mod` (the format string includes the CLI version, so streams restart once).

17. **Server branches merged and deployed** (for entire-api's owners). What:
    the live-session ingest and viewer routes (`soph/live-session-stream`,
    `soph/live-session-snapshot-state`, including the percent-encoded session
    ID fix `1107756b3`), the live-to-stored handover once a checkpoint lands,
    and deleting live rows after it. Why: the stream only works against a
    server running those branches. Where: entire-api.

18. **Large snapshots stall without `Accept: text/event-stream`** (for
    entire-api's owners). What: the viewer stream's `snapshot` frame of a
    large session (a 432 000-byte tool output) didn't arrive when the request
    had no `Accept: text/event-stream`; with it, it did. Why: a client that
    leaves the header out hangs without an error. Where: entire-api's viewer
    stream handler.

19. **Viewers.** What: commit the v2 viewer's fixes (one multiplexed
    connection instead of one per session; subagent ids sent with plain `:`),
    give it per-session URLs so `entire stream` can print a deep link, and have
    entire.io's production viewer render live sessions. Why: the v2 fixes are
    uncommitted in `web-viewer-v2`, the live link today is the API's event
    stream URL, and production has no live view yet. Where: `web-viewer-v2`,
    then `stream/agentrun` (`liveLink`), and entire.io.

20. **Distribution.** What exists: a `v*` tag runs
    `.github/workflows/release.yml`, goreleaser (`.goreleaser.yaml`) publishes
    darwin and linux (amd64, arm64) archives and `checksums.txt` as a GitHub
    release, `entire-plugin.yml` names the plugin `stream`, and `entire stream
    version` (and each run log's first line) names the build. Users install
    with `gh release download` and `entire plugin install <path>` (README).
    What is left: making the repository public, once it is ready, so
    `entire plugin install stream` works. Why: the CLI downloads release
    assets without a token, so while the repository is private the plugin
    index and URL installs fail. Where: first audit the git history (secrets,
    fixtures, the `docs/superpowers` specs that are in it), then make the
    repository public, add `stream` to entireio/plugin-index, and change the
    README's Install section to `entire plugin install stream`, dropping the
    `gh release download` steps. Windows archives are `.zip` (holding
    `entire-stream.exe`; the CLI tries `.zip` first on Windows), macOS and
    Linux ones `.tar.gz`: check `entire plugin install` unpacks the Windows
    `.zip` on Windows (that is the CLI's code, not verified here).

21. **Pull request.** What: open a PR for this branch (the trail exists) once
    item 16's dependency is merged, since CI pins it. Where: entire-stream.

## Subagents

22. **Subagents of subagents.** What: link a subagent's own launches
    (`subagent.spawned` on the child's stream). Why: only root sessions get
    `Transcript.Subagents`, so a subagent that launches another one streams
    it, but its card isn't linked. Where: `claude` (`start`: pass the naming
    for child sessions too, with the child's id as the parent).

23. **Spawns in the replay tool.** What: have `tools/stream-replay` set
    `Subagents` and `--check` compare the snapshot's `subagents` list with the
    transcript's `result.agent.id`s. Why: replays send no `subagent.spawned`
    today, so the contract check doesn't cover it. Where:
    `tools/stream-replay` (`main.go`, `check.go`).

## Command shape

62. **Agent arguments read without the agents' option tables.** What:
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

63. **Rethink how a run's session is known: stop inferring it from the
    agent's arguments.** A large redesign, its own PR (or several), not a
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

24. **`/clear` and `/resume` inside Claude switch sessions.** What: follow
    the session Claude switches to. Why: `/clear`, or `/resume` of another
    conversation inside a running Claude, starts a new session ID that
    `entire stream claude` doesn't follow; the first session's stream goes
    quiet (`entire stream list` shows the new ID at the top, to `attach` it by
    hand). Where: `claude` (`Follow`: notice a new transcript in the store
    whose first lines continue the followed one) and `stream/claude`; needs
    evidence of what Claude writes on a switch.

25. **Attached sessions are never closed.** What: an end signal for a
    session `entire stream attach` follows. Why: a session someone else
    started has none, so its stream stays open until the next run or the
    server's retention, and drops out of the session list after 1 h of
    silence (still reachable by ID). Where: `claude` (e.g. Claude's process
    gone and the transcript quiet) or the server's heartbeat (item 8).

26. **The `--resume` picker and an ID-less `--fork-session`.** What: support
    them under `entire stream claude`. Why: both are refused, since the
    session's ID must be known before Claude starts. Where: `stream/claude` plus
    `claude` (follow the transcript that appears in the store after launch),
    if users need them.

27. **Other claude options that change where the session is.** What:
    decide for `--worktree` (`-w`), `--from-pr`, `--teleport`, `--cloud`,
    `--bg` and `--no-session-persistence`. Why: they run the session in
    another folder, elsewhere, or without a transcript; `entire stream claude`
    passes them through and then streams nothing ("wrote no transcript").
    Where: `stream/claude` (`chooseSession`: refuse them with a hint, or follow).

## Pi

28. **Pi subagents.** What: stream the sessions of Pi's subagents as linked
    child sessions. Why: Pi has none built in; subagent extensions start
    separate `pi` processes, whose sessions `entire stream pi` doesn't
    follow (`list` shows them to `attach` if they are in the checkout's
    folders). Where: `pi` (find and follow the child's file, as `claude`
    does its subagents) and the CLI's Pi adapter (mark launches with
    `result.agent.id`); needs evidence of what the extensions write.

29. **`/new`, `/resume` and `/fork` inside a running Pi.** What: follow the
    file Pi switches to. Why: Pi then writes another session file, which
    isn't followed (as Claude's `/clear`, item 24); the first stream goes
    quiet, and `entire stream list` shows the new one to `attach`. Where:
    `pi` (`Follow`: notice a new file in the folder) and `stream/pi`.

30. **Pi's `--session-dir`, `PI_CODING_AGENT_SESSION_DIR` and `sessionDir`
    setting.** What: follow sessions in the folder they name. Why: all three
    are refused, since `pi` looks only in
    `<PiHome>/sessions`. Also, `CheckSessionDir` checks Pi's two settings
    files separately, while Pi merges the project's over the global one,
    and Go's JSON decoding matches `sessionDir` case-insensitively, so it
    can refuse a setting Pi cancels or ignores (conservative: it never lets
    one through). Where: `pi` (`Config`, `Expect`, `Locate`, `List`,
    `CheckSessionDir`) and `stream/pi` (`choosePiSession`).

31. **Pin the CLI's Pi adapter on its main branch.** What: `go.mod` pins
    `transcript.NewPiAdapter` from the CLI branch `victor/pi-stream-adapter`
    (c9caab6014, entireio/cli#2904); pin the merge commit on the CLI's main
    once it lands. Why:
    `mise run lint:pins` fails on a commit outside the CLI's default branch
    (item 16). Where: entireio/cli (merge), then `go.mod`; the format
    string's CLI version changes, so streams restart once.

32. **A relative agent home.** What: pass the agent its home as the
    absolute path the stream uses. Why: a relative `PI_CODING_AGENT_DIR`
    (or `CLAUDE_CONFIG_DIR`) is resolved against `entire stream`'s folder,
    but the agent inherits it unchanged and may run in another folder (a
    resumed session runs where it ran), so they can read different homes.
    `entire stream droid` already does this for `FACTORY_HOME_OVERRIDE`
    (`agentrun.LaunchConfig.Env`). Where: `stream/claude` and `stream/pi`
    (`Run`: set `LaunchConfig.Env`).

33. **`pi.Latest` reads at most 16 384 entries of a folder.** What: find the
    newest session of a larger folder. Why: it reads the folder's first
    `maxFolderFiles` entries in directory order and picks the newest of
    those, so with more files `--continue` can pick an older session than
    Pi does. Where: `pi` (`Latest`).

34. **Pi migrates old session files while `follow` reads them.** What: don't
    stream a half-migrated file. Why: Pi rewrites a session file older than
    version 3 when it opens it, while `Follow` may already be reading it, so
    such a session can stream mixed content; start a new session, or attach
    after Pi migrated it (or set `Transcript.RewritesInPlace` for Pi, which
    replays such a rewrite and starts a new stream when its events differ).
    Where: `pi` (`Follow`; detect the header version).

35. **A busy sibling can hide Claude sessions from `list`.** What: count
    only the checkout's sessions toward `claude.List`'s 500, with a
    separate bound on the transcripts read, as `pi.List` does. Why: Claude
    stores are matched by name prefix (`/repo-other`'s shares `/repo`'s),
    and `List` reads the newest 500 transcripts before it drops those that
    ran outside the checkout, so a sibling with 500 newer sessions hides
    all of this checkout's. Where: `claude` (`List`).

36. **A Pi line of 10 MiB or more streams, but the checkpoint fails.**
    What: lift the CLI's 10 MiB line limit in Pi's `Convert` (`pijsonl`'s
    scanner), as its Pi adapter already does. Why: the adapter reads a long
    line whole, so the live view shows it, but `Convert` fails on the
    session, so its checkpoint has no transcript (as before the adapter).
    Where: entireio/cli (`transcript`, `pijsonl`), then `go.mod`.

## Local state

38. **Stream state files are never pruned.** What: remove the state of
    closed sessions after a while (e.g. closed and untouched for 30 days),
    at the start of `entire stream claude`, `pi` or `attach`. Delete a session's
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

## Content caps

39. **Claude's tool results with blocks lose their text.** What: keep the
    text blocks of a `tool_result` whose content is an array (an MCP tool
    returning text and a screenshot) in the result's output. Why: the CLI's
    Claude adapter reads `content` only as a string, so such a result has an
    empty output, live and in checkpoints (and its image is dropped, which
    the live stream would otherwise have to cap). Where: entireio/cli
    (`transcript`, `extractUserContent`), then `go.mod`.

## Rewrites

40. **Rewrites the tail check can't see.** What: detect a transcript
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

## Droid

41. **Droid's Workers.** What: stream a Worker's session (a Droid
    subagent) as a linked child session. Why: Droid writes each Worker's
    session as a sibling file whose header has `callingSessionId` and
    `callingToolUseId`; `entire stream droid` leaves them out (and `list`
    hides them), and the CLI's Droid adapter sets no `result.agent.id`, so
    no `subagent.spawned` can name them. Where: the CLI's Droid adapter
    (mark the launching tool call), then `droid` (find and follow the
    sibling, as `claude` does its subagents, with `Transcript.Subagents`).

42. **Telling a new Droid session apart.** What: identify the session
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

43. **Session switches inside a running Droid.** What: follow the file a
    running Droid switches to (its new-session or resume commands). Why: as
    for Claude's `/clear` (item 24), the first stream goes quiet; `list`
    shows the new session to `attach`. Where: `droid` (`Follow`) and
    `stream/droid`; needs evidence of what Droid writes.

44. **Refused Droid options.** What: decide for the picker (`-r` or
    `resume` without an ID), `--fork`, `resume --fork`, `--cwd`,
    `-w`/`--worktree`, session links, `--last` without `--resume`
    and `resume --last` with more operands. Why: each is refused because the
    session, or its folder, isn't known before droid starts (or, for the
    last two, Droid's reading of the arguments is unverified). Where:
    `stream/droid` (`chooseDroidSession`), with `droid` following a file that
    appears after launch, as for a new session.

45. **Droid's folder naming for punctuated paths.** What: check which name
    Droid gives the session folder of a checkout path with `.`, `_` or other
    punctuation. Why: `Expect` and `Latest` use Droid's rule (only
    slashes become `-`, and on Windows `\` and a drive's `:` too), read from
    its 0.243 and 1.5.0 binaries; the CLI's rule turns every
    non-alphanumeric character into `-`. `Locate` and `List` scan both, but
    a new session or `--last` in a folder named by the other rule would not
    be found. Where: `droid` (`folderName`).

46. **Droid's `--settings` and `FACTORY_HOME_OVERRIDE`.** What: check that a
    runtime settings file can't move the sessions folder, and whether the
    `entire` dispatcher forwards `FACTORY_HOME_OVERRIDE`. Why: `--settings`
    is passed through on the belief that it only merges runtime settings;
    if the dispatcher filters the variable out, `droid` and the observer
    still agree (neither sees it), but not with a `droid` run outside
    `entire`. Where: `stream/droid` (`chooseDroidSession`, the README).

47. **`droid.Latest` picks by modification time.** What: pick what `droid
    --resume --last` picks. Why: `Latest` takes the most recently written
    non-Worker file of the folder (of its first 16 384 entries, as `pi`'s,
    item 33); Droid's own rule may differ (it is given the chosen ID, so it
    can't pick another, but it may not be the one the user meant). Where:
    `droid` (`Latest`).

48. **Droid's `btw` side sessions.** What: decide whether to stream the
    `btw` forks Droid keeps in `sessions/btw/`. Why: they are not in
    the launch folder's session folder, so they are neither followed nor
    listed. Where: `droid`.

49. **`droid.List` keeps a folder's first 16 384 entries, not its newest.**
    What: list the newest sessions of a large session folder. Why: `scan`
    cuts each folder's listing at `maxFolderFiles` entries in directory
    order before `List` sorts newest first, so with more entries `entire
    stream list` can leave out the newest sessions; and Droid writes an
    `<id>.settings.json` beside each `<id>.jsonl`, so the bound is about
    8 000 sessions, not 16 384 (`Locate` refuses such a folder instead, and
    `Latest` has the same cut, item 47). Where: `droid` (`scan`, `List`,
    `Latest`): read the whole listing, keeping only the newest files.

## Cursor

50. **Cursor subagents.** What: stream the transcripts Cursor's subagents
    write (`agent-transcripts/<parent>/subagents/<id>.jsonl`) as linked
    child sessions, with `subagent.spawned`. Why: the parent's transcript
    shows a subagent only as a `Task` tool call without an ID or a result,
    so the adapter can't set `result.agent.id`; `entire stream cursor`
    follows the parent alone. Where: `cursor` (`Follow`: find and follow
    the child files, as `claude` does) and the CLI's Cursor adapter (an ID
    for the launch); the child files get the same in-place rewrites.

51. **Rewrites within a turn.** What: check, with a real session, how often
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

52. **Cursor IDE sessions and chats without a meta.json.** What: list and
    attach sessions that have a transcript but no chat in the CLI's
    session list (the Cursor IDE's agent writes to the same projects
    folder), and chats whose `meta.json` is missing outside the checkout
    root's bucket. Why: the session's folder comes from its chat's
    `meta.json`, since the transcript has no header; without it the
    folder can't be told from the lossy projects folder name, so `list`
    leaves them out and `attach` refuses them (Cursor rebuilds a missing
    `meta.json` from `store.db`, which this package doesn't read). Where:
    `cursor` (`List`, `Locate`), with the IDE's own session store.

53. **Tool results and images.** What: stream what a Cursor tool returned.
    Why: Cursor's transcript has the tool calls but no results; those and
    images live only in its SQLite `store.db`, as for the CLI's
    checkpoints. Where: the CLI's Cursor adapter first (checkpoints have
    the same gap), then nothing here.

54. **Cursor's other folders and modes.** What: follow sessions under
    `CURSOR_DATA_DIR`, `--data-dir`, `--workspace` and `--worktree`
    (`-w`, `--worktree-base`), and print mode (`-p`). Why: all are refused:
    the first two move the transcripts, the next two run Cursor in another
    folder (named after it), and print mode is not an interactive session
    (it could be streamed, but its exit is the session's end). Where:
    `cursor` (`Config.DataDir`, `Expect` with the workspace folder) and
    `stream/cursor` (`chooseCursorSession`).

55. **`--resume -1`, `ls` and the model subcommands.** What: accept
    `--resume -1` (Cursor's latest, as `--continue`), and check the hidden
    `opus`, `sonnet`, `gpt5` and `gpt-5` subcommands (a session with that
    model). Why: `--resume -1` is refused with the picker; `-1` is
    `cursor.Latest`. The model subcommands are passed on (only the session
    options are read) and need checking that they honour
    `--new-session-id`. Where: `stream/cursor` (`chooseCursorSession`).

56. **Verify the rest of the design against a real Cursor.** What: run
    `entire stream cursor` against a local entire-api with `stream-replay
    --check --agent cursor` and check: `--new-session-id` in an
    interactive session; that `--add-dir` doesn't change the projects
    folder; the folder of a symlinked checkout (Cursor names it after the
    physical path, as this package assumes); `--resume <id>` from another
    folder of the checkout; and that `CURSOR_DATA_DIR` moves the
    transcripts in this version. Why: the design comes from
    cursor-agent 2026.10.19's code and file metadata, and the tests use a
    fake. Where: a manual run; fixes in `cursor` or `stream/cursor`. Verified on
    2026-10-27 (cursor-agent 2026.10.19): `--new-session-id` names an
    interactive session (so `Follow` streams that ID only, never another
    new session of the folder), and the rewrite at the second turn
    (dropping the first `turn_ended`) kept one stream; `stream-replay --check` matched
    apart from item 58.

57. **The CLI's Cursor folder name.** What: collapse runs of `-` in the
    CLI's `SanitizePathForCursor`, as Cursor does (`/a/.b` is `a-b`). Why:
    the CLI looks for a transcript in the wrong folder when the path has
    two non-alphanumeric characters in a row. Where: entireio/cli
    (`agent/cursor`).

58. **Messages with several text blocks flatten differently.** What: make
    `stream-replay --check` and entire-api's live snapshot flatten a
    message's text blocks the same way. Why: the checker joins them with
    a blank line (then collapses whitespace), the snapshot concatenates
    them with nothing between, so a Cursor reply written as two text
    blocks reads `[REDACTED]done …` on the server and `[REDACTED] done …`
    in the check; the streamed blocks themselves match `Convert`. Where:
    `tools/stream-replay` (`check.go`), or entire-api's snapshot text.

59. **Folders past 16 384 entries.** What: make `--continue` and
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

## Run summary

60. **"0 of 0 events acked" while events wait.** What: count, in the
    summary of a session left open, the events read but not yet acked from
    the stream itself, not from the saved state. Why: `Status.Summary`
    (`stream/agentrun`) prints `LastAck` of `LastSeq` from the state file, which
    `livestream` saves only on an ack (at most every 2 s), a reset, a new
    stream, close or the stream's end. When
    the server refused every send (a local entire-api whose auth was down
    returned 503 throughout), four events waited and the summary read "0 of
    0 events acked", as if there were nothing to send. Nothing was lost:
    `attach` resumed the same stream and all four were acked. The line
    before it ("Gave up sending the last events …") says so; the count
    contradicts it. Where: `livestream` (expose the numbered and acked
    counts, or save `lastSeq` when events are numbered) and
    `stream/agentrun` (`Status.Summary`).

64. **Windows: renames over a transcript while it is read.** What: make an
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

65. **Windows: the state file's rename retry.** What: retry a stream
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
    written at most every 2 s per session (`stateStore.put`), so the lock
    is taken for a rename far less often than once per ack. Where:
    `livestream` (`state.go` `put`/`save`/`rename`, `lock_windows.go`
    `retryRename`).

71. **Windows: keep Claude's transcript open between reads.** What: check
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

72. **Windows: a transcript kept open and renamed away.** What: see a
    transcript kept open between reads (`NeverReplaced`) that was renamed
    to another name, e.g. by comparing the handle's final path
    (`GetFinalPathNameByHandle`) with the transcript's. Why: its link count
    (`samePath`) shows a delete or a POSIX rename over it, but not a rename
    of it elsewhere with a new file then created at its path: the source
    would read on in the moved file. Pi never does that; nothing else is
    expected to. Where: `sessionsource` (`park_windows.go`; the path would
    have to come with the `Transcript`).

73. **Windows: Pi's transcript held if Pi starts renaming over it.** What:
    recheck Pi's session writes on each Pi upgrade, and drop
    `NeverReplaced` in `internal/pi` if Pi ever replaces its session file
    by a rename (e.g. `write-file-atomic`). Why: on Windows Pi's transcript
    is kept open between reads, and a rename over a held file fails in the
    writer (windows-test, 4f0fb6b: Node `renameSync` EPERM, the stream read
    on in the old file); Pi 0.x appends (`appendFileSync`) and rewrites in
    place (`openSync(file, "w")`), both checked to stream whole. Where:
    `internal/pi` (`follow.go`), Pi's `dist/core/session-manager.js`.

70. **Resume from a saved offset.** What: resume a stream (`ResetTo` at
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

## Distribution

61. **Remove the self-update after the testing phase.** What: delete
    `internal/selfupdate` and its call, `agentrun.SelfUpdate`, which
    `internal/stream` runs before `claude`, `pi`, `droid`, `cursor` and
    `attach`. A released
    build's `claude`, `pi`, `droid`, `cursor` and `attach` start `entire
    plugin upgrade stream` in the background, at most once an hour (stamp,
    log and last-run version in `os.UserCacheDir()/entire-stream`; always
    on for a release, with no switch to turn it off yet). Why:
    it keeps testers current, but a plugin that upgrades itself is the
    CLI's job, not this one's. Where: `internal/selfupdate`,
    `stream/agentrun`, `internal/stream`, the archtest table. Before relying
    on it, check that `entire plugin install`/`upgrade` works while entireio/entire-stream is internal: the
    CLI lists tags with git's credentials but downloads release assets with
    a plain HTTPS GET, so an upgrade from a non-public repo may fail (it
    would show in `self-update.log`). On Windows this needs a CLI with
    entireio/cli#3074: earlier ones can't replace a running
    `bin\entire-stream.exe`, so the upgrade fails while any run is going.

## Agent contract tests

66. **A session launched in a subfolder: the transcript is under the git
    root's folder.** What: predict, and look for, a Cursor transcript in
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

67. **Cursor's contract test on Windows.** What: run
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

68. **Windows: a Pi or Droid session started through a link.** What: find,
    in `Locate`, `Latest` and `List`, a session whose recorded cwd is a
    link (or junction) to a folder of the checkout: resolve the header's
    cwd before checking it is inside the checkout and, for Pi, look in the
    session folder named after it. Why: Windows doesn't resolve links in a
    process's current folder, so pi 1.5.2 and droid 1.8.0 started directly
    (not through `entire stream`, whose `LaunchDir` starts them in the
    resolved folder) in `C:\...\linked`, a link to the checkout, write
    `linked` as the header's cwd, and Pi without `--session` also names
    its session folder after it (`--C--...-linked--`); Droid names its
    folder after the resolved path. `entire stream attach`, `list` and a
    `--continue` miss those sessions. On Unix the cwd is the resolved path,
    and Claude resolves it on Windows too (its case passes). Found by the
    contract tests' `symlink` case on `windows-latest`, which Pi and Droid
    skip there until this is fixed. Where: `pi` and `droid` (`locate.go`,
    `checkout.contains`), the tests' skips.
