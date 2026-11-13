# Stream follow-ups

What is left after [the Claude stream spec](specs/claude-stream.md)
([plan](specs/claude-stream-plan.md)), `entire stream pi`, `entire
stream droid` and the overlap heads-up. Each item says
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
   current folder), called by `streamcmd` once before streaming; then decide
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

9. **Codex on the final path.** Pi, Droid and Cursor are done (`internal/pi`, `entire stream pi`; `internal/droid`, `entire stream droid`; `internal/cursor`, `entire stream cursor`). What: an agent package for Codex, next to `internal/claude`: where its transcripts live, when they change (its hooks or file events), and which CLI adapter to build. Why: the ACP prototype streamed Codex; it is deleted, and nothing streams Codex now. Where: a new `internal/codex` and a `streamcmd` subcommand; nothing changes in `sessionsource` or `livestream`, except that the CLI has no records adapter for Codex yet: it needs one (its converter already writes per-call usage and model on checkpoint lines, and the adapter should carry them in `usage` as Claude's does, so live and stored agree). Copy what helps from git history: commit `ef1e35c` is the last with the prototype: its `internal/stream` (Codex attachment over its app-server, Codex event mapping; native Codex fixtures in the root `testdata/stream/`). Copy, don't restore it as a package.

## Client robustness

10. **`Retry-After` and jitter.** What: honour `Retry-After` on 429/503 and add
    jitter to the backoff. Why: the backoff (250 ms doubling to 10 s) ignores
    the server's hint, and many clients after an outage retry in lockstep.
    Where: `livestream` (`Stream.retry`, `Client.backoff`).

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
    `streamcmd` already refuses before launching.

14. **Windows.** What: enforce the per-session state locks and refuse symlinks
    on Windows, and run the suite there. Why: the locks are no-ops and
    `O_NOFOLLOW` is Unix only (`os.Root` still blocks escapes), and nothing
    was tested on Windows. Where: `livestream` (`lock_other.go`, state), and
    `streamcmd` (`nofollow_other.go`), then add `windows` to the release's
    `goos` (`.goreleaser.yaml`).

15. **Human check of the interactive TUI.** What: check permission prompts,
    Ctrl-C and `/resume` under `entire stream claude` behave exactly as
    without it. Why: interactive sessions stream (checked by hand), but these
    interactions were never checked. Where: the plan's phase 7 item; fix in
    `streamcmd` (`launch`) if anything differs.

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
    give it per-session URLs so `streamcmd` can print a deep link, and have
    entire.io's production viewer render live sessions. Why: the v2 fixes are
    uncommitted in `web-viewer-v2`, the live link today is the API's event
    stream URL, and production has no live view yet. Where: `web-viewer-v2`,
    then `streamcmd` (`liveLink`), and entire.io.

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
    `gh release download` steps. Windows archives wait for item 14 (`goos`
    in `.goreleaser.yaml`).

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

24. **`/clear` and `/resume` inside Claude switch sessions.** What: follow
    the session Claude switches to. Why: `/clear`, or `/resume` of another
    conversation inside a running Claude, starts a new session ID that
    `entire stream claude` doesn't follow; the first session's stream goes
    quiet (`entire stream list` shows the new ID at the top, to `attach` it by
    hand). Where: `claude` (`Follow`: notice a new transcript in the store
    whose first lines continue the followed one) and `streamcmd`; needs
    evidence of what Claude writes on a switch.

25. **Attached sessions are never closed.** What: an end signal for a
    session `entire stream attach` follows. Why: a session someone else
    started has none, so its stream stays open until the next run or the
    server's retention, and drops out of the session list after 1 h of
    silence (still reachable by ID). Where: `claude` (e.g. Claude's process
    gone and the transcript quiet) or the server's heartbeat (item 8).

26. **The `--resume` picker and an ID-less `--fork-session`.** What: support
    them under `entire stream claude`. Why: both are refused, since the
    session's ID must be known before Claude starts. Where: `streamcmd` plus
    `claude` (follow the transcript that appears in the store after launch),
    if users need them.

27. **Other claude options that change where the session is.** What:
    decide for `--worktree` (`-w`), `--from-pr`, `--teleport`, `--cloud`,
    `--bg` and `--no-session-persistence`. Why: they run the session in
    another folder, elsewhere, or without a transcript; `entire stream claude`
    passes them through and then streams nothing ("wrote no transcript").
    Where: `streamcmd` (`chooseSession`: refuse them with a hint, or follow).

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
    `pi` (`Follow`: notice a new file in the folder) and `streamcmd`.

30. **Pi's `--session-dir`, `PI_CODING_AGENT_SESSION_DIR` and `sessionDir`
    setting.** What: follow sessions in the folder they name. Why: all three
    are refused, since `pi` looks only in
    `<PiHome>/sessions`. Also, `CheckSessionDir` checks Pi's two settings
    files separately, while Pi merges the project's over the global one,
    and Go's JSON decoding matches `sessionDir` case-insensitively, so it
    can refuse a setting Pi cancels or ignores (conservative: it never lets
    one through). Where: `pi` (`Config`, `Expect`, `Locate`, `List`,
    `CheckSessionDir`) and `streamcmd` (`choosePiSession`).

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
    (`launchConfig.env`). Where: `streamcmd` (`runClaude`, `runPi`: set
    `launchConfig.env`).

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
    the state directory, using `claim` for the lock) and `streamcmd` (call
    it from `startStreaming`). An earlier build's `streaming.json` and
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
    `streamcmd`; needs evidence of what Droid writes.

44. **Refused Droid options.** What: decide for the picker (`-r` or
    `resume` without an ID), `--fork`, `resume --fork`, `--cwd`,
    `-w`/`--worktree`, session links, `exec`, `--last` without `--resume`
    and `resume --last` with more operands. Why: each is refused because the
    session, or its folder, isn't known before droid starts (or, for the
    last two, Droid's reading of the arguments is unverified). Where:
    `streamcmd` (`chooseDroidSession`), with `droid` following a file that
    appears after launch, as for a new session.

45. **Droid's folder naming for punctuated paths.** What: check which name
    Droid gives the session folder of a checkout path with `.`, `_` or other
    punctuation. Why: `Expect` and `Latest` use Droid 0.243's rule (only
    slashes become `-`), read from its binary; the CLI's rule turns every
    non-alphanumeric character into `-`. `Locate` and `List` scan both, but
    a new session or `--last` in a folder named by the other rule would not
    be found. Where: `droid` (`folderName`).

46. **Droid's `--settings` and `FACTORY_HOME_OVERRIDE`.** What: check that a
    runtime settings file can't move the sessions folder, and whether the
    `entire` dispatcher forwards `FACTORY_HOME_OVERRIDE`. Why: `--settings`
    is passed through on the belief that it only merges runtime settings;
    if the dispatcher filters the variable out, `droid` and the observer
    still agree (neither sees it), but not with a `droid` run outside
    `entire`. Where: `streamcmd` (`chooseDroidSession`, the README).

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
    `streamcmd` (`chooseCursorSession`).

55. **`--resume -1`, `ls` and the model subcommands.** What: accept
    `--resume -1` (Cursor's latest, as `--continue`), and the hidden
    `opus`, `sonnet`, `gpt5` and `gpt-5` subcommands (a session with that
    model). Why: they are refused with the picker and the other
    subcommands; `-1` is `cursor.Latest`, and the model subcommands need
    checking that they honour `--new-session-id`. Where: `streamcmd`
    (`chooseCursorSession`).

56. **Verify the rest of the design against a real Cursor.** What: run
    `entire stream cursor` against a local entire-api with `stream-replay
    --check --agent cursor` and check: `--new-session-id` in an
    interactive session; that `--add-dir` doesn't change the projects
    folder; the folder of a symlinked checkout (Cursor names it after the
    physical path, as this package assumes); `--resume <id>` from another
    folder of the checkout; and that `CURSOR_DATA_DIR` moves the
    transcripts in this version. Why: the design comes from
    cursor-agent 2026.10.19's code and file metadata, and the tests use a
    fake. Where: a manual run; fixes in `cursor` or `streamcmd`. Verified on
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
    the stream itself, not from the saved state. Why: `statusWriter.summary`
    (`streamcmd`) prints `LastAck` of `LastSeq` from the state file, which
    `livestream` saves only on an ack, a reset, a new stream or close. When
    the server refused every send (a local entire-api whose auth was down
    returned 503 throughout), four events waited and the summary read "0 of
    0 events acked", as if there were nothing to send. Nothing was lost:
    `attach` resumed the same stream and all four were acked. The line
    before it ("Gave up sending the last events …") says so; the count
    contradicts it. Where: `livestream` (expose the numbered and acked
    counts, or save `lastSeq` when events are numbered) and `streamcmd`
    (`summary`).

## Distribution

61. **Remove the self-update after the testing phase.** What: delete
    `internal/selfupdate` and its call in `streamcmd.Run`. A released
    build's `claude`, `pi`, `droid`, `cursor` and `attach` start `entire
    plugin upgrade stream` in the background, at most once an hour (stamp,
    log and last-run version in `os.UserCacheDir()/entire-stream`; always
    on for a release, with no switch to turn it off yet). Why:
    it keeps testers current, but a plugin that upgrades itself is the
    CLI's job, not this one's. Where: `internal/selfupdate`, `streamcmd`,
    the archtest table. Before relying on it, check that `entire plugin
    install`/`upgrade` works while entireio/entire-stream is internal: the
    CLI lists tags with git's credentials but downloads release assets with
    a plain HTTPS GET, so an upgrade from a non-public repo may fail (it
    would show in `self-update.log`). On Windows this needs a CLI with
    entireio/cli#3074: earlier ones can't replace a running
    `bin\entire-stream.exe`, so the upgrade fails while any run is going.

## Overlap heads-up

62. **Edits spelled through a link outside the checkout.** What: send a
    `files.edited` path that Claude wrote through a link outside the
    checkout (a session launched from `~/link/sub` where `~/link` points at
    the checkout, editing `~/link/sub/a.go`). Why: such a path isn't sent
    today. Only the resolved working folder and the root (as given and
    resolved) place a path, because the launch folder as given differs from
    the transcript's cwd that a resume or attach knows: using it would give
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

63. **`claude.HooksOff` reads only files.** What: also report hooks turned
    off by the MDM profiles (`/Library/Managed Preferences/[<user>/]` plists
    on macOS, the HKLM policy key on Windows), the server-managed settings,
    and a project's `.claude/settings.json` / `settings.local.json`. Why:
    Claude Code 2.1.322 reads `disableAllHooks` and `allowManagedHooksOnly`
    from those too; when one of them turns the hook off, the agent gets no
    heads-up and nothing says why (people are still told). The managed
    settings file and its `managed-settings.d/` drop-ins and the Claude
    home's `settings.json` are checked today, merged in Claude's order (a
    later value wins), at most 64 drop-ins besides the base file: later
    ones are unread. Where: `internal/claude`
    (`hooks.go`), reporting only, never writing.

64. **Claude worktrees outside the checkout.** What: send the edits made in
    a worktree of the repo that is not under the checkout (`git worktree
    add ../other`, or a Claude worktree of another checkout). Why: only
    Claude's own `.claude/worktrees/<name>/` inside the checkout is
    re-rooted (`claude.rebaseWorktree`); a path anywhere else outside the
    root is dropped, so two sessions editing one file through different
    worktrees don't overlap. Mapping it needs the worktree list of the repo
    (`git worktree list`), which changes over time, and the events must
    stay a pure function of the transcript. Also: a subagent running with
    worktree isolation has the parent's working folder in its edit hook,
    so its relative paths (Claude's tools use absolute ones) would be
    placed against the parent's folder. Where: `internal/claude`
    (`edits.go`), with the worktree list fixed when the stream starts or
    taken from the transcript.

65. **A lean live-session listing.** What: ask entire-api for a listing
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

66. **The agent's note on BSD.** What: check that the other end of the
    heads-up socket is this user's on FreeBSD, OpenBSD and NetBSD too
    (`LOCAL_PEERCRED`/`getpeereid`, `SO_PEERCRED` on OpenBSD), as Linux
    (`SO_PEERCRED`) and macOS (`LOCAL_PEERCRED`) are checked today, and
    then give the agent its note there. Why: without a peer check the
    heads-up fails closed (no socket, no hook: the agent isn't told, people
    still are), since the folder's mode alone would trust any caller that
    got in. Where: `internal/streamcmd` (`peer_other.go`, one
    `peer_<os>.go` per system with `golang.org/x/sys/unix`, setting
    `peerCredentials`).

67. **Other agents' edits and notes.** What: `Transcript.Edits` for Pi,
    Droid and Cursor (and Codex and OpenCode once they stream), and an
    agent note through each agent's own hook or plugin mechanism. Why: only
    Claude sessions send `files.edited`, so other agents' sessions neither
    cause nor get overlaps (their `attach` accepts `--no-heads-up` and asks
    nothing). Where: each agent package (an `edits.go` like
    `internal/claude`'s: its edit tools and path fields, its working
    folder), and in `streamcmd` the agent's hook and `startHeadsUp` for its
    commands; nothing in `sessionsource` or `livestream`.

68. **Branches.** What: name the other session's branch in the note, the
    status log and `list --live`. Why: transcript records carry no branch,
    so two sessions on different branches overlap as if on one, and the
    note can't say whether the overlap matters. Where: `session.open`
    (`sessionsource`, a format bump) or the server's own lookup, then
    `streamcmd` (`overlapSentence`, `listlive.go`).

69. **Shell-command edits.** What: count files changed by `rm`, `mv`,
    `sed -i` and editors run through Bash. Why: only Claude's edit tools
    count, so a file rewritten by a shell command overlaps with nothing.
    Where: an agent-side parser in the agent package (`internal/claude`),
    behind `EditNaming`, deterministic from the transcript (a format bump).

70. **Heads-up in the replay tool.** What: have `tools/stream-replay` set
    `Edits` (the root and working folder from flags) and `--check` compare
    the server's stored paths (`stream_session_paths`) with the
    transcript's edits. Why: replays send no `files.edited` today, so the
    contract check doesn't cover it; only unit tests and the local
    end-to-end run do. Where: `tools/stream-replay` (`main.go`, `check.go`).

71. **Case-insensitive filesystems.** What: fold path case on macOS and
    Windows checkouts, or let the server match paths without case. Why:
    `Src/A.go` and `src/a.go` are one file there but two paths here, so
    two sessions spelling it differently don't overlap. Where:
    `sessionsource` edits (`edits.editPath`, a format bump) and
    `streamcmd`'s `list --live --touching` paths, or entire-api's path
    match.

72. **Claude's hook behaviour, checked end to end.** What: check against a
    real Claude (2.1.322 or later) whether the Claude home's
    `disableAllHooks` blocks hooks passed with `--settings` (`HooksOff`
    reports that it does), and that the managed settings' paths and
    `allowManagedHooksOnly` are what `HooksOff` reads. Why: verified end
    to end are that `--settings` hooks run, that their `additionalContext`
    reaches the agent, that `PostToolUse` fires inside subagents, and
    (2.1.322, a logging hook) that every hook input carries `session_id`
    (a subagent's, its parent's) and that only a subagent's carries
    `agent_id`, also under `claude --agent` (whose main agent has only an
    `agent_type`): the subcommand keeps the note for the streamed
    session's main agent by these. A wrong `HooksOff` makes the status log
    say the agent is told when it isn't, or the reverse. Where: the
    end-to-end run (`entire stream claude` against a local entire-api),
    then `internal/claude` (`hooks.go`).

73. **Overlaps while the root session is idle.** What: when the root
    session has had no event for over an hour (the live-session idle
    window) but one of its subagents still streams, ask entire-api about
    the most recent live child instead (or have the server count a family
    open while any member is). Why: only the root is asked, and entire-api
    answers `[]` for a root idle over an hour even while a subagent edits,
    so its overlaps are reported only once the root has an event again:
    nothing is lost, but the heads-up comes late, after a long subagent
    run. Where: `internal/streamcmd` (`startHeadsUp`: the session asked,
    from the starter's live streams), or entire-api's overlaps route
    (the family's open check).

74. **The hook's program under the self-update.** What: give Claude's
    heads-up hooks a program path that stays valid for the whole run, or
    have the hook subcommand check that the `entire stream` it reaches is
    the same build. Why: the hooks run `os.Executable()`'s path, fixed when
    claude starts; the self-update (follow-up 61) may replace the plugin's
    binary while the run goes on, so the hooks then run a newer
    `heads-up` (whose command line or socket protocol may differ) or, if
    the path is removed or renamed, fail every time (the agent is no
    longer told; people still are). Where: `internal/streamcmd`
    (`hookAgent`: a copy or hard link of the binary in the private socket
    folder for the run, removed with the socket; or a version in the
    socket's answer), and `internal/selfupdate` (not replacing the binary
    of a running `entire stream claude`).
