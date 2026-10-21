# Claude hook observer: external command MVP

`cmd/entire-stream` builds `entire-stream`. The existing Entire external-command
dispatcher invokes it for `entire stream`, forwarding arguments and stdio. All
streaming and hook installation code lives here. There is no dependency on the
CLI's Go module, agent interfaces, session storage, or checkpoint lifecycle.

## Commands and consent

- `entire stream`: start a read-only observer for the current git checkout.
  First use offers to install hooks; the default answer is **No**. Without an
  interactive input, use the explicit install command or `--install-hooks`.
- `entire stream --install-hooks`: consent to install/update hooks and start.
- `entire stream hooks install`: install hooks (and, best-effort, the Pi
  extension) without starting a stream.
- `entire stream hooks uninstall`: remove only this plugin's hook entries
  and its Pi extension.
- `entire stream hook`: internal callback receiving Claude's native JSON on
  stdin. With no `ENTIRE_STREAM`, it returns without reading stdin or doing I/O.
- `entire stream agent-help [--json]`: plugin help, also reachable through
  `entire agent-help stream` on CLIs supporting plugin help delegation.

`--cwd DIR` chooses a checkout; the observer and configuration use its git root.
`--server` selects a **literal-loopback HTTP URL** (default
`http://127.0.0.1:8787/acp`). `--claude-config-dir` selects Claude's home, otherwise
`CLAUDE_CONFIG_DIR` or `~/.claude` is used. Entire filters environment variables
when dispatching external commands: pass the flag for a custom Claude home, or
set `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` to forward that variable. `ENTIRE_STREAM`
is already forwarded under the CLI's `ENTIRE_*` allowlist.

The plugin prints an ephemeral `ENTIRE_STREAM='http://127.0.0.1:PORT/hook#TOKEN'`
value. Copy it into another terminal at the selected checkout root and start
Claude there. Only processes inheriting that value participate. An already
running Claude cannot inherit it retroactively. Stopping the observer doesn't
stop Claude; unset the variable and restart Claude to opt a terminal out.
Installing hooks is **not** consent to automatically share future sessions.

## Local configuration

Claude supports a `hooks` section in `.claude/settings.local.json`; a separate
`hooks.local.json` is unnecessary. See the upstream
[settings](https://code.claude.com/docs/en/settings) and
[hooks](https://code.claude.com/docs/en/hooks) references. Lists merge across
settings scopes, so these hooks coexist with shared checkpoint hooks. Managed
Claude policy can disable local hooks; the plugin does not bypass that policy.

The installer adds `SessionStart`, `UserPromptSubmit`, `Stop`, `StopFailure`,
`SessionEnd`, `SubagentStart`, and `SubagentStop` command hooks. Each runs the literal **`entire stream hook`**, with a
2-second Claude timeout. No repository-relative executable or script is
installed. Using Entire's dispatcher also supports managed plugins whose bin
directory is added to PATH by Entire rather than by the user's shell.

First-use consent reads stdin synchronously; it never leaves a background reader
behind. Ctrl-C uses normal process interruption at this prompt, exiting without
installing hooks. Graceful signal-driven shutdown starts only once the observer
runs. For embedded/test callers of `streamcmd.Run`, cancellation is checked before
and after consent input: a context cannot interrupt an arbitrary caller-owned
`io.Reader`. Use `--install-hooks` for explicitly consented noninteractive use.

Safety and ownership:

- Only `.claude/settings.local.json` is edited; shared settings, permissions,
  checkpoint hooks and global Claude configuration are not changed.
- Installation is idempotent. Unknown JSON fields and other hook commands are
  preserved, including when they share a matcher group with our command.
- Removal matches only command hooks with exactly `entire stream hook`. Empty
  groups created by removing our entries disappear; other entries remain.
- The local settings file must be **untracked**. If it isn't already ignored,
  the installer adds `/.claude/settings.local.json` to the git common directory's
  `info/exclude`, which also works with linked worktrees. `.gitignore` is not
  edited. Uninstall retains the exclusion and settings file because other local
  settings may depend on them.
- Repository and git-common roots are resolved through git, not guessed from a
  `.git` pathname. Directory/file symlinks under those roots are refused.
  Reads are bounded; writes use a same-directory atomic rename and private
  permissions. Malformed JSON fails closed.
- A temporary exclusive lock prevents concurrent plugin installers. A crashed
  installer can leave `.entire-stream-hooks.lock`; remove it only after checking
  no installer is still running. A second read detects concurrent local-settings
  edits; it is not a transaction with Claude or other config editors.

The plugin can be installed independently of Entire checkpointing. Long term,
`entire enable` could offer/install these hooks too, but that requires a separate
CLI product change. The external-command dispatcher itself installs no hooks.

## Observation pipeline

```text
Claude's native hooks -> entire stream hook -> authenticated loopback receiver
                                                   |
Claude JSONL transcript <--------------------- session discovery
          |
  native filesystem notifications (fsnotify)
          |
  debounced incremental reader -> ACP updates -> local debug server -> web UI
```

Callbacks extract session ID, cwd, transcript path and lifecycle event, plus
subagent ID/type and its transcript path when supplied.
They discard prompts, tool payloads and additional-context fields. Hook stdout
and stderr stay empty and all observer errors are nonblocking; the local HTTP
handoff has a 150 ms deadline. Network writes to ACP happen only in the
long-running observer, not in an agent hook. The receiver rejects browser
Origins, requires a random bearer token, and has a bounded queue (128 events).
Root hooks must match the selected checkout. Child hooks can report a different
cwd (an isolated agent worktree), but their parent transcript must still match
the store independently derived from the selected checkout. Refused events are
reported once, with one generic message.
Each event is at most 16 KiB, except Pi messages and prompts (up to 4 MiB).

Transcript paths are verified against the selected Claude home and the encoded
checkout directory. Session IDs cannot name paths or devices. The observer
never roots a read at a hook-supplied path's parent. `internal/localfs` provides
rooted no-symlink opens; a user-managed symlink at Claude's configured home is
allowed, but links inside its project store are not.

The observer uses **fsnotify native filesystem notifications**: kqueue on macOS,
inotify on Linux, and ReadDirectoryChangesW on Windows. It watches the containing
project directory and opted-in parents' subagent directories, not individual
transcript inodes. Subscriptions are shared when missing directories use the
same ancestor; moving one watch cannot detach its siblings. If the store doesn't exist yet,
it watches the nearest existing ancestor and moves down as directories appear;
it creates no agent-owned directories. Directory removal/recreation reattaches
the watch. Subscription precedes the initial scan so concurrent writes aren't
lost between discovery and watching.

Hooks and file notifications schedule a read 250 ms later, coalescing bursts
without indefinitely postponing a pending read. One event loop serializes reads
and forwarding. Notifications received during a read stay queued and schedule a
follow-up read. Only opted-in root sessions and children within their own
subagent directories are read; unrelated root transcripts never opt themselves
into streaming. Some native directory notifications
require conservatively reconciling all known active sessions.

Reads consume complete newline-terminated records and advance byte offsets only
after successful delivery. Partial records and delayed flushes get a short retry
window, ending after **one second without progress or a new notification**. Then
the read timer is disabled completely: a review session sitting for days causes
no recurring stat/open/read calls. Its next file change or hook wakes it again.
A stranded partial record waits for the next write, never for an endless timer.
Available backlog continues draining in bounded batches even without another
notification: at most 4 MiB / 128 records per pass and 64 open root sessions;
closed sessions free their slot (a closed Claude root only once all its
subagents reported their stop). A record over 4 MiB is skipped and reported.
Claude subagents are bounded separately: 256 across all roots, with
child-directory discovery bounded to 1024 entries per directory; exceeding a
limit stops the observer with a diagnostic. The debug server separately caps
retained child links at 256 per parent, warning and ignoring excess links while
still accepting existing children's lifecycle updates. This is not a global
memory/session cap for the debug server.

Watcher queue overflow is reported and triggers reconciliation of known active
transcripts from their saved offsets. Other watcher failures stop the observer
with an error—there is no silent polling fallback. Existing content at discovery
is marked as replay. Transcript truncation or inode replacement still stops the
observer rather than replaying duplicate text; directory watching ensures this
condition is detected instead of silently losing the subscription.

Native Stop hooks can precede an async transcript flush, unlike the old
checkpoint-hook path's synchronization. End markers wait for 750 ms of quiet
reading after the hook; this is a bounded best-effort settling period, not a
Claude flush guarantee. A next-turn hook requests an immediate drain of the
previous turn. StopFailure carries an error stop reason, kept when SessionEnd
follows at once; a SessionEnd right after a turn's end doesn't end it again.
A SessionStart for a closed session (a resume) announces it again: the server
shows it live and it continues where it stopped; nothing is replayed.

User messages, assistant text/thinking, tool starts and results are translated
into ACP `session/update` notifications. Unknown/meta-context records are
ignored; images get a placeholder. Hooks don't emit duplicate prompt content.
`_meta.entire.observer.readOnly` disables the web composer and makes the server
refuse control requests before tracking them. Observer `turnEnd` metadata also
closes the server's turn: there was no ACP prompt request to answer.

### Pi sessions

`hooks install` also writes `.pi/extensions/entire-stream/index.ts` (locally
excluded, best-effort, never over someone else's file; uninstall removes it
only if it starts with the extension's header line). Pi plays the hooks'
part through that extension: with `ENTIRE_STREAM` set to a local observer
endpoint, it POSTs the same receiver `SessionStart`, `TurnStart` (with the
prompt), `TurnEnd` (with `failed` when the last answer stopped on an error),
`SessionEnd`, `Branch` and `Preview` events, plus `Message` events for a
subagent without a session file. It posts with `node:http`, so the
`HTTP_PROXY` Pi applies to `fetch` never sees the content. Lifecycle events
go out in order; requests time out quickly and only shutdown waits, at most
about 1 s. If an event was lost, `SessionEnd` carries `failed`, which the
observer turns into `incomplete` (not a failed turn).

Pi's session file (`<pi-agent-dir>/sessions/--<cwd>--/*.jsonl`, or
`--pi-session-dir`) is the content source, read like a Claude transcript. A
session with neither file nor parent (`pi --no-session`) is reported once
and not streamed. With a flat `--pi-session-dir`, a session registers once
its file has a complete header naming this checkout. If Pi's sessions can't
be watched at startup, the observer reports `Pi not observed: <err>` and
runs without Pi; a later Pi watch failure stops the observer. An entry whose
parent was never read (a skipped one) doesn't move the branch, and a
skipped record marks the session `incomplete`. The
extension's no-op `tool_call` handler makes Pi write the assistant message
that made a call before running the tool, so a subagent's launch is in the
parent's file before the child reports itself. A `SessionStart` for a
session already observed (`/reload`, a resume) cancels a pending
`SessionEnd` (an open turn still gets its end); a closed one reopens as
above.

- **Previews** (answer text, thinking, tool partial output; at most one per
  key and kind every 100 ms) are forwarded live with `_meta.entire.preview`
  and never during replay. The debug server keeps them out of replay history; the
  message read from the file carries `_meta.entire.replaces` with the
  preview's key, and the viewer swaps it in. A tool preview is forwarded only
  while its call is open (read from the file, no result yet). Claude gets no
  previews because its transcript batches show progress well enough; Pi
  writes a message to its file only once it's complete, so these previews
  are the only way to show an answer in progress.
- **First prompt:** Pi writes a new session's file only at its first
  answer, so `TurnStart` carries the prompt (text only, at most 512 Ki
  characters). While the file doesn't exist, the observer sends it at once
  as a final `user_message_chunk` with `entryId` `prompt`; the file's
  matching user entry is not sent again, and branch moves drop and resend
  it under that id. Later prompts are in the file before their answer.
  Still late (after the first answer's preview): a prompt with images or
  over 512 Ki characters, and every first prompt with `--pi-session-dir`
  (the session registers only once its file exists; no previews either). A
  `/fork` at a root user entry can show its prompt twice (rare).
- **Branch moves:** every update carries `_meta.entire.entryId`. Pi writes
  nothing for `/tree`, so the extension reports old and new leaf; the
  observer sends one `drop` event with the entry ids that left the branch
  and resends the stored updates of entries that came back (the last 4096
  entries). A missed move is applied from the next entry's `parentId`.
- **Subagents:** the extension sets `ENTIRE_STREAM_PARENT` to its session
  id, so any `pi` the session starts reports that parent. A child with a
  file is linked at once (`subagent_spawned`); a file-less child is matched
  by its first prompt (`Task: …`) to the parent's open `subagent` calls
  (single, parallel and chain tasks, `{previous}` as a wildcard) and linked
  with that call's `toolCallId`; every child of a parallel or chain call is
  listed on that call's card with its own state. Its messages are numbered:
  a gap, an unreadable message, a `SessionEnd` with a higher last number, a
  failed delivery, or no `SessionEnd` before the parent's call result or
  session end marks it `incomplete`. Its end state (completed, failed, cancelled) comes from its
  last `stopReason` (cancelled when its session ends mid-turn), otherwise
  completed if its call completed, else cancelled. The card lists every
  child and shows the call's token totals (`_meta.entire.subagentUsage`,
  summed from the result's details) and agent names.

## Subagents

Root opt-in includes its child transcripts. On discovery/resume, the observer
scans only that root's standard `<session-id>/subagents/agent-<agent-id>.jsonl`
store and watches subsequent changes. Native `SubagentStart`/`SubagentStop` hooks
supply identity and lifecycle, with no per-tool callbacks. Directory events and
hooks converge on one reader per child; duplicate discovery does not replay text.
On overflow, reconciliation also discovers child files whose creation event was
lost. All directory components and transcript leaves retain the no-symlink policy.

Each child gets a parent-scoped ACP ID (`<root>:agent:<agent-id>`). The existing
viewer shows the linked child conversation and its text, thinking, tools and
results. Labels include the agent ID so multiple Explore agents remain distinct.
Read-only protection is inherited at link creation, including descendants and
children created before the parent's read-only announcement. Setup metadata does
not suppress initial transcript backfill; child lifecycle remains live while a
parent is replaying its own history.

A background Agent call's launch-time tool result is **not** completion. Neither
parent Stop nor SessionEnd ends the child reader. SubagentStop drains complete
records through the normal settling window before emitting child completion;
child StopFailure is reported on the child, not the parent. Duplicate stops do
not duplicate completion. Other Claude hooks may keep an agent running after
SubagentStop, so later conversational writes resume the same child. Finished and
idle children have no recurring read timer, but still react to filesystem events.

Historical children are replayed without guessing completion from EOF. If their
stop hook happened before attachment, their final lifecycle state is unknown.
Links use the owning root's `session_id`; the observer does not invent deeper
parentage or a tool-call association when native hook metadata supplies neither.
The documented standard transcript layout is supported; arbitrary alternate
`agent_transcript_path` values are refused. No agent control capability is added.

After upgrading from the initial observer, run `entire stream hooks install` to
add the two lifecycle hooks. First use also offers this repair with consent;
existing user hooks and checkpoint hooks are retained.

## Prototype boundaries

- **Content is unredacted**, including thinking and tool inputs/outputs. The
  debug server has no authentication. Only run it when needed. Remote upload,
  production credentials and redaction policy are deliberately not implemented.
- This uses the debug server's existing ACP mirroring conventions over HTTP/1.1,
  not a full ACP agent implementation or production Streamable HTTP transport.
- No prompts, permission decisions, cancellations, or terminal injection.
- No images, plans, token/cost totals, or guaranteed token-level deltas.
- Start Claude from the selected checkout root with the same Claude home. If
  your Claude setup selects a different config location (for example through
  settings), pass its actual home explicitly. Respect the settings location your
  Claude version loads when using its own managed worktree workflow.
- Native watching is intended for local disks; NFS/SMB and other network or
  virtual filesystems may not deliver reliable notifications. On macOS, kqueue
  may open descriptors for every entry in a watched directory, so large Claude
  stores can hit open-file limits. Watch setup/runtime errors are surfaced.
- No reconnect/outbox yet: a failed POST stops the observer rather than retry
  an ambiguous delivery. After restarting the debug server, restart the observer
  and Claude with the new opt-in value. Abrupt agent exits can leave sessions
  appearing active when no SessionEnd arrives.

## Development and migration

Build/install instructions are in the [README](../README.md). `go test -race ./...`
tests config merge/removal, tracked/symlink refusals, first-use consent, raw hook
mapping, safe reads, transcript offsets, bounded idle scheduling, native watcher
creation/recreation, overflow recovery, child discovery/deduplication, safe
subagent paths, background completion, replay, and inherited read-only behavior.
`scripts/observer-smoke.py` runs **stock CLI dispatch** and the exact installed
hook commands in a temporary checkout without Entire enabled. It verifies
local exclusion, preservation of existing settings, filesystem-triggered ACP
updates after the retry window expires, turn/end state, a background child that
continues after its parent closes, partial child flushes, and uninstallation.
No Claude/model API calls are made.

The earlier implementation added a built-in command to the sibling CLI. Those
changes have been removed. If you installed a CLI built from that version,
rebuild it without the built-in `stream`: built-ins win over external commands.
