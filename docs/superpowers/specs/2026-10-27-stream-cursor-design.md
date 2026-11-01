# `entire stream cursor`: design note

Status: **stopped before building.** Cursor rewrites its transcript in place
once per turn, so byte-offset following can't handle it. This is the same
kind of blocker Droid has (see the Droid note), but the rewrite is in a
different place. Section 1 gives the evidence, section 2 the fix, and
sections 3 to 9 the agent design to build once the fix is agreed.

Sources:
- `cursor-agent` 2026.10.19-6bbf2c4: `--help`, the help of each subcommand,
  and its bundled JS (`7923`/`132.index.js` for the transcript writer,
  `544.index.js` for chat, resume and `--new-session-id`, `index.js` for the
  options and paths).
- The CLI's `agent/cursor` on origin/main (b6900cf9f7), and
  `transcript/jsonl_records.go` at the pinned c9caab6.
- Metadata from `~/.cursor`: names, sizes, inodes, times, JSON key names and
  line kinds. No content was read.

## 1. Blocker: the file is truncated and rewritten at the start of each turn

How it writes: `CliTranscriptWriter` turns the conversation state (in SQLite)
into JSONL at every checkpoint (each step) and at turn end. It keeps a cursor
(`rootPromptCount`, `summaryArchiveCount`, `turnEnded`, `lastBlobIdHex`).

- **Appends.** While the cursor is warm, new messages are written with
  `fs.appendFile`. At turn end, one `{"type":"turn_ended","status"…}` line is
  appended.
- **Full rewrite.** In the cases below, the next write is a full rewrite:
  `fs.writeFile` truncates the file with `O_TRUNC` and writes it all again,
  so the inode stays the same. Nothing renames the file.
  - The first write of every process. This covers a new session and also
    each `--resume`, which rewrites the existing file.
  - **The first write after a turn ended.** The rewrite leaves out the old
    `turn_ended` line.
  - A summary archive was added (compaction).
  - The last message written changed or was removed (rewind or edit).
  - An append failed.
- **Evidence on disk** (100 files from Sept to Oct):
  - 73 of the 74 `turn_ended` lines are the file's last line, even in
    sessions with several turns (`UAAUAUAAT`).
  - Each file's birth time comes seconds to minutes before its mtime, so
    files are written in place, never replaced.
  - 27 older files have no final newline. Today's writer always ends the
    file with `\n`.
- **What `sessionsource` does with this:**
  - It consumes the trailing `turn_ended` line. The next turn's rewrite then
    writes the new user line at that offset, so the next read starts inside
    it. That line is lost (it reads as bad JSON). Every later `@L<n>` key is
    then one off from what `Convert` gives for the final file. Cursor lines
    have no IDs, so every key is line-based.
  - A read during the truncate gets `ErrTranscriptShrunk`, and the stream
    starts again from seq 1.
  - Every session with more than one turn hits this. An agent-only
    stop/restart can't avoid it: the Droid note's `livestream.take()`
    argument applies here too.

## 2. Fix (needs a decision; shared with Droid)

1. **Recommended: one rewrite-tolerant mode in `sessionsource`, designed
   with Droid's option 1.** It has two `Transcript` fields, and both default
   to off, so Claude and Pi are unchanged and need no format bump.
   - `RewritesInPlace`:
     - The source tracks a *consumed* offset and the last consumed line (its
       length and hash).
     - Before and after each read it checks that this line still ends at the
       consumed offset. If not, that's `ErrTranscriptShrunk`, a new stream.
       That is honest for a rewind or a compaction that changes earlier
       lines.
     - A file shorter than the consumed offset means "not yet": Cursor is
       mid-rewrite. It becomes "shrunk" only if it is still short at
       `Ended`.
     - At EOF it seeks back to the consumed offset, so a rewritten tail is
       read again.
   - `Provisional func(line []byte) bool`: a line it matches is not fed
     while it is the last complete line. Cursor's matches `turn_ended`. The
     line is fed, with its line number, only once a later line follows it.
     So the keys equal `Convert` of whatever file results.
   - Droid adds its line-1 re-anchor on the same consumed offset.
   - This goes against AGENTS.md's "`sessionsource` doesn't change", so it
     needs an explicit OK. It's about 80 lines, plus tests.
2. Agent-only alternative: `internal/cursor` keeps its own append-only copy
   under `.entire/tmp/` (stable lines only, copied after the same prefix
   check) and hands that file to `sessionsource`. It needs no
   `sessionsource` change, but it puts a second copy of the transcript on
   disk and doubles the I/O. I'd use it only if option 1 is refused.
3. Restart the stream at each rewrite: rejected, because it restarts every
   turn.

## 3. Session store

- **Transcript path.**
  - The path is
    `$CURSOR_DATA_DIR|~/.cursor` + `/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`.
  - Sub-agents write to `…/<parentId>/subagents/<subId>.jsonl`.
  - The legacy flat `<id>.jsonl` is read only by Cursor's lookup. All 151
    real files are nested. The CLI's AGENT.md says the CLI writes flat, and
    that is out of date.
- **Folder name.** Cursor builds it from the workspace path (the physical
  cwd: `/tmp` becomes `private-tmp`). Every non-alphanumeric character
  becomes `-`, runs of `-` collapse into one, and leading and trailing `-`
  are trimmed. There is no length cap: real names reach 187 characters.
  - The CLI's `SanitizePathForCursor` doesn't collapse runs, so it gets
    `/a/.b` wrong. That's a CLI follow-up.
  - The `…-dev--<sha7>` folders hold only `worker.sock`.
- **Session ID.** The ID is a UUIDv4. The file's base name is
  `encodeURIComponent(id)` with `%`→`_`, which leaves a UUID unchanged.
- **No header.** Lines are bare `{"role","message"}` with no cwd, ID, time or
  usage, so the file itself can't say which checkout a session belongs to.
- **Chats store.** It holds the authoritative state and the session list:
  `$CURSOR_CONFIG_DIR|$XDG_CONFIG_HOME/cursor|~/.cursor` +
  `/chats/<md5(path.resolve(cwd))>/<id>/{store.db,meta.json}`.
  - `meta.json` has `cwd`, `hasConversation`, `title`, `createdAtMs` and
    `updatedAtMs`; `isSubagent` is read by Cursor.
  - It is missing on older sessions: 45 of 116.
  - Images and tool results live only in `store.db`. The transcript has
    tool calls but no results. That is a known limit of the CLI adapter, and
    out of scope here.

## 4. Starting, resuming and continuing

- **New session:** `cursor-agent [--new-session-id <uuid>] [prompt]`.
  - We add `--new-session-id <fresh uuidv4>`. It is a hidden flag, honoured
    by the interactive path too (`kind:"new-with-id"`). Cursor reserves
    `chats/<md5>/<id>` with `mkdir` at launch and fails with "already in use"
    if the ID exists.
  - Then `Expect(cfg, dir, id)` waits for the path above. The file appears
    on the first checkpoint after the first prompt, not at launch.
  - A `--new-session-id` the user gives is used as is.
  - Fallback, if a future version drops the flag: Droid-style discovery, the
    first new `<id>/` directory in the folder (two at once are refused).
- **Resume:** `--resume <id>` and `--resume=<id>` go through `Locate`.
  Cursor runs in the session's `meta.json` cwd, because Cursor looks the
  chat up by `md5(cwd)`.
- **Continue:** `--continue` and the `resume` subcommand (Cursor's resume
  `-1`) use `Latest(cfg, dir)`.
  - It mirrors Cursor's rule: in `chats/<md5(dir)>/`, a folder with
    `store.db`, not `isSubagent`, with `hasConversation`, and the newest
    `updatedAtMs`. When there's no `meta.json`, it uses the mtime of
    `store.db` and the existence of the transcript.
  - The arguments become `--resume <id>`.
- Note: `-c` is the deprecated `--cloud`, not continue. Commander accepts
  `--opt=value`, and `--resume [chatId]` takes the next word as an ID, so the
  scanner must follow Commander's rules (not Pi's).

## 5. Refused

- **No ID before launch:**
  - the picker (`ls`, `--resume` with no ID);
  - `--resume -N` / `--resume=-N`;
  - `--new-session-id` combined with `--resume` or `--continue` (Cursor
    refuses that too).
- **Not interactive:** `-p`/`--print`, `--output-format`,
  `--stream-partial-output`.
- **Workspace or store moves:** `--workspace`, `-w`/`--worktree`,
  `--worktree-base`, the hidden `--data-dir`, and `CURSOR_DATA_DIR` in the
  environment (it moves transcripts in this version; the CLI's comment
  describes 2026.09.08).
  - `CURSOR_CONFIG_DIR` and `XDG_CONFIG_HOME` are read the same way Cursor
    reads them, not refused.
- **Not a local session that we run:** `persist` (daemon), `worker` (cloud
  agents), and the deprecated `-b`/`--background`/`-c`/`--cloud`.
- **No session:** `login`, `logout`, `mcp`, `plugin`, `status`/`whoami`,
  `models`, `--list-models`, `team`, `bedrock`, `about`, `update`,
  `create-chat`, `generate-rule`/`rule`, `install-shell-integration`,
  `uninstall-shell-integration`, `help`, `-v`, `-h`.
- **Allowed:** the `agent` subcommand (same as the root command), `--add-dir`
  and `--plugin-dir`. Verify that `--add-dir` doesn't change the folder.

## 6. Following, the adapter, `list` and `attach`

- **Following.** It works like `internal/pi`: one `directoryWatch` on
  `agent-transcripts/<id>/`, reached through its nearest existing ancestor.
  It uses `localfs` rooted, no-symlink reads, a 250 ms debounce, and the
  same end-settle and final-flush rules.
  - It passes `RewritesInPlace: true`, and `Provisional` set to "the line's
    `type` is `turn_ended`".
  - The CLI's `PrepareTranscript` says Cursor writes asynchronously, so the
    750 ms end-settle matters.
- **Adapter.**
  - `transcript.NewCursorAdapter()`, with `Agent: "Cursor"` (check the
    viewer's badge string).
  - Cursor lines carry no usage, so there are no `config` events. Times are
    read times.
  - `Convert`'s matching option is `Agent: "cursor"`: anything other than
    `claude-code` selects Cursor.
- **Sub-agents.** In the parent's transcript a sub-agent appears as a `Task`
  `tool_use` (`description`, `prompt`, `subagent_type`, `model`). That block
  has no ID and no result, so the adapter can't set `result.agent.id`.
  - Sub-agent files get the same rewrites.
  - In this first version they are left out: no child streams and no
    `subagent.spawned`. This is a follow-up.
  - There are no local background agents: `--background` and `--cloud` are
    deprecated and fail.
- **`list`.** `cursor.List` reads the `meta.json` files in every chats
  bucket. It keeps sessions whose `cwd` is inside the checkout, with
  `hasConversation`, without `isSubagent`, and with a transcript file. Rows
  are `cursor:<id>`, with mtime and size from the transcript.
  - A session with no `meta.json` counts only if its bucket is `md5` of the
    checkout root.
  - This also leaves out Cursor IDE sessions that share the folder. Those
    are a follow-up.
- **`attach cursor:<id>`.** `Locate` (a full UUID; it refuses unknown,
  outside the checkout, and symlinks), then `Follow` with no end.

## 7. Tests (when built)

- **`sessionsource` rewrite mode:**
  - Append lines plus `turn_ended`.
  - Truncate, then rewrite the same prefix without it plus new lines, in two
    writes, with a `Next` in between. The stream must equal `Convert` of the
    final file, with no restart.
  - A rewrite that changes an earlier line gives exactly one new stream.
  - A file still short at `Ended` counts as shrunk.
- **Fake `cursor-agent` on `PATH`**, playing a hand-made transcript with the
  same writes:
  - a new session (with `--new-session-id` checked);
  - `--resume <id>` and `--resume=<id>`;
  - `--continue` and `resume` (`Latest` from `meta.json`);
  - each refusal.
- **Folder naming:** paths with `.`, `_` and runs; the physical path;
  `/repo-other` versus `/repo/other`.
- **`list` and `attach`**, including sessions with no `meta.json` and IDE
  sessions (left out).
- **Live versus stored:** fold `NewCursorAdapter` records over a fixture,
  `testdata/real_session_tool_use.jsonl`-shaped, and compare with
  `Convert(..., Options{Agent:"cursor"})`.

## 8. Uncertain: verify with a real session

- How often a full rewrite happens mid-turn, not just at the start of a
  turn. If `lastBlobIdHex` changes each step, then the last line is
  rewritten each step and option 1 would restart often. Watch size and
  inode through a turn with tool calls.
- That the rewrite gives the same bytes as the old prefix: after
  `--resume`, after compaction, and across Cursor versions (older files have
  no final newline).
- That `--new-session-id` works in an interactive session, and that
  `--add-dir` doesn't move the folder.
- The folder for a symlinked checkout path.
- That `CURSOR_DATA_DIR` moves the transcripts in this version.
- That `--resume <id>` from a different folder of the checkout finds the
  chat.
