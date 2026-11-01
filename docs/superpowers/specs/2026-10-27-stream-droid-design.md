# `entire stream droid`: design note

Status: **stopped before building.** Droid rewrites the first line of a live
session file in place, and `sessionsource` (which reads by byte offset) can't
follow that without losing or garbling events. Section 1 gives the evidence.
Section 2 lists the options. Sections 3 to 9 are the agent design to build
once one option is chosen.

Sources: `droid` 0.243.0 (`--help`, `resume --help`, `exec --help`, and
strings from the shipped Bun binary); the CLI's `agent/factoryaidroid` on
origin/main (b6900cf9f7); `transcript/droid.go` and `jsonl_records.go` at
c9caab6; and metadata from `~/.factory/sessions` (names, sizes, key names;
no content).

## 1. Blocker: line 1 is rewritten during the session

- Droid appends messages, `todo_state`, `compaction_state` and
  `agent_turn_outcome` with `appendFileSync` under
  `<file>.events.lock`. Those lines never change after they're written.
- The first line (`session_start`) is rewritten, and each rewrite writes the
  **whole file** again:
  - `updateSessionTitle`: `readFileSync`, then `split("\n")`, replace
    `lines[0]`, then `writeFileSync(path, lines.join("\n"))`. The file is
    truncated and rewritten in place, so the inode stays the same.
    `generateSessionTitle` calls it after the first prompt's title comes
    back from the model (stage `first_message`). It is called again at
    `first_file_edit`, and on `/rename`. Both auto stages come mid-turn,
    while messages are being appended. Evidence: in 42 of the 84 real
    `session_start` lines, `sessionTitle` is gone and
    `isSessionTitleManuallySet:false` is set. Only this function does both.
  - When a session's `lastCwd` changes, and when a resume loads a legacy
    summary (`El`), Droid does the same in-place rewrite.
  - The organization claim (`Kl`/`Gl`/`zl`, on a user message when the header
    has no `organizationId`) writes a temporary file and renames it over the
    session file, so the inode changes. It is rare: Droid sets
    `organizationId` at creation when the user is logged in.
- What `sessionsource` does today:
  - When line 1 grows by d bytes, the next read starts d bytes before the old
    end. The adapter is fed a bad "line" (a suffix of the last line), so
    every later `@L<n>` key shifts and no longer matches `transcript.Convert`.
  - When line 1 shrinks, the first d bytes of the next appended line are
    skipped, so that message is lost.
  - A read during the truncate sees a file shorter than the offset already
    read (`ErrTranscriptShrunk`). The org-claim rename makes `checkSame` see a
    new file, with the same error. Either way a new stream starts from seq 1.
  - `livestream.take()` calls `Next` whenever its loop wakes: after every
    POST, flush or timer, not only on `Changed`. The agent layer can't hold
    reads back while a rewrite is in progress.
- So `internal/droid` can't keep the "no lost or duplicated events" promise
  on its own. Stopping and restarting the session on each detected rewrite
  narrows the window, but it doesn't close it.

## 2. Options (needs a decision)

1. **Recommended: a small, agent-neutral change to `sessionsource`.**
   - Add a `Transcript` flag, `RewritesFirstLine`. With it, the source keeps
     line 1 apart from the content it streams:
     - it remembers the bytes it has consumed after line 1 (`bodyOff`) and the
       last line it consumed;
     - at each EOF check it rereads line 1 and seeks to `len(line1) + bodyOff`
       (reopening the path if the inode changed);
     - it checks that the last consumed line still ends right there;
     - a file whose line 1 isn't complete yet means "not yet", not "shrunk".
   - Events don't change, so the format stays the same.
     - `session_start` produces no records, so the line keys are the same.
   - This goes against AGENTS.md's "sessionsource doesn't change for a new
     agent", so it needs an explicit OK. About 60 lines plus tests.
2. Agent-only: on each line-1 change, `Stop` and `Start` the session again,
   so it resumes from line 1 with a new adapter. This is simpler, but a rare
   garble or restart is still possible (see §1). I don't recommend it,
   because it breaks a stated promise.
3. Ask Factory for an append-only header, or a sidecar for the title. This is
   outside our control.

## 3. Session store

- Location: `<home>/.factory/sessions/<folder>/<sessionId>.jsonl`. `home` is
  `$FACTORY_HOME_OVERRIDE` (undocumented, as the CLI uses it), else `~`.
- Beside each session file are `<id>.settings.json` and `.settings.json.bak`,
  which are never read.
- `btw` forks live in `sessions/btw/` and are out of scope.
- File name: the session ID equals the file name and the header's `id` in all
  84 real files.
- Header: `{"type":"session_start","id","title","owner","organizationId",
  "version":2,"cwd",…}`. A Worker (subagent) session is a sibling file whose
  header has `callingSessionId` and `callingToolUseId`.
- Folder naming:
  - Droid 0.243 (`mR`): `"-"` + realpath(cwd), with trailing and leading
    slashes trimmed and each run of `/` turned into `-`. Dots and other
    characters stay.
  - The CLI's `GetSessionDir` turns every non-alphanumeric character into
    `-`.
  - Both give the same name for a path with no `.`, `_` or other punctuation.
    Every real folder here matched both, so the data can't tell them apart.
  - Plan: compute the folder with Droid's rule, and scan folders matching
    either prefix, kept only when the header's `cwd` is inside the checkout,
    as Pi does.

## 4. Starting, resuming and continuing

- `droid [prompt…]`: Droid picks a new UUID. An interactive session takes no
  `--session-id`.
  - `Expect(cfg, dir)` watches dir's folder.
  - The session is the first new `.jsonl` there that wasn't in the folder
    before launch, whose header has no `callingSessionId` and whose `cwd` is
    dir.
  - If a second such file appears before the first is claimed, both are
    refused and reported. That would be another droid in the same folder,
    and refusing keeps the sessions isolated.
  - The ID is read from the header.
- `droid --resume <id>`, `-r <id>`, `droid resume <id> [prompt]`: use
  `Locate(cfg, id)`. Droid runs in the session's `cwd`, and the arguments go
  through unchanged.
- `droid --resume --last` and `droid resume --last`: use `Latest(cfg, dir)`,
  the newest file of dir's folder that is not a Worker. The arguments become
  `--resume <id>`, so Droid can't pick a different session.
- Refused:
  - the picker (`-r` or `resume` with no ID);
  - `--fork` and `resume --fork` (Droid names the new file itself);
  - `exec` (not interactive; it can fork or continue sessions itself);
  - `--cwd` and `-w`/`--worktree` (the session goes to another folder);
  - `daemon`, `search`/`find`, `update`, `mcp`, `plugin`, `computer`,
    `doctor` and `help` (no session);
  - a session link given as the ID (not a local ID);
  - `FACTORY_HOME_OVERRIDE` set to a different home than the one we read
    (we read the same variable, so this is consistent).
- `--settings <path>` is allowed: it merges runtime settings and doesn't
  appear to move sessions. Verify this.

## 5. Following, the adapter, `list` and `attach`

- Following works like `internal/pi`: one `directoryWatch` on the folder,
  reached through its nearest existing ancestor until it exists. It uses
  rooted, no-symlink reads (`localfs`), a 250 ms debounce, and the same
  end-settle and final-flush rules.
- Adapter: `transcript.NewDroidAdapter()`. `Agent: "Factory AI Droid"` (check
  the viewer's badge string).
- `Workers`/`subagent.spawned`: left out of this first version, as a
  follow-up. Their `session_start` names the parent, but the CLI adapter sets
  no `result.agent.id` for Droid.
- `list`: `droid.List` merged with Claude and Pi rows as `droid:<id>`.
  Listing reads only headers, and Workers are left out.
- `attach droid:<id>`: `Locate`, then `Follow`, with no end.

## 6. Tests (when built)

- Fake `droid` on `PATH`, writing a hand-made header and messages:
  - a new session, discovered after launch;
  - two new files at once (refused);
  - a Worker sibling (ignored);
  - resume by ID;
  - `--resume --last`;
  - each refusal.
- `attach` and `list` rows.
- **Rewrite test:** append lines, rewrite line 1 longer and then shorter, and
  rename it over. The stream must equal `Convert` with no restart (with
  option 1).
- **Live versus stored:** folding `NewDroidAdapter` records over a
  hand-written fixture shaped like `droid_full.jsonl` equals
  `transcript.Convert(data, Options{Agent: "factoryai-droid"})`. Droid is
  detected by format, so check the option name there.
  - There is no Pi equivalent in this repo; this would be the first such test
    here.

## 7. Uncertain: verify with a real session

- How often line 1 is rewritten, and when. Watch the file's inode and size
  during the first turn and the first file edit.
- The folder naming for a checkout path that contains `.` or `_`.
- That a new interactive session writes its file at launch, not at the first
  prompt.
- That `--settings` can't move the sessions folder.
- That `resume <id> <prompt>` keeps the same file and ID.
