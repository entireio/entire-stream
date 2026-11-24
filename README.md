# entire-stream

Streams live agent sessions to Entire: Claude Code, Pi, Factory AI Droid,
Cursor, Codex and OpenCode sessions to entire-api's live sessions, with the
`entire stream` command.

## Stream Claude, Pi, Droid, Cursor, Codex and OpenCode sessions to Entire (live, read-only)

`entire stream` streams this checkout's Claude Code sessions, and their
subagents (as linked child sessions), and its Pi, Droid, Cursor CLI
(`cursor-agent`), Codex and OpenCode (1.x and 2.x) sessions to entire-api, so
entire.io shows them live. The content is the agent's own transcript,
converted with the CLI's transcript library (Pi's through a streaming
adapter in `internal/pi` until the CLI has one; Codex's from its saved
session files, with the same mapping as the stored Codex transcript;
OpenCode's from `opencode`'s own exports), so the live view folds like the
checkpoint. The session's model is sent as a `config` event when a reply
names a new one. Each successful edit through Claude's or OpenCode's edit
tools, Pi's `edit` and `write` tools or Codex's file changes is sent as a
`files.edited` event, which
[`list --live --touching`](#live-sessions-touching-files) asks about.
Nothing can prompt or control the agent, and nothing is written to its
settings or files: no hooks. The command is `entire stream`, the
`entire-stream` binary from `cmd/entire-stream`.

```text
entire stream claude [--context NAME] [-- claude-args…]   start a Claude session and stream it
entire stream pi [--context NAME] [-- pi-args…]           start a Pi session and stream it
entire stream droid [--context NAME] [-- droid-args…]     start a Droid session and stream it
entire stream cursor [--context NAME] [-- cursor-agent-args…]  start a Cursor session and stream it
entire stream codex [--context NAME] [-- codex-args…]     start a Codex session and stream it
entire stream opencode [--context NAME] [-- opencode-args…]  start an OpenCode session and stream it
entire stream attach claude:<session-id> [--context NAME]  stream a session that is already open
entire stream attach pi:<session-id> [--context NAME]      the same, for a Pi session
entire stream attach droid:<session-id> [--context NAME]   the same, for a Droid session
entire stream attach cursor:<session-id> [--context NAME]  the same, for a Cursor session
entire stream attach codex:<session-id> [--context NAME]   the same, for a Codex session (from its saved file)
entire stream attach opencode:<session-id> [--context NAME]  the same, for an OpenCode session
entire stream list                                         the sessions streamed from this checkout, as claude:<id>, pi:<id>, droid:<id>, cursor:<id>, codex:<id> and opencode:<id>
entire stream list --live [--touching [paths…]] [--json] [--context NAME]  the repo's live sessions in Entire
entire stream version                                      this build: release (or pseudo-) version and commit
entire stream agent-guide                                  the guide for coding agents: check live sessions before editing
entire stream init-agents [--pi] [--remove]                put that guide in this repo's AGENTS.md and CLAUDE.md (--pi: and a Pi extension)
entire stream agent-help [command] [--json]
```

`entire stream` on its own (or `-h`, `help`) does nothing but list these
subcommands; `entire stream <command> -h` (or `entire stream help <command>`)
is each one's own help, with its flags. `entire stream agent-help` (what
`entire agent-help stream` shows) starts with the guide for coding agents
("When to use", [below](#a-guide-for-coding-agents)), then the list followed
by every command's help; `agent-help <command>` is that command's.

Prerequisites:

- `entire login` (or `entire login --context NAME`), and the checkout's repo
  onboarded to Entire: `entire repo view --json` shows its `repoId` and
  `apiUrl`. Only a GitHub `origin` remote resolves. (`list` needs neither;
  `list --live` needs both.)
- The plugin: a release build ([install](#install)),
  or one built from this repository:

  ```sh
  go build -o ./bin/entire-stream ./cmd/entire-stream && entire plugin install ./bin/entire-stream
  ```

  To try a build without replacing the installed one, set `ENTIRE_PLUGIN_DIR`
  to a scratch directory before installing and keep it set while running it.

In the checkout (its root or any folder inside it; the agent runs there):

```sh
entire stream claude                          # a new session; then use Claude as usual
entire stream claude -- --resume <session>    # everything after -- goes to claude
entire stream claude -- --continue            # the newest session of this folder
entire stream list                            # the streamed sessions: claude:<id>, last write, size, streamer, sent/acked, bytes out of date
entire stream attach claude:<session>         # a Claude started without entire stream; Ctrl-C stops
entire stream list --live                     # the repo's live sessions, everyone's you may see
entire stream list --live --touching          # those that edited a file changed in this working tree
entire stream list --live --touching src/a.go # those that edited src/a.go
entire stream pi                              # a new Pi session
entire stream pi -- --continue                # the newest Pi session of this folder
entire stream attach pi:<session>             # a Pi started without entire stream; Ctrl-C stops
entire stream droid                           # a new Droid session
entire stream droid -- --resume --last        # the newest Droid session of this folder
entire stream attach droid:<session>          # a Droid started without entire stream; Ctrl-C stops
entire stream cursor                          # a new cursor-agent session
entire stream cursor -- --continue            # the newest Cursor session of this folder
entire stream attach cursor:<session>         # a cursor-agent started without entire stream
entire stream codex                           # a new Codex session
entire stream codex -- resume <session>       # everything after -- goes to codex
entire stream codex -- resume --last          # the newest Codex session of this folder
entire stream attach codex:<session>          # any Codex session, from its saved file; Ctrl-C stops
entire stream opencode                        # a new OpenCode session
entire stream opencode -- --continue          # the newest OpenCode session of this folder
entire stream attach opencode:<session>       # an opencode started without entire stream
```

`entire stream claude` checks the login and the repo, runs `claude` and exits
with its exit code. Ctrl-C goes to Claude. The session's ID must be known
before Claude starts, so it comes from Claude's arguments: none given adds
`--session-id <new uuid>`; `--session-id <uuid>` and `--resume <id>` (`-r`)
are used as given (Claude runs in the folder a resumed session ran in);
`--continue` (`-c`) becomes `--resume <the newest session of that folder>`.
The picker (`--resume` without an ID) and `--fork-session` without
`--session-id` are refused.

`entire stream pi` does the same for `pi`, and always runs it with
`--session <absolute file>`, chosen from Pi's arguments before Pi starts:
none given is a new session file in this folder's session folder;
`--session <file>` is that file (it must be in a session folder of Pi's
home, and may not exist yet); `--session <id>` is the checkout's one session
whose ID starts with it (Pi runs in the folder it ran in); `--continue`
(`-c`) is the newest session of this folder, or a new one. The picker
(`--resume`, `-r`), `--session-id`, `--fork`, `--no-session`,
`--session-dir`, `PI_CODING_AGENT_SESSION_DIR` and a `sessionDir` in Pi's
settings (`<Pi's home>/settings.json` or the project's `.pi/settings.json`)
are refused. Arguments after `--` are Pi's message text, passed on as they
are. The session's ID comes from the file's
header, so a new session's stream opens with Pi's first reply; if Pi exits
before one, nothing is streamed.

`entire stream droid` does the same for `droid` (Factory AI Droid). Droid
names a new session's file itself, so with no session option the session is
the first new file of this folder's session folder
(`<home>/.factory/sessions/-<folder, its slashes as ->/<id>.jsonl`) whose
header isn't a Worker's (a Droid subagent) and names this folder; if two
appear at once (another `droid` in the same folder), neither is streamed.
Each other new file there is noted in the status log with why it isn't the
session (a Worker's, or one that ran in another folder), and if none was,
the end names them.
`--resume <id>` (`-r`) and `resume <id> [prompt…]` resume the checkout's
session whose ID starts with it (droid gets the full ID and runs in the
folder it ran in); `--resume --last` and `resume --last` become that form
with the newest session of this folder. The picker (`-r` or `resume` with
no ID), `--fork`, `--cwd`, `-w`/`--worktree` and a session link are
refused; `resume` counts as the subcommand only as droid's first
argument. Droid rewrites its
header line in place (a generated title, a new cwd); the stream replays the
file and carries on.

`entire stream cursor` does the same for `cursor-agent`. None given adds
`--new-session-id <new uuid>` (a hidden cursor-agent option; one given is
used, in lower case like a `--resume` ID, and refused when it is already a
session's); `--resume <id>` (`--resume=<id>`) is the checkout's session of
that ID, run in the folder it ran in (Cursor finds a chat by its folder;
refused when that folder is gone);
`--continue` and the `resume` subcommand (as the first argument) become
`--resume <the newest session of this folder>`, by Cursor's own rule.
Refused before `cursor-agent` starts: `ls` and the picker (`--resume`
without an ID), and what puts the session's files elsewhere:
`--workspace`, `--worktree` (`-w`), `--worktree-base`, `--data-dir` and
`CURSOR_DATA_DIR`. Cursor writes the transcript
(`~/.cursor/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`) at the
first step after the first prompt, and rewrites it in place at the start of
each turn, which the stream replays without a new stream. It has no tool
results (Cursor keeps those in its own database), and subagents aren't
streamed yet.

`entire stream codex` runs plain `codex`, with its arguments unchanged,
and follows the session's saved files in Codex's home
(`$CODEX_HOME/sessions/<y>/<m>/<d>/rollout-<time>-<id>.jsonl`, then each
continuation `rollout-…-<id>_<window id>.jsonl` Codex writes a resumed
session's turns to). A session of one file (Codex 0.166 appends a resumed
session's turns to it) is read where Codex saves it, nothing copied; one
with a continuation is read through a log of its files' lines, each line
redacted as the stream redacts it, `.entire/tmp/codex/<id>.redacted.jsonl`,
which the stream switches to, on the same stream, when a continuation
appears. Codex writes each item there once
it completes, so each message, tool call and its output appears once it
completes (within a second or so), not word by word. Codex saves a new
session at its first prompt: the session is the first new rollout, in the
day folders from the launch day's on, whose `session_meta` names the
launch folder (links resolved), that a terminal codex started (originator
`codex-tui`, or the older `codex_cli_rs`/`codex-cli`, with source `cli`
or, as 0.166 saves it through Codex's daemon, `vscode`: not an IDE's, the
desktop app's, `codex exec`'s, a sub-agent's or Codex's internal work)
and whose ID (a UUIDv7) was made after codex was launched; the rollouts
there before launch are noted and passed over. If another interactive
`codex` runs in the launch folder when the session appears (its folder
read with `ps` and `lsof`, or `/proc` on Linux), the new session can't be
told from its sessions: nothing is streamed and the terminal says why (if
that check can't run, the session's log says so, and only the ID's time
tells them apart). Two new rollouts appearing together are both refused
the same way; a later one (`/new`, or another `codex`) is reported (on
the terminal too) and not streamed. A session another run streams is
refused before its files are touched. `resume <id>` resumes that session, in the
folder it ran in, and `resume --last` the newest interactive session of
this folder (the status names it; sessions Codex compressed are skipped),
passed to codex as `resume <its
id>` so codex resumes the session followed. When codex exits, the files are read until they have
been quiet for 0.75 s (at most 5 s), and the session is closed. A turn
still running then (Codex 0.167 goes on with it in the background after
`/quit`) is streamed to its end first; the terminal says so, and Ctrl-C
stops streaming and leaves the stream open. One whose session files don't grow for 5
minutes is left the same way (`entire stream attach codex:<id>` follows
it). Refused:
other subcommands (`exec`, `review`, `fork`, …, and the hidden
`cloud-tasks`, `execpolicy`, `stdio-to-uds` and `responses-api-proxy`),
the resume picker, resuming by name, `resume --last` with `-i` images,
`--remote` (the session runs on another app-server), `-c
experimental_thread_store=…` (no local session files; one set in
`config.toml` isn't seen, and its session is never found), `-C`/`--cd`,
`--worktree`, `--help` and `--version`.

`entire stream opencode` does the same for `opencode`, 1.x or 2.x (it reads
`opencode --version` first, and takes that version's arguments and
commands). OpenCode names a new session at the first prompt, so none given
is the one new session that appears in this folder (another opencode
starting one there at the same moment makes both refused); `-s`/`--session
<id>` is the checkout's session of that ID, run in the folder it ran in;
`-c`/`--continue` becomes `--session <the newest session of this folder>`;
OpenCode 1's `--fork` with either streams the fork. Refused before `opencode`
starts: a project path, its subcommands (`run`, `serve`, `session`, `mini`,
…), `--help`, `--version`, `--fork` alone, OpenCode 2's `--server`, and
grouped short options with `-c` or `-s`. OpenCode keeps sessions in its
database (`$XDG_DATA_HOME/opencode/opencode.db`, else
`~/.local/share/opencode`; the file `opencode db path`, OpenCode 2's
`opencode debug paths db`, names, which `OPENCODE_DB` or a non-release
build's channel changes), so on each change of it (at most once a second)
the stream runs `opencode export <id>` (OpenCode 2: `opencode session export
--standalone <id>`, which uses no background service), and appends the
messages that changed, redacted, to
`.entire/tmp/opencode/<session ID>.redacted.jsonl`, which it streams: a
message that grows is sent again whole and replaces the earlier one, and a
message reverted away is dropped. A failed export is reported and run again
on the next change; when `opencode` exits, a last export runs before the
stream closes. Subagents (child sessions) aren't streamed yet. The log is
trusted as the session's own (a resumed or attached session's is streamed
again from its first line), so when git tracks a file in
`.entire/tmp/opencode/` (one committed to the repository, which may plant
a session's log for whoever clones it), `entire stream opencode`, `attach
opencode:` and `list` refuse OpenCode's sessions there until the tracked
files are removed (`git rm -r .entire/tmp/opencode` removes those only).

Of each agent's arguments, `entire stream` reads only the options that
choose the session or put its files elsewhere (above), each as a whole
argument before `--`; everything else is passed on as it is, unread. So an
argument that is another option's value and looks like one of these (a
prompt `--resume`, say: `-p --resume`) is taken for it.

`entire stream attach claude:<id>`, `pi:<id>`, `droid:<id>`, `cursor:<id>`,
`codex:<id>` or `opencode:<id>` streams a session that is already running (or ran) in this
checkout: its history, then what it writes, until Ctrl-C. A bare ID, a
Claude subagent's ID and another checkout's session are refused.
`attach codex:<id>` works for every Codex session (`codex`, `codex exec`,
an IDE's and an app-server's), with no `codex` needed: it follows the
session's saved files as `entire stream codex` does, including a
continuation that appears while attached. Attaching by a continuation's
window ID names the session to attach instead. A session Codex hasn't saved yet (it saves one at
its first prompt), one Codex compressed (`.jsonl.zst`; resuming it in
Codex restores it) or archived (`codex unarchive` restores it), a
sub-agent's, one in a format the stream can't follow (an older Codex's,
which saves prompts only as `response_item`s; under `entire stream codex`
a session still undecided when codex exits is that one) and a
`$CODEX_HOME/sessions` (or a folder below it) that is a symbolic link are
refused, by `attach` and by `entire stream codex -- resume`. A file
(continuations included) that can't be read for a moment is reported once
and read again; one removed or renamed stops the follow with an error
saying so (the stream stays open), and so does one
rewritten shorter than what was streamed (Codex only appends). `list`
leaves out sub-agents' and Codex's internal sessions. `entire stream codex` and `attach codex:`
continue each other's streams; a stream an earlier build recorded from
Codex's app-server starts again once (its format differs).
`attach opencode:<id>` needs `opencode` on `PATH`, which exports the
session as `entire stream opencode` does; `entire stream opencode` and
`attach opencode:` continue each other's streams.

The flags are `--context NAME` (the `entire` login context), on `claude`,
`pi`, `droid`, `cursor`, `codex`, `opencode`, `attach` and `list --live`, and `list`'s `--live`,
`--touching` and `--json` ([below](#live-sessions-touching-files)); `ENTIRE_CONTEXT=NAME entire stream …` works too (the
dispatcher forwards `ENTIRE_*`), but the CLI's global form `entire --context
NAME stream …` does not: the CLI rejects `live` as an unknown command.
Everything else comes from the environment:

- The checkout is the git root of the current folder; the agent runs in the
  current folder (a resumed session in the folder it ran in).
- `claude`, `pi`, `droid`, `cursor-agent`, `codex`, `opencode` and
  `entire` are run from `PATH`; `list` and `attach` run nothing of Codex,
  and `list` nothing of OpenCode (its rows come from the session logs).
- Codex's home is `$CODEX_HOME`, else `~/.codex`. Entire's dispatcher
  passes a plugin only an allowlist of variables (`PATH`, `HOME`, `TERM`,
  locale, proxies, `ENTIRE_*`, …): `CODEX_HOME`, `OPENAI_API_KEY`,
  `CODEX_*`, `EDITOR` and the like don't reach `entire stream codex`'s
  codex unless `ENTIRE_PLUGIN_ENV` forwards them (for
  example `ENTIRE_PLUGIN_ENV='CODEX_*,OPENAI_API_KEY,EDITOR'`; follow-up 93).
- Claude's home is `$CLAUDE_CONFIG_DIR`, else `~/.claude`. Entire's
  dispatcher filters `CLAUDE_CONFIG_DIR` out of a plugin's environment unless
  `ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR` forwards it; either way the launched
  `claude` and the observer see the same value.
- Pi's home is `$PI_CODING_AGENT_DIR`, else `~/.pi/agent`. The dispatcher
  filters it out the same way (`ENTIRE_PLUGIN_ENV=PI_CODING_AGENT_DIR`
  forwards it), and so any provider API key `pi` reads from the environment
  (forward it too, or keep it in Pi's own login).
- Droid's sessions are in `$FACTORY_HOME_OVERRIDE/.factory`, else
  `~/.factory`; a relative `FACTORY_HOME_OVERRIDE` is resolved against the
  folder `entire stream droid` runs in and given to `droid` absolute. If the dispatcher filters `FACTORY_HOME_OVERRIDE` out too,
  forward it with `ENTIRE_PLUGIN_ENV=FACTORY_HOME_OVERRIDE`.
- Cursor's session list is in `$CURSOR_CONFIG_DIR`, else
  `$XDG_CONFIG_HOME/cursor`, else `~/.cursor`, and its transcripts in
  `~/.cursor` (a `CURSOR_DATA_DIR` that moves them is refused). The
  dispatcher filters `CURSOR_*` out too (`ENTIRE_PLUGIN_ENV=CURSOR_API_KEY`
  forwards an API key; `cursor-agent login` needs none).
- OpenCode's data folder is `$XDG_DATA_HOME/opencode`, else
  `~/.local/share/opencode`, for both versions; the stream and the
  `opencode` it launches see the same value. If the dispatcher filters
  `XDG_DATA_HOME` out, forward it with `ENTIRE_PLUGIN_ENV=XDG_DATA_HOME`.
  Its database is the file `opencode` names (`opencode db path` on
  OpenCode 1.2.4 and later once `opencode.db` exists, `opencode debug
  paths db` on OpenCode 2), else
  `$OPENCODE_DB` (a relative one in the data folder), else `opencode.db`
  there; `OPENCODE_DB=:memory:` is refused. When that file isn't there at
  start, a warning says live updates may only come when `opencode` exits.
  Forward `OPENCODE_DB` the same way if you set it.
  Provider API keys in the environment are filtered out too (forward one
  with `ENTIRE_PLUGIN_ENV`, or keep it in OpenCode's own login).
- Local development: `ENTIRE_STREAM_API=URL` (an entire-api base URL) and
  `ENTIRE_STREAM_REPO_ID=ULID` replace the resolved target (with both, `entire
  repo view` isn't run). The live link is the API's event stream URL. The URL
  (this one or the resolved one) must be `https`, or plain `http` only to
  `localhost`, `127.0.0.1` or `::1`; anything else is refused before `claude`
  starts.

```sh
ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire stream claude --context localhost:8180
ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0 \
  entire stream pi --context localhost:8180
```

There, `go run ./tools/stream-replay --context localhost:8180 --api
http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --check --session <id> --transcript ~/.claude/projects/<the directory Claude
ran in, each non-alphanumeric character as ->/<id>.jsonl` prints `MATCH` when the server's
snapshot matches the transcript (add `--expect-open` for an attached session,
which stays open). For a Pi session add `--agent pi` and pass its session file
(`~/.pi/agent/sessions/<folder>/<time>_<id>.jsonl`); for a Droid session,
`--agent droid` and `~/.factory/sessions/<folder>/<id>.jsonl`; for a Cursor
session, `--agent cursor` and its transcript
(`~/.cursor/projects/<folder>/agent-transcripts/<id>/<id>.jsonl`). For a
Codex session, `--agent codex` and its saved rollout
(`~/.codex/sessions/<y>/<m>/<d>/rollout-…-<id>.jsonl`), with `--transcript`
repeated for each continuation, in order: that checks an `entire stream
codex` or `attach codex:` stream exactly. For an OpenCode session,
`--agent opencode` and the stream's own session log
(`.entire/tmp/opencode/<id>.redacted.jsonl` in the checkout), whose last
state is what the snapshot must show.

For the viewer, `go run ./tools/live-session-fake --context localhost:8180 --api http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --repo-slug <forge/project/repo> --scenario tools` plays a scripted session (`basic`, `tools`, `long` or `drop`) with what a Claude transcript doesn't give yet: turn events, replies growing a few words at a time, drop records. It prints each session's viewer link, and Ctrl-C closes the sessions as detached.

`entire stream` prints no status while it streams: all status (the target, each session's live link, retries, refusals, the
summary per session) goes to the session's log,
`.entire/tmp/logs/<claude|pi|droid|cursor|codex|opencode>-<session ID>.log` (a new
Pi, Droid, Codex or OpenCode session's is named once the agent writes its file), for `attach`
too. Every run of the session appends to it, each run's part its whole
record: the build's version (`entire stream version`) and pid, then every
line, the summary last (`session <id>: closed, N events acked`, or open).
The 10 most recently written logs are kept, and those of sessions being
streamed. `entire stream list` shows their `STREAMER` as `running (pid N)`,
the others' as `stopped`, with each session's events sent and acked
(`SENT/ACKED`) and how much of its transcript the server lacks
(`TRANSCRIPT`: `all sent`, or e.g. `1.2 MiB out of date` when it went on
after the stream stopped; the next run or attach catches up; for OpenCode,
`last export failed` while `opencode export` fails). The
terminal gets an error that stops the command, and, when streaming stops, a
closing line per session with what this run delivered:

```
streamed claude:<id>: 120 events delivered in 5m12s; the stream is closed
stopped streaming claude:<id>: 21 events delivered in 16s
```

then the problems: a stream that stopped (refused by the server, a login refused, a
session that couldn't start), a session left unstreamed (Codex rollouts
that couldn't be told apart, or another new Codex session in the launch
folder), a session left open or with events not acked, then `details:
<log>`. Nothing it prints is prefixed: it is plainly
`entire stream`'s.

Only the agent exiting under `entire stream claude`, `pi`, `droid`,
`cursor`, `codex` or `opencode` closes a stream. Stopping otherwise (Ctrl-C on `attach`, a crash)
leaves it open, and the next `entire stream claude -- --resume <id>`,
`entire stream pi -- --session <id>`, `entire stream droid -- --resume <id>`,
`entire stream cursor -- --resume <id>`, `entire stream codex -- resume
<id>`, `entire stream opencode -- --session <id>` or `attach` resumes it from the last
acked event, with nothing lost or duplicated. Network and server failures are retried. Resuming a closed
session starts a new stream that sends the whole transcript.

Files, in `.entire/tmp/` (kept out of git: `/.entire/tmp/` is added to
`.git/info/exclude` unless the CLI's `.entire/.gitignore` ignores it already):
`streams/`, a `<session>.json` and its `.lock` per session (its stream ID and
acked events; one `entire stream claude`, `pi`, `droid`, `cursor`, `codex`,
`opencode` or `attach` per session at a time), `logs/`, each session's status log (and
`<log>.1`, its older part once it passes 1 MiB), and
`codex/<session>.redacted.jsonl` (for a Codex session saved in more than
one file only, its files' lines, redacted; not cleaned up yet; the
unredacted `<session>.rollout.jsonl` copy earlier builds kept is removed
the next time the session is streamed), and
`opencode/<session>.redacted.jsonl` (an OpenCode session's messages,
redacted, as the stream reads them; not cleaned up yet). A symbolic link at `.entire`, `.entire/tmp`
or one of these files is refused.

### Live sessions touching files

A Claude session's successful edits through Claude's `Write`, `Edit`,
`MultiEdit` or `NotebookEdit`, a Pi session's successful `edit` and
`write` calls, an OpenCode session's through `edit`, `write` or
`multiedit`, and a Codex or OpenCode session's successful patches
(`apply_patch`: each file added, updated or deleted, and both ends of a
move), are streamed as `files.edited` events (the paths relative to
the checkout root), so Entire knows which live sessions of the repo edit
which files. Nothing needs to be committed or pushed.
Whoever has write access to the repo sees its live sessions; with read
access you see only your own. Nothing tells you or the agent on its own
while a session streams: `entire stream claude`, `pi`, `codex`, `opencode` and `attach` only send the
edits (telling the person or the agent automatically is to be designed
with collaboration and comments, [follow-up 83](docs/stream-followups.md)).
An agent can be asked to check before it edits: see
[a guide for coding agents](#a-guide-for-coding-agents).

`entire stream list --live` lists the repo's live sessions in Entire
(session, agent, owner, last event and TASK, the owner's first prompt on
one line, cut to 60 characters); with `--touching`, only those that
edited the paths given (relative to the current folder, at most 100; the
flags may come before or after them, and a path starting with `-` goes
after `--`) or, with none, a file changed in the working tree (`git
status`, the first 100), with the paths each touched. `--json` prints the
server's items (`{"sessions":[…]}`). It writes nothing; `list` without
`--live` stays local and needs no login. Run by an agent that `entire
stream <agent>` started, it marks the agent's own session: `(this
session)` before its TASK, `"self": true` in `--json` (the command gives
the agent `ENTIRE_STREAM_SELF`, naming its run and checkout). Sessions of
the logged-in account show `(you)` after the OWNER, `"you": true` in
`--json`. An Entire server without the
touching filter would list every live session: `--touching` then fails
saying so, rather than show sessions that touched nothing.

### A guide for coding agents

`entire stream agent-guide` prints a short guide that tells a coding agent
to check teammates' live sessions twice. At the start of a task, `entire
stream list --live --json`: if another session's first prompt looks like
the same or a related issue, even in other files, stop and tell the user
who, in which agent and what they asked. Before it edits a file, `entire
stream list --live --touching <path>`: if another live session edited it,
stop and tell the user who, in which agent and on which file. Either way
the agent doesn't edit until the user answers; the user decides. It leaves
out its own session (marked `self`), and treats the user's other sessions
(marked `you`) as it treats a teammate's. `entire
stream agent-help` starts with the same text.

To have every agent in a repo follow it, run in the checkout:

```sh
entire stream init-agents            # writes .entire/stream-guide.md and a block pointing to it
entire stream init-agents --pi       # the same, and a Pi extension that runs the check before Pi's edits
entire stream init-agents --remove   # takes them all out
```

It writes the guide to `.entire/stream-guide.md` and adds a short block
pointing to it to `AGENTS.md` and `CLAUDE.md` at the checkout's root
(creating them when missing), with lines of the file's own ending (LF or
CRLF). Claude Code, Codex, OpenCode, Cursor, Droid and Pi read those files, so their
agents get the guide at the start of each session.

- Only its own block changes: its begin and end markers (`entire-stream:begin`
  and `entire-stream:end` HTML comments) count only as lines of their own
  outside code blocks. Everything else in the files stays as it is,
  Entire's other plugins' blocks (such as brain's `entire-agent` block)
  included. A second run changes nothing.
- A marker anywhere else (quoted in a sentence, inside a code block) or
  markers that don't pair are refused, with nothing written.
- A `CLAUDE.md` that is a link to `AGENTS.md`, a hard link of it, or a link
  git checked out as a plain file (`core.symlinks=false`, Git for Windows'
  default) gets the block once, in `AGENTS.md`. So does a `CLAUDE.md` that
  imports `AGENTS.md` (an `@AGENTS.md` line).
- Any other link, a hard link to a file outside the pair, a `.entire` or
  guide file that is a link, or a file the block would push past 4 MiB is
  refused before anything is written.
- `--remove` gives the files back as they were before the block went in:
  the line before it, a missing final newline and an empty file are kept,
  and a file is deleted only when it holds the block alone (as when
  `init-agents` created it). The `.entire` folder is left, even when
  `init-agents` created it: Entire's other tools keep files there, and git
  doesn't track an empty folder.
- No agent's settings are touched and no hooks are installed. Commit the
  files to share the guide.

Pi reads `AGENTS.md` but, in live runs, edited a file a teammate's live
session had edited without running the check. `--pi` is the opt-in for
that: it also writes `.pi/extensions/entire-stream.ts`, a Pi extension Pi
loads when started at the checkout's root (as `entire stream pi` does).
Before each of Pi's `edit` and `write` tool calls it runs `entire stream
list --live --json --touching -- <file>`. If another live session edited
the file, Pi holds the edit and asks you, naming who (the owner's login),
in which agent and on which file; no blocks it, and so does Pi with no one
to ask (`pi -p`, JSON mode). On a no, Pi is told not to retry but to tell
you who is on the file and ask how to go on. Your own Pi session is left
out, and your other sessions are named as yours. Logins, agent names and
paths reach Pi's model in quotes, marked as teammates' data, not
instructions. The file checked is the one Pi writes (Unicode spaces made
plain, as Pi does), under both its spelling and its linked-to name, since
agents record paths as they spell them; a file outside the checkout under
both isn't checked. If the check can't run (entire stream not installed, not logged
in, no answer in 5 seconds), the edit goes ahead and Pi shows one note per
session. Like the
guide, it only sees edits made with agents' edit tools, and not Pi's
`bash` (a `sed -i` isn't checked).

- The file starts with a marker line; `init-agents` replaces only a file
  there that starts with it, and refuses another file of that name, a link
  (the file, `.pi` or `.pi/extensions`) or a hard-linked file, before
  anything is written. A second run changes nothing; plain `init-agents`
  never writes it.
- `--remove` (with or without `--pi`) deletes it when it is its own, then
  `.pi/extensions` and `.pi` if that leaves them empty; your other Pi
  files stay.
- Commit it to share it: everyone on the team who runs Pi in the repo gets
  the check (Pi runs a project's extensions with your permissions, so
  review it like any other code you commit).

The check only sees edits made with agents' edit tools: a file changed by a
shell command (`sed -i`, `mv`, a formatter) isn't in `files.edited`
([follow-up 80](docs/stream-followups.md)). `entire stream list` only reads,
so the guide tells the agent to run it on its own; `init-agents` is the
user's to run.

Limits:

- **Secrets are redacted with the built-in rules only**: each transcript line
  goes through the CLI's checkpoint redaction (`redact.JSONLBytes`: known
  token shapes, entropy, URL passwords, connection strings, credential
  key=value) before it is sent. The repo's own redaction settings in
  `.entire/settings.json` (custom rules, PII) are not applied yet. If the
  redaction scanner fails, the stream stops rather than send the line.
- `/clear`, or `/resume` of another conversation inside a running Claude,
  switches to a new session ID that isn't followed; the first session's
  stream goes quiet. Its new ID is to `attach` by hand: `entire stream
  list` shows only streamed sessions. The same holds for `/new`, `/resume` and `/fork` inside Pi,
  and for whatever switches sessions inside a running Droid.
- `files.edited` counts only edits through Claude's and OpenCode's edit
  tools, Pi's built-in `edit` and `write`, and Codex's and OpenCode's
  patches (not shell commands such as `rm`, `mv` or `sed -i`, nor tools Pi
  extensions add under other names; one that replaces `edit` or `write` is
  counted), only Claude, Pi, Codex and OpenCode sessions so far (Droid and
  Cursor sessions send none), and names no branch. An edit through a link or worktree outside the checkout isn't
  counted (Claude's own `.claude/worktrees/<name>/` are).
- Pi subagents (separate `pi` processes started by extensions) and Cursor
  subagents aren't linked or followed, nor are Droid's Workers (its
  subagents), whose sessions `list` leaves out; Cursor IDE sessions aren't
  listed. Codex's and OpenCode's subagents aren't followed either.
- Codex: `/new`, `/resume` and `/fork` inside a running Codex start
  another session, which is not followed (a new one in the folder is
  reported). Each step streams once Codex saves it, complete: no word by
  word text or live command output (follow-up 84).
- After any agent exits, a Ctrl-C within 2 s is taken for the presses that
  quit it, and the session is closed as usual; a later Ctrl-C, SIGTERM or
  SIGHUP stops the streams at once, leaving them open for the next run.
- A resumed Codex session's token usage starts again from zero, which the
  stored transcript reads as a counter going down: from then on its calls
  show no usage, live as in the checkpoint (follow-up 92). `list` shows at
  most 200 Codex sessions of the checkout,
  found among the 4,000 most recently changed saved sessions (it says so
  when it stops there), without their names.
- An attached session never gets `session.close` (there is no end signal): it
  stays open until the next run or the server's retention.
- The `--resume` picker and `--fork-session` without `--session-id` are
  refused.
- One `entire stream claude`, `pi`, `droid`, `cursor`, `codex`, `opencode`
  or `attach` per session at a time (the session's stream state lock); different
  sessions of one checkout stream side by side, each from its own command.
  A new Pi, Droid, Codex or OpenCode session's ID is known only once the
  agent writes its file (OpenCode: lists the session), so a clash with it shows then, as
  its stream failing to start (nothing is streamed for it).
- A new Droid session is told apart from other droids' only by its file
  appearing after launch in the launch folder's session folder: another
  `droid` starting a session there at the same moment makes both refused,
  and one starting after droid is launched but before ours writes its file
  could be taken for it. A new Codex session is told apart by its
  rollout's `session_meta` (folder, originator, source) and its ID's time,
  and refused while another interactive `codex` runs in the folder; a
  `codex` there that isn't found by that check (its folder unreadable, a
  name other than `codex`) and whose session is made after ours was
  launched, and prompted first, could still be taken for it (follow-up
  63).
- No turn events (`turn.start`, `turn.end`: postponed). Subagents are child
  sessions, linked from the parent by `subagent.spawned`.
- Repo resolution needs a GitHub `origin` remote (or `ENTIRE_STREAM_API` and
  `ENTIRE_STREAM_REPO_ID`).
- Open sessions idle for 1 h drop off the session list (no heartbeat yet);
  they stay reachable by ID.
- The server caps a session at 32 MiB: past it that stream stops
  (`session_too_large`), and the checkpoint keeps the full record.
- A transcript line over 64 MiB is not streamed (it is reported in the status:
  the session's log in `.entire/tmp/logs/`); the stream goes on after it, and the checkpoint keeps it.
- Images stream inline. One that would put its message over 1 MiB is
  replaced by a note (`[entire-stream: N-byte image omitted, …]`); the
  message's text stays, and the checkpoint keeps the image.

Details: [the spec](docs/specs/claude-stream.md),
[the architecture](docs/stream-architecture.md) and
[the follow-ups](docs/stream-followups.md).

## Install

**From the plugin index** (once entire-stream is public and listed there;
follow-up 20):

```sh
entire plugin install stream
entire stream version
```

`entire plugin upgrade stream` updates it. The CLI reads the plugin's name,
description and `agent_help` from `entire-plugin.yml` at the release's tag,
and downloads that tag's archive for your platform, checked against its
`checksums.txt`.

**Until then**, the repository is internal, so `entire plugin install
stream` and `entire plugin install https://github.com/entireio/entire-stream`
don't work for it: the CLI downloads release assets without a GitHub login.
Download a release with `gh` (logged in with access to this repository) and
install the binary as a local plugin. Builds exist for `darwin_arm64`,
`darwin_amd64`, `linux_arm64`, `linux_amd64`, `windows_amd64` and
`windows_arm64`:

```sh
dir=~/.local/share/entire-stream   # keep it: the plugin links to the binary here
mkdir -p "$dir"
gh release download -R entireio/entire-stream -p 'entire-stream_*_darwin_arm64.tar.gz' -O - |
  tar -xz -C "$dir" entire-stream
entire plugin install "$dir/entire-stream"
entire stream version              # entire-stream 0.1.0 (<commit>)
```

On Windows the asset is `entire-stream_*_windows_amd64.zip`, holding
`entire-stream.exe`.

`gh release download` takes the newest release; add its tag (`v0.1.0`)
after `download` for another one. To update, run the `gh release download …
| tar …` line again: the installed plugin is a link to `$dir/entire-stream`,
so the next run uses the new build without reinstalling. `entire plugin
upgrade stream` (and the background self-update, follow-up 61) only updates
plugins installed from the index or a repository: for this install it
fails ("has no install manifest"), and the background self-update logs that
to `self-update.log` at most hourly.

Either way, after installing, run `entire stream init-agents` in a checkout
to have the coding agents there check teammates' live sessions before they
edit (see the agent guide in `entire stream agent-help`). Each run's part of
a session's log in `.entire/tmp/logs/` starts with the version that wrote
it; include it with feedback. `entire plugin remove stream` uninstalls it.

Releasing: push a `v*` tag (`git tag v0.1.0 && git push origin v0.1.0`);
`.github/workflows/release.yml` runs the unit tests and goreleaser
(`.goreleaser.yaml`), which publishes the archives and `checksums.txt` as
that tag's GitHub release. `mise run release:check` validates the config and
builds the same archives into `dist/` without publishing anything.

## Development

Tooling is pinned in `mise.toml` (Go, golangci-lint, shellcheck,
goreleaser); `mise install` sets it up.

```sh
mise run build     # entire-stream and the tools into bin/
mise run test      # unit tests
mise run test:ci   # unit tests with -race (what CI runs)
mise run lint      # golangci-lint, gofmt, go mod tidy, shellcheck, mise.toml
mise run check     # fmt + lint + test:ci
mise run release:check  # goreleaser check + a snapshot release into dist/ (nothing published)
```

golangci-lint uses the linter set from entireio/cli but only reports issues
introduced since the merge base with `origin/main` (see `.golangci.yaml`);
run `git fetch origin main` if it complains that the ref is missing.

`internal/archtest` enforces the layering of
[the architecture](docs/stream-architecture.md). Codex sessions were
streamed by an earlier prototype over the
[Agent Client Protocol](https://agentclientprotocol.com); it was removed,
and `internal/codex` streams them from Codex's saved session files, as the
other agents' are.
