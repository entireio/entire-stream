# Agent contract tests

The stream command never asks an agent where its session is: each agent
package predicts it, by re-implementing the agent's own rules (its home
folder and environment variable, how it names a folder after the
directory it runs in, how it names a session file, what a session's first
line holds). An agent release that changes one of those rules breaks the
stream silently: it waits for a file that never appears, or follows
another session.

The contract tests run the **real** agent and compare.

## What they check

For each agent (`internal/<agent>/contract_test.go`, build tag
`agentcontract`), in a fresh git checkout and a temporary agent home:

1. Predict the session's place with the package's own `Expect`, as the
   stream command does before launch.
2. Run the agent once, with a one-line prompt.
3. Diff the agent home before and after: the agent must have written
   exactly one session file, at the predicted place. A failure prints the
   agent's version, the predicted path and the paths it wrote.
4. `Locate`, `Latest` (the session `--continue` resumes) and `List` must
   find it, as having run in the launch folder.

OpenCode keeps its sessions in a database, not a file per session, so its
test (`internal/opencode/contract_test.go`, OpenCode 1 or 2, whichever
`opencode` is on `PATH`) checks instead, as the stream command runs it:

1. `DetectVersion` reads the version, and `FindDatabase` names a database
   file inside the test's data home.
2. `Expect` notes the sessions there are, and `Follow` runs (with a fake
   stream) while `opencode run` runs once with a one-line prompt.
3. `opencode session list` (the package's, per version) has exactly one
   session, run in the launch folder, and it is the one `Follow` streamed.
4. `FindDatabase` names the same file after the run (OpenCode 1 is asked
   `db path` only then, once its database exists), and the file is there.
5. `Locate`, `Latest` and `List` (the checkout's session logs) find it; its
   export reads as the CLI's OpenCode transcript, and so does its session
   log (what is streamed), each with the prompt as the user's message.

`TestContractSubagent` (same file) checks what subagent discovery relies
on, in a plain checkout: OpenCode runs once with a scripted provider (an
in-process `httptest` server) that answers the root's first turn with one
call of the `task` tool (OpenCode 2: `subagent`) and holds the subagent's
first request while the test checks, during the call:

1. The root's export (the listed session whose export names no parent)
   has exactly one `task` call naming a subagent session, with a valid
   OpenCode ID. The call is running, or, as OpenCode 2.5 runs a subagent
   in the background, already done while the subagent's own export is
   unfinished (what keeps the follower exporting it).
2. The subagent's export names the root as its parent (`info.parentID`).

After the run, the call is completed and names the same subagent, and the
CLI's OpenCode adapter links exactly one tool block to it (its
`result.agent.id`). An OpenCode that offers neither tool skips the test.
OpenCode 2's `subagent` tool is checked only by the nightly 2.x job (or a
local run with OpenCode 2 on `PATH`).

Codex also runs once with subagents (`TestContractSubagent`, plain
checkout only): its model is a scripted `httptest` server speaking the
Responses API, which has the parent call Codex's spawn tool
(`collaboration.spawn_agent`, offered in the request's `additional_tools`
input item since 0.172; skipped if none is offered), wait for it
(`wait_agent`), and finish; the subagent just answers. It checks:

1. Exactly two new rollouts, each in a day folder named
   `rollout-<time>-<id>.jsonl` after its session_meta `id`, every line
   complete JSON, each ending with its turn's `task_complete`.
2. The subagent's session_meta is a subagent's and names the parent at
   `source.subagent.thread_spawn.parent_thread_id`.
3. The follower finds the subagent as it would: its own parser
   (`spawnedThreads`, an `event_msg` `item_completed` of a
   `SubAgentActivity` with `kind` `started` and `agent_thread_id`) over
   the parent's lines names the subagent and nothing else; the
   subagent's `rolloutMeta.parent()` is the parent; and `locateChild`
   finds and verifies the subagent's rollout in the run's `CODEX_HOME`.
   The records naming the subagent, a `CollabAgentToolCall` `spawnAgent`
   with `receiver_thread_ids[0]` included, are logged only (0.172 and
   0.176 write only `SubAgentActivity`; their one `CollabAgentToolCall`
   is the wait's, with no receivers).
4. The CLI's `CodexItemRolloutDecided` takes the item path for the parent
   and the response_item path for the subagent.

`TestContractSubagentNested` has the subagent spawn one of its own and
checks 3 for both links: the parent's rollout names the subagent, and
the subagent's names the grandchild alone. Should the parent's rollout
name the grandchild too (as `fork_turns` copies a parent's lines), that
is logged: the follower then takes the launcher the grandchild's
session_meta names. With `ENTIRE_CONTRACT_CAPTURE=<dir>`, `TestContractSubagent` writes
both rollouts there, sanitized, and fails the capture if a private path,
name or remote is left: `internal/codex/testdata/subagent/` is one such
capture (its README says how it was made). Every codex contract run has
`SHELL=/bin/sh` and its proxies set to a refusing `127.0.0.1:9`, so it
reaches only the test's own server.

Each runs in folders chosen to exercise the naming rules
(`agentcontract.Checkouts`):

| Case | Exercises |
|---|---|
| plain | the layout |
| punctuation (`my.repo_v2 (x)`) | how dots, `_`, spaces and parentheses are encoded |
| unicode (`répo-😀`) | non-ASCII and UTF-16 surrogate pairs |
| subfolder | a launch folder inside the checkout; skipped for Cursor until follow-up 66 is fixed (it writes the transcript under the git root's folder) |
| long (over 200 characters) | Claude's cut-and-hash store names; skipped for Pi, Droid and Cursor, which don't shorten names and can't start there, and on Windows, which starts no process in a folder over 260 characters |
| symlink | launched through a link: names come from the resolved path; skipped on Windows for Pi and Droid until follow-up 68 is fixed (they record the link there) |

Every case runs for OpenCode, and one more in a plain checkout with
`OPENCODE_DB=contract.db` (a name relative to the data folder), which
`FindDatabase` must name.

Claude and Pi also run once without the session flag the stream command
adds, so the agent names the session itself: `Latest` must pick it.

| Agent | Mode run | Login |
|---|---|---|
| Claude | `claude -p --session-id <id>`, then `claude -p` | none: it writes the transcript, then fails "Not logged in" |
| Pi | `pi -p --session <file>`, then `pi -p` | a dummy `ANTHROPIC_API_KEY` |
| Droid | `droid exec` (the stream command refuses it, but it writes where an interactive droid does) | a real `FACTORY_API_KEY`: since 1.28 droid checks the key before writing the session (a dummy one fails "Authentication failed", issue #89); skipped without |
| Codex | `codex exec` (the stream command refuses it, but it saves its rollout where an interactive codex does); only where the rollout is saved and the `cwd` its first line names are checked, not the terminal TUI's `originator`/`source`, which `Expect` checks; and once with a subagent (above) | none: a dummy `CODEX_API_KEY` and a provider of the test's own (in its `CODEX_HOME`'s `config.toml`), an `httptest` server that refuses every request 401; it saves the rollout, then the request fails (codex 0.176 refuses to start with no key at all). The subagent tests' server answers as a scripted model instead, and they run with their own `HOME` too (Codex lists skills from `~/.agents`) |
| Cursor | interactive, in a pseudo-terminal (`script`): `--print` ignores `--new-session-id` | a real login: `CURSOR_API_KEY`, or a `cursor-agent login` the agent sees with the test's empty folders (macOS's keychain, not Linux's config folder); skipped without |
| OpenCode | `opencode run` (OpenCode 2: `run --standalone`, so no background service is started or used; the stream command doesn't stream `run`, follow-up 107, but it writes the session to the same database) | none: its configuration (in the test's `XDG_CONFIG_HOME`) enables only a provider of the test's own, an `httptest` server: for `TestContractSession` one that refuses every request 401, after the session is written; for `TestContractSubagent` the scripted one above, whose answers call no real model |

Claude, Pi and Codex run with no login or a dummy key, even when a real
one is in the environment: Claude's `ANTHROPIC_API_KEY`, OAuth token and
Bedrock/Vertex switches are removed, and its separate config folder hides
the login a `claude` made (the macOS keychain one included). Not covered:
a key supplied by an organisation's managed settings (an `apiKeyHelper`),
which Claude would still use, for one small call per run. Otherwise no
model is called and nothing is spent. Cursor and Droid make one real model
call per case. OpenCode runs with `HOME` and every XDG folder (data, config, state,
cache, runtime) in the test's temporary home, so neither the developer's
sessions, configuration and logins nor a running OpenCode 2 service are
seen; without its `OPENCODE_` variables (`OPENCODE_DB`,
`OPENCODE_CONFIG`...) but those turning off updates, the models list's
download, default plugins, LSP downloads and reading Claude Code's
settings; and without API keys, tokens or cloud credentials. Its only
model is the test's server.

OpenCode's cases run one at a time: the package runs `opencode` with the
test process's environment, which each case sets.

Cursor's cases run one at a time: cursor-agents started together stall. It
runs in `script`, which starts it in its own session; `RunTTY` stops that
process group (SIGTERM, then SIGKILL) and waits for it to be gone, so it
writes nothing during the temporary folders' cleanup.

`Run` (Claude, Pi, Droid, Codex, OpenCode) starts the agent in its own process group on
Unix and in a job object on Windows, and kills what is left of it once it
exits or at the run's timeout.

## Running

Locally, against the agents on `PATH`:

```sh
mise run test:agents
```

Nightly in CI (`.github/workflows/agents-nightly.yml`), one job per agent
against its latest release (OpenCode: one job for the latest 1.x, from
npm, and one for the latest 2.x, from GitHub's releases), on Linux and, for Claude, Pi and Droid, on
Windows, and on pushes that change the agent packages
(not on pull requests from forks, which get no secrets). A scheduled
failure opens (or comments on) an issue "Agent contract tests failing"; the
next green scheduled run closes it. The Cursor job needs the
`CURSOR_API_KEY` secret and the Droid jobs the `FACTORY_API_KEY` secret;
without it the test skips with a warning.

They are not part of `mise run check`: they need the agents installed and
reach their APIs.

## Not covered

- The options the stream command reads to choose the session, now read
  without the agents' option tables (follow-ups 62 and 63).
- The content of the transcript lines, which `github.com/entireio/cli`'s
  adapters read; `stream-replay --check` covers it against a recorded
  transcript.
- Whether an agent only appends to its file (Claude, Pi) or rewrites it
  (Droid, Cursor).
- Claude's subagent transcripts.
- Cursor on Windows: its test needs `script(1)`'s terminal (follow-up 67).
- Codex on Windows, and its terminal TUI's sessions (`Expect`'s rule):
  the test runs `codex exec`, on Linux.
- macOS: the nightly runs on Linux and Windows; `mise run test:agents`
  covers a Mac.
- OpenCode's terminal UI, which the stream command runs: the test runs
  `opencode run`, which writes to the same database. OpenCode on Windows,
  a build of another release channel (`opencode-<channel>.db`), an
  absolute `OPENCODE_DB`, OpenCode 1 before 1.2.4 (no `db path`),
  OpenCode 2's `--server`, and, of subagents, more than one call and a
  subagent's own subagents (`TestContractSubagent` checks one call,
  running or in the background, and its subagent's parent). With
  `OPENCODE_DB` set, OpenCode 1 creates no `opencode.db`, so
  `FindDatabase` never asks it and names the file from the variable alone.
