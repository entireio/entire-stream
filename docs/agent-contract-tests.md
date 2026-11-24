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

Claude and Pi also run once without the session flag the stream command
adds, so the agent names the session itself: `Latest` must pick it.

| Agent | Mode run | Login |
|---|---|---|
| Claude | `claude -p --session-id <id>`, then `claude -p` | none: it writes the transcript, then fails "Not logged in" |
| Pi | `pi -p --session <file>`, then `pi -p` | a dummy `ANTHROPIC_API_KEY` |
| Droid | `droid exec` (the stream command refuses it, but it writes where an interactive droid does) | a dummy `FACTORY_API_KEY` |
| Codex | `codex exec` (the stream command refuses it, but it saves its rollout where an interactive codex does); only where the rollout is saved and the `cwd` its first line names are checked, not the terminal TUI's `originator`/`source`, which `Expect` checks | none: it saves the rollout, then the request fails 401 |
| Cursor | interactive, in a pseudo-terminal (`script`): `--print` ignores `--new-session-id` | a real login: `CURSOR_API_KEY`, or a `cursor-agent login` the agent sees with the test's empty folders (macOS's keychain, not Linux's config folder); skipped without |

Claude, Pi, Droid and Codex run with no login or a dummy key, even when a real
one is in the environment: Claude's `ANTHROPIC_API_KEY`, OAuth token and
Bedrock/Vertex switches are removed, and its separate config folder hides
the login a `claude` made (the macOS keychain one included). Not covered:
a key supplied by an organisation's managed settings (an `apiKeyHelper`),
which Claude would still use, for one small call per run. Otherwise no
model is called and nothing is spent. Cursor makes one real model call per
case.

Cursor's cases run one at a time: cursor-agents started together stall. It
runs in `script`, which starts it in its own session; `RunTTY` stops that
process group (SIGTERM, then SIGKILL) and waits for it to be gone, so it
writes nothing during the temporary folders' cleanup.

`Run` (Claude, Pi, Droid, Codex) starts the agent in its own process group on
Unix and in a job object on Windows, and kills what is left of it once it
exits or at the run's timeout.

## Running

Locally, against the agents on `PATH`:

```sh
mise run test:agents
```

Nightly in CI (`.github/workflows/agents-nightly.yml`), one job per agent
against its latest release, on Linux and, for Claude, Pi and Droid, on
Windows, and on pushes that change the agent packages
(not on pull requests from forks, which get no secrets). A scheduled
failure opens (or comments on) an issue "Agent contract tests failing"; the
next green scheduled run closes it. The Cursor job needs the
`CURSOR_API_KEY` secret; without it the test skips with a warning.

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
