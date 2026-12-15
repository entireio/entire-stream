# Codex subagent fixture

`parent.jsonl` and `child.jsonl` are the two rollouts one `codex exec` run
saved when it spawned a subagent: the parent's (session_meta `source`
`"exec"`, originator `codex_exec`) and the subagent's (`source`
`{"subagent":{"thread_spawn":{"parent_thread_id":…}}}`, `thread_source`
`"subagent"`).

- Codex: `codex-cli 0.176.0` (0.172.0 writes the same records).
- Command: `TestContractSubagent` in `../../contract_test.go`:

  ```sh
  ENTIRE_CONTRACT_CAPTURE=<dir> go test -tags agentcontract \
    -run 'TestContractSubagent$' -count=1 ./internal/codex/
  ```

  It runs `codex exec "Spawn one subagent."` in a fresh git checkout, with
  its own `HOME` and `CODEX_HOME`, `TZ=UTC`, `SHELL=/bin/sh`, a dummy
  `CODEX_API_KEY`, every proxy variable set to a refusing
  `http://127.0.0.1:9` (with `NO_PROXY=127.0.0.1,localhost`, so it reaches
  only the test's server), and a scripted local model (an `httptest` Responses API server): the parent
  calls `collaboration.spawn_agent` (`fork_turns` `none`), then
  `collaboration.wait_agent`, then says "parent done"; the subagent says
  "child done". No real model was called.

Sanitized by the test as it writes them; every other byte is as Codex
wrote it:

- the checkout's temporary path is `/repo`, the temporary `HOME` is
  `/home` (so `CODEX_HOME` is `/home/.codex`);
- the shell Codex names (`<shell>…</shell>`, `"shell":"…"`) is `sh`:
  Codex takes the login shell from the user database, not `SHELL`;
- the session_meta's `payload.base_instructions.text` is
  `"<instructions>"` (the same text is still in the first developer
  message).

The capture fails, writing nothing, when a sanitized rollout still holds
the run's checkout or home, this machine's home, temporary folder, user
or host name, `/Users/`, `/var/folders/`, `/private/var/`, `github.com`,
`git@`, the test checkout's git remotes, or names another shell.

Used by `TestFollowSubagent*` here, and end to end by
`TestCodexStreamsASubagent` in `internal/stream/codex`, whose fake `codex`
saves the pair as Codex does: the parent's lines up to its spawn record
(`SubAgentActivity` `started`), then the child's rollout, then the rest of
the parent's. There the parent's session_meta is rewritten to a terminal
codex's (`"source":"cli"`, originator `codex-tui`): `codex exec`'s source
is not one `entire stream codex` follows (it runs the TUI; `codex exec` is
refused). The test also gives both threads fresh IDs (a new session's is
made at launch) and the checkout's path for `/repo`.
