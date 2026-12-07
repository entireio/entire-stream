# Console: local end-to-end checklist

Run before each console trail's first push, with the real `claude`
against a local entire-api and entire.io, in a terminal and a browser
(laptop and phone). Record the results, with the Claude version, in the
PR; "To verify" results also go into the redesign spec.

Trail A (`entire stream claude --console`, the page read-only):

- [ ] Start: the start notice once; the status line shows the mode Claude
      reports (Ask, and `--permission-mode auto`, `acceptEdits`, `plan`).
- [ ] Whether Claude reports its permission mode at startup (before the
      first turn) or only per turn; whether a turn's mode can change
      mid-session (Shift-Tab equivalents, `/permissions`).
- [ ] Auto mode: what reaches the terminal as a permission prompt (and the
      page), what runs without asking.
- [ ] Bypass from settings (`permissions.defaultMode: bypassPermissions`)
      and `--dangerously-skip-permissions`: Claude starts, asks nothing.
- [ ] Which typed slash commands work headless (`/cost`, `/compact`,
      `/model`, `/help`, a custom command); `/clear` refused; `/exit` ends.
      Whether `/reset` and `/new` are `/clear`'s aliases (the console
      refuses them as possible ones).
- [ ] y/n on a permission; the page shows it and its answer, read-only.
      Two at once (subagents): `y 2` answers the second.
- [ ] Ctrl-C mid-tool stops the turn only, and the terminal shows
      `(interrupted)`.
- [ ] A long tool (`ping -c 120 127.0.0.1`), y, Ctrl-C (or the page's
      Stop), then `/exit` (or End): a clean end, exit 0, no "Claude
      exited" and no resume hint.
- [ ] `/detach`, then `entire stream claude:<id> --console` from another
      folder; two terminals at once. A plain `entire stream claude:<id>`
      (no `--console`) doesn't attach: it is refused as already streamed.
- [ ] Sleep the laptop mid-turn (keep-awake should hold it while the turn
      runs); after a forced sleep, the page shows Offline, then back.
- [ ] A second machine: `entire stream claude:<id> --console` refused
      naming the first.
- [ ] Kill the host (`kill -9`): Claude stops within a second; the next
      `--console` waits for the old host to time out, then runs.
- [ ] Login expiry (`entire logout`, or revoke the token): the terminal
      says so, Claude keeps running; after `entire login` it resumes, and
      `stream-replay --check` of the session MATCHes.
- [ ] Proxy/LB idle timeouts on the API path (heartbeat every 15 s).
- [ ] Windows: no console window opens for the host, Claude, `entire` or
      `git` while a console session runs.
