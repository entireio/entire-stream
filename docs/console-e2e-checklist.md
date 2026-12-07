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

Trail B1 (control from the page; with entire.io's B1 page):

- [ ] Default mode: the page shows control once the first turn reported
      its mode, and the terminal says "This session can also be controlled
      from its page on entire.com." then, once (not at the start); Stop on
      the page stops the running turn, the terminal shows the page stopped
      it and `(interrupted)`.
- [ ] A permission request: Allow on the page answers it (the terminal
      shows it answered on the page); y in the terminal first, then Allow
      on the page: the terminal's answer stands.
- [ ] Auto and acceptEdits: the page acts and says the mode next to its
      controls; plan too.
- [ ] Bypass at launch (`--dangerously-skip-permissions`), from settings,
      and switched mid-session: the page goes watch-only at the turn that
      reports it; End still works. At launch the terminal never says the
      page can control the session.
- [ ] End on the page ends the session as `/exit` does; Claude exits.
- [ ] `/exit` while the page is open: the host exits at once (no 20 s
      wait for the poll).
- [ ] A trail-A entire-api (no `host/commands`): the page watches only
      (End refused too), the terminal says nothing about it and never says
      the page can control the session.
- [ ] Laptop sleep and wake: the page's controls come back with the host.
- [ ] A Stop or Allow from the page that reaches the host over 30 s late
      (block the host's network, click, restore it after 40 s): not
      applied; the terminal says it "arrived too late, not applied", and
      the page shows the command expired.
- [ ] One failed poll (a brief network drop): the page keeps its
      controls; three in a row take them away until a poll works again.
