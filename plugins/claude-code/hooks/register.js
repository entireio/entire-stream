// Entire live-streaming plugin module for Claude Code.
//
// Commands:
//   /entire stream        — attach `entire stream attach claude:<id>` to this session
//   /entire stream off    — stop streaming (session remains resumable)
//   /entire stream status — show whether this session is streaming and its link
//
// Lifecycle:
//   - Uses $.process.spawn so Claude Code owns the child process and terminates
//     it automatically on /entire stream off, module reload, or session exit.
//   - On /clear (reason === "clear") or exit, streaming stops.
//   - On /resume (reason === "resume"), the previous stream stops and the
//     resumed session re-attaches automatically on its next turn.

const MAX_OUTPUT_CHARS = 64 * 1024;
const SESSION_ID_RE = /^[A-Za-z0-9._-]+$/;

function isValidSessionId(id) {
  return typeof id === "string" && id.length > 0 && id.length <= 128 && SESSION_ID_RE.test(id);
}

function appendBounded(buf, chunk) {
  if (!chunk || buf.length >= MAX_OUTPUT_CHARS) return buf;
  return (buf + chunk).slice(0, MAX_OUTPUT_CHARS);
}

function extractLink(text) {
  const match = text.match(/entire stream:\s*live:\s*([^\r\n]+)\r?\n/);
  if (!match) return null;
  const line = match[1].trim();
  const urlMatch = line.match(/https?:\/\/\S+/);
  return urlMatch ? urlMatch[0] : line;
}

function formatStartError(output, code) {
  const msg = output.trim();
  if (msg.includes("no such Claude session")) {
    return "Waiting for the first message in this session — send a message first, then run `/entire stream` again.";
  }
  return `Could not start streaming: ${msg || `exited with code ${code ?? "unknown"}`}`;
}

export function register(on) {
  let activeProc = null;
  let activeSessionId = null;
  let activeLink = null;
  let starting = false;
  let resumeStreaming = false;
  let lastEndedSessionId = null;

  async function stopActiveProc() {
    const proc = activeProc;
    activeProc = null;
    activeSessionId = null;
    activeLink = null;
    if (!proc) return false;
    try {
      await proc.return();
    } catch {
      // Child may have already exited.
    }
    return true;
  }

  on("session.start", async ($, e, next) => {
    await $.command.register({
      name: "entire",
      description: "Control Entire live streaming (stream | stream off | stream status)",
      argumentHint: "stream [off|status]",
    });
    return next(e);
  });

  on("command.run", { command: "entire" }, async ($, e) => {
    const arg = String(e.args || "").trim().toLowerCase();

    if (arg === "stream off" || arg === "off") {
      const wasPending = resumeStreaming;
      resumeStreaming = false;
      lastEndedSessionId = null;
      const stopped = await stopActiveProc();
      $.ui.status(undefined);
      if (!stopped && !wasPending) {
        return { text: "This session is not currently streaming." };
      }
      return { text: "Stopped streaming this session to Entire (the session remains resumable)." };
    }

    if (arg === "stream status" || arg === "status") {
      if (activeProc) {
        return {
          text: `Streaming session ${activeSessionId}: ${activeLink || "(connecting...)"}`,
        };
      }
      if (resumeStreaming) {
        return { text: "Streaming will resume automatically on the next turn in this session." };
      }
      return { text: "Not streaming. Run `/entire stream` to start." };
    }

    if (arg === "" || arg === "stream") {
      if (activeProc || starting) {
        return {
          text: `Already streaming this session: ${activeLink || activeSessionId || "(starting...)"}`,
        };
      }
      starting = true;
      resumeStreaming = false;
      lastEndedSessionId = null;

      let id;
      try {
        id = await $.session.id();
      } finally {
        starting = false;
      }
      if (activeProc) {
        return {
          text: `Already streaming this session: ${activeLink || activeSessionId}`,
        };
      }
      if (!isValidSessionId(id)) {
        return { text: "Could not determine a valid Claude session ID." };
      }

      const proc = $.process.spawn({ argv: ["entire", "stream", "attach", `claude:${id}`] });
      activeProc = proc;
      activeSessionId = id;
      activeLink = null;
      let output = "";
      let link = null;

      try {
        while (activeProc === proc) {
          const step = await proc.next();
          if (activeProc !== proc) {
            return { text: "Streaming cancelled before it finished starting." };
          }
          if (step.done) {
            activeProc = null;
            activeSessionId = null;
            activeLink = null;
            return { text: formatStartError(output, step.value?.code) };
          }
          output = appendBounded(output, step.value?.text || "");
          link = extractLink(output);
          if (link) {
            break;
          }
        }
      } catch (err) {
        if (activeProc === proc) {
          activeProc = null;
          activeSessionId = null;
          activeLink = null;
        }
        try {
          await proc.return();
        } catch {
          // ignore
        }
        return { text: `Could not start streaming: ${err?.message || String(err)}` };
      }

      if (activeProc !== proc) {
        return { text: "Streaming cancelled before it finished starting." };
      }
      activeLink = link;
      $.ui.status("● streaming");

      void (async () => {
        try {
          while (activeProc === proc) {
            const step = await proc.next();
            if (step.done) break;
          }
        } catch {
          // ignore
        } finally {
          if (activeProc === proc) {
            activeProc = null;
            activeSessionId = null;
            activeLink = null;
            if (!resumeStreaming) {
              $.ui.status(undefined);
            }
          }
        }
      })();

      return {
        text: `Streaming to Entire: ${link}\nRun \`/entire stream off\` to stop.`,
      };
    }

    return { text: "Usage: `/entire stream`, `/entire stream off`, or `/entire stream status`" };
  });

  on("turn.start", async ($, e, next) => {
    if (resumeStreaming && !activeProc) {
      const id = await $.session.id();
      if (resumeStreaming && !activeProc && isValidSessionId(id) && id !== lastEndedSessionId) {
        const proc = $.process.spawn({ argv: ["entire", "stream", "attach", `claude:${id}`] });
        activeProc = proc;
        activeSessionId = id;
        activeLink = null;
        $.ui.status("● streaming (resuming)");

        void (async () => {
          let output = "";
          let exitCode;
          try {
            while (activeProc === proc) {
              const step = await proc.next();
              if (step.done) {
                exitCode = step.value?.code;
                break;
              }
              if (!activeLink) {
                output = appendBounded(output, step.value?.text || "");
                const link = extractLink(output);
                if (link && activeProc === proc) {
                  activeLink = link;
                  resumeStreaming = false;
                  lastEndedSessionId = null;
                  $.ui.status("● streaming");
                }
              }
            }
          } catch {
            // ignore
          } finally {
            if (activeProc === proc) {
              const linked = Boolean(activeLink);
              activeProc = null;
              activeSessionId = null;
              activeLink = null;
              if (!linked && output.includes("no such Claude session")) {
                // Transcript not on disk yet; keep resumeStreaming true to retry next turn.
                $.ui.status("● streaming (resuming)");
              } else {
                if (!linked) {
                  resumeStreaming = false;
                  lastEndedSessionId = null;
                  $.ui.log(formatStartError(output, exitCode));
                }
                if (!resumeStreaming) {
                  $.ui.status(undefined);
                }
              }
            }
          }
        })();
      }
    }
    return next(e);
  });

  on("session.end", async ($, e, next) => {
    const wasStreaming = Boolean(activeProc);
    await stopActiveProc();
    if (wasStreaming && e?.reason === "resume") {
      resumeStreaming = true;
      lastEndedSessionId = e?.sessionId || null;
      $.ui.status("● streaming (resuming)");
    } else {
      resumeStreaming = false;
      lastEndedSessionId = null;
      $.ui.status(undefined);
    }
    return next(e);
  });
}
