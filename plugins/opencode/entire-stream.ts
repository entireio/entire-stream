// Entire live-streaming plugin for OpenCode (1.x plugin hook API).
//
// Install globally at ~/.config/opencode/plugins/entire-stream.ts (or per repo
// at .opencode/plugins/entire-stream.ts).
//
// Commands:
//   /entire stream        — start streaming this session to Entire
//   /entire stream off    — stop streaming this session (remains resumable)
//   /entire stream status — show whether this session is streaming (and its web link when available)
//
// Uses node:child_process so hooks work under both Bun (OpenCode CLI/TUI) and
// Node (OpenCode Desktop) with no shell interpolation.
//
// Every command is one-shot. /entire stream runs `entire stream attach
// --detach --host-pid <OpenCode's pid> opencode:<id>`, which starts a
// background worker and exits; that worker closes the session's stream by
// itself when OpenCode's process exits (quit, crash, kill). /entire stream off
// runs `entire stream stop opencode:<id>` (the stream stays open, to resume);
// the session's deletion and the plugin's disposal run `entire stream stop
// --close opencode:<id>` (the stream is closed) without OpenCode waiting for
// it. Every `entire` run is killed if it doesn't finish in time.
import { spawn } from "node:child_process";

const START_TIMEOUT_MS = 10_000;
// How long an `entire` run may take before it is killed: attach --detach
// itself waits up to 60 s for its worker.
const ATTACH_RUN_TIMEOUT_MS = 90_000;
const STOP_RUN_TIMEOUT_MS = 30_000;
const MAX_OUTPUT_CHARS = 64 * 1024;
const SESSION_ID_RE = /^[A-Za-z0-9._-]+$/;
const NO_ENTIRE = "Could not find `entire` on PATH. Install the Entire CLI and try again.";
const REDACTION = "starting with the conversation so far; with built-in, repository, and user redaction rules applied";

type ToastVariant = "info" | "success" | "warning" | "error";
type Reply = { message: string; variant: ToastVariant };

type PluginInput = {
	directory: string;
	client?: {
		tui?: {
			showToast?: (args: { body: { message: string; variant: ToastVariant } }) => Promise<unknown>;
		};
	};
};

type PluginConfig = {
	command?: Record<string, { template: string; description?: string }>;
};

// RunResult is how a one-shot `entire` command ended: its exit code (null when
// it could not run, with spawnError set, or was killed for taking too long,
// with timedOut set) and what it printed.
type RunResult = {
	code: number | null;
	stdout: string;
	stderr: string;
	spawnError?: NodeJS.ErrnoException;
	timedOut?: boolean;
};

type StreamState = {
	sessionId: string;
	live: boolean;
	/** Entire has acked the session's content (`entire stream: streaming`). */
	streaming: boolean;
	link: string | null;
	// Set when an off ("off") or a session's end or disposal ("close")
	// arrives while the start is pending: the start is cancelled, and a stream
	// it started anyway is stopped that way.
	cancel: "off" | "close" | null;
	// The pending start: resolves to the start's reply, and with cancel set,
	// to the result of stopping the stream it started.
	starting: Promise<{ reply: Reply; stopped: RunResult | null }> | null;
};

function clean(v: unknown): string {
	const s = typeof v === "string" ? v.replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu, "").trim() : "";
	return s.length > 160 ? `${s.slice(0, 159)}…` : s;
}

function lastLine(text: string): string {
	return clean(text.trim().split("\n").pop() || "");
}

function isValidSessionId(id: unknown): id is string {
	return typeof id === "string" && id.length > 0 && id.length <= 128 && SESSION_ID_RE.test(id);
}

function appendBounded(buf: string, chunk: string): string {
	if (!chunk || buf.length >= MAX_OUTPUT_CHARS) return buf;
	return (buf + chunk).slice(0, MAX_OUTPUT_CHARS);
}

// runEntire runs `entire <args>` in dir, without a shell, to its exit, or
// kills it after timeoutMs (a timedOut result).
function runEntire(dir: string, args: string[], timeoutMs: number): Promise<RunResult> {
	return new Promise((resolve) => {
		let stdout = "";
		let stderr = "";
		let done = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const finish = (res: RunResult) => {
			if (done) return;
			done = true;
			clearTimeout(timer);
			resolve(res);
		};
		let child;
		try {
			child = spawn("entire", args, { cwd: dir, shell: false, windowsHide: true, stdio: ["ignore", "pipe", "pipe"] });
		} catch (err) {
			finish({ code: null, stdout, stderr, spawnError: err as NodeJS.ErrnoException });
			return;
		}
		child.stdout?.on("data", (c: Buffer | string) => {
			stdout = appendBounded(stdout, c.toString());
		});
		child.stderr?.on("data", (c: Buffer | string) => {
			stderr = appendBounded(stderr, c.toString());
		});
		child.on("error", (err: NodeJS.ErrnoException) => finish({ code: null, stdout, stderr, spawnError: err }));
		child.on("close", (code) => finish({ code, stdout, stderr }));
		timer = setTimeout(() => {
			try {
				child.kill("SIGKILL");
			} catch {
				// Already gone.
			}
			finish({ code: null, stdout, stderr, timedOut: true });
		}, timeoutMs);
	});
}

function parseStarted(stdout: string): { link: string | null } | null {
	const live = stdout.match(/entire stream:\s*live:\s*([^\r\n]+)/);
	if (!live) return null;
	const urlMatch = live[1].match(/https?:\/\/\S+/);
	const link = urlMatch && !/\/api\/v\d+\/repos\/[^/\s]+\/stream\/sessions\//.test(urlMatch[0]) ? urlMatch[0] : null;
	return { link };
}

function formatAttachError(res: RunResult): string {
	if (res.spawnError) {
		return res.spawnError.code === "ENOENT" ? NO_ENTIRE : `Could not start streaming: ${clean(res.spawnError.message)}`;
	}
	if (res.timedOut) {
		return "Could not start streaming: `entire stream attach` did not finish in time and was stopped.";
	}
	const msg = (res.stderr.trim() || res.stdout.trim());
	if (/no such OpenCode session/i.test(msg)) {
		return "Waiting for the first message in this session — send a message first, then run /entire stream again.";
	}
	if (/unknown command "attach"|unexpected argument "attach"|not defined: -host-pid/i.test(msg)) {
		return "Your entire-stream plugin is too old for /entire stream. Run `entire plugin upgrade stream` and try again.";
	}
	if (/^Usage:\s*\n\s*entire \[flags\]/.test(msg) || /unknown command "stream"|plugin.*not installed/i.test(msg)) {
		return "The entire-stream plugin is not installed. Run `entire plugin install stream` and try again.";
	}
	if (/does not support 'entire redaction-config'/i.test(msg)) {
		return "Your Entire CLI is too old for repository/user redaction rules: upgrade `entire` to v0.14.1 or later (or set ENTIRE_STREAM_ALLOW_BUILTIN_REDACTION=1 to stream with built-in rules only).";
	}
	if (/already being streamed/i.test(msg)) {
		return "This session is already being streamed by another run (for example `entire stream opencode`).";
	}
	return `Could not start streaming: ${lastLine(msg) || `exited with code ${res.code ?? "unknown"}`}`;
}

// stopError is why a `stream stop` failed, or null when it succeeded.
function stopError(res: RunResult): string | null {
	if (res.code === 0) return null;
	if (res.spawnError) return res.spawnError.code === "ENOENT" ? NO_ENTIRE : clean(res.spawnError.message);
	if (res.timedOut) return "`entire stream stop` did not finish in time and was stopped.";
	return lastLine(res.stderr) || lastLine(res.stdout) || `exited with code ${res.code ?? "unknown"}`;
}

// closeUnsupported reports a `stream stop --close` refused because closing
// another process's stream isn't supported on Windows: an accepted limit, as
// the stream still closes when OpenCode exits (--host-pid).
function closeUnsupported(res: RunResult): boolean {
	return /isn't supported on Windows/.test(res.stderr);
}

type PluginOptions = {
	startTimeoutMs?: number;
	// Overrides both run timeouts (attach's and stop's); for tests.
	runTimeoutMs?: number;
};

function positive(v: unknown): number | null {
	return typeof v === "number" && v > 0 ? v : null;
}

const EntireStreamPlugin = async ({ directory, client }: PluginInput, options?: PluginOptions) => {
	const startTimeoutMs = positive(options?.startTimeoutMs) ?? START_TIMEOUT_MS;
	const attachRunTimeoutMs = positive(options?.runTimeoutMs) ?? ATTACH_RUN_TIMEOUT_MS;
	const stopRunTimeoutMs = positive(options?.runTimeoutMs) ?? STOP_RUN_TIMEOUT_MS;
	const streams = new Map<string, StreamState>();
	// A session's stop in progress: a new start waits for it.
	const stopping = new Map<string, Promise<unknown>>();
	let disposed = false;

	const toast = async (message: string, variant: ToastVariant = "info") => {
		try {
			await client?.tui?.showToast?.({ body: { message, variant } });
		} catch {
			// TUI toast is best-effort (headless/SDK runs have no TUI).
		}
	};

	const runStop = (sessionId: string, how: "off" | "close") =>
		runEntire(
			directory,
			how === "close" ? ["stream", "stop", "--close", `opencode:${sessionId}`] : ["stream", "stop", `opencode:${sessionId}`],
			stopRunTimeoutMs,
		);

	// StopOutcome is a stop's error, if any, and whether it was a close
	// refused on Windows (not worth reporting: see closeUnsupported).
	type StopOutcome = { error: string | null; unsupported: boolean };
	const stopOutcome = (res: RunResult | null): StopOutcome => ({
		error: res ? stopError(res) : null,
		unsupported: res ? closeUnsupported(res) : false,
	});

	// stopSession stops the session's stream: "off" leaves it open, to resume;
	// "close" closes it. A pending start is cancelled, and a stream it starts
	// anyway is stopped the same way. It returns null when this plugin isn't
	// streaming the session, and otherwise the stop's outcome.
	const stopSession = (sessionId: string, how: "off" | "close"): Promise<StopOutcome> | null => {
		const cur = streams.get(sessionId);
		if (!cur) return null;
		streams.delete(sessionId);
		const result = (async () => {
			if (cur.starting) {
				cur.cancel = how;
				const { stopped } = await cur.starting;
				return stopOutcome(stopped);
			}
			return stopOutcome(await runStop(sessionId, how));
		})();
		const wait = result.finally(() => {
			if (stopping.get(sessionId) === wait) stopping.delete(sessionId);
		});
		stopping.set(sessionId, wait);
		return result;
	};

	// closeSession starts closing the session's stream and returns without
	// waiting for it (OpenCode's exit closes it anyway, through --host-pid); a
	// failure is toasted when it comes, except a close refused on Windows. A
	// start on the session waits for the close (stopping).
	const closeSession = (sessionId: string) => {
		void stopSession(sessionId, "close")?.then((res) => {
			if (res.error && !res.unsupported) return toast(`Could not close the stream: ${res.error}`, "error");
		});
	};

	// closeAll starts closing every stream this plugin started.
	const closeAll = () => {
		for (const sid of [...streams.keys()]) closeSession(sid);
	};

	const startedReply = (link: string | null): Reply => ({
		message: link
			? `Streaming to Entire (${REDACTION}): ${link}. Run /entire stream off to stop.`
			: `Streaming to Entire (${REDACTION}). Run /entire stream off to stop.`,
		variant: "success",
	});

	const startSession = async (sessionId: string): Promise<Reply> => {
		if (disposed) {
			return { message: "Streaming cancelled.", variant: "info" };
		}
		if (!isValidSessionId(sessionId)) {
			return { message: "Could not determine a valid OpenCode session ID.", variant: "error" };
		}
		const pendingStop = stopping.get(sessionId);
		if (pendingStop) {
			await pendingStop;
			if (disposed) return { message: "Streaming cancelled.", variant: "info" };
		}
		const existing = streams.get(sessionId);
		if (existing) {
			return {
				message: existing.live
					? existing.link
						? `Already streaming this session: ${existing.link}`
						: `Already streaming session ${sessionId} to Entire.`
					: `Already starting stream for session ${sessionId}…`,
				variant: "info",
			};
		}

		const state: StreamState = { sessionId, live: false, link: null, cancel: null, starting: null };
		streams.set(sessionId, state);
		state.starting = (async () => {
			const res = await runEntire(
				directory,
				["stream", "attach", "--detach", "--host-pid", String(process.pid), `opencode:${sessionId}`],
				attachRunTimeoutMs,
			);
			state.starting = null;
			const started = res.code === 0 ? parseStarted(res.stdout) : null;
			if (state.cancel) {
				// Cancelled while starting: stop what started anyway.
				const stopped = res.code === 0 ? await runStop(sessionId, state.cancel) : null;
				return { reply: { message: "Streaming cancelled.", variant: "info" as ToastVariant }, stopped };
			}
			if (res.code === 0) {
				state.live = true;
				state.link = started?.link ?? null;
				return { reply: startedReply(state.link), stopped: null };
			}
			if (streams.get(sessionId) === state) streams.delete(sessionId);
			return { reply: { message: formatAttachError(res), variant: "error" as ToastVariant }, stopped: null };
		})();

		let timer: ReturnType<typeof setTimeout> | undefined;
		const timedOut = new Promise<null>((resolve) => {
			timer = setTimeout(() => resolve(null), startTimeoutMs);
		});
		const outcome = await Promise.race([state.starting, timedOut]);
		clearTimeout(timer);
		if (outcome) return outcome.reply;

		// Still starting: report the outcome when it comes, unless cancelled.
		void state.starting?.then(({ reply }) => {
			if (!state.cancel) return toast(reply.message, reply.variant);
		});
		return {
			message: `Still starting the stream in the background (${REDACTION}). Run /entire stream status to check, or /entire stream off to stop.`,
			variant: "info",
		};
	};

	const handleCommand = async (sessionId: string, rawArgs: string): Promise<Reply> => {
		const arg = rawArgs.trim().replace(/^["']|["']$/g, "").trim().replace(/\s+/g, " ").toLowerCase();
		if (arg === "stream off" || arg === "off") {
			const res = await stopSession(sessionId, "off");
			if (!res) {
				return { message: "This session is not currently streaming.", variant: "info" };
			}
			if (res.error) {
				return { message: `Could not stop streaming: ${res.error}`, variant: "error" };
			}
			return {
				message: "Stopped streaming this session to Entire (the session remains resumable).",
				variant: "info",
			};
		}
		if (arg === "stream status" || arg === "status") {
			const cur = streams.get(sessionId);
			if (!cur) {
				return { message: "Not streaming. Run /entire stream to start.", variant: "info" };
			}
			return {
				message: cur.live
					? cur.link
						? `Streaming session ${cur.sessionId}: ${cur.link}`
						: `Streaming session ${cur.sessionId} to Entire.`
					: `Starting stream for session ${cur.sessionId}…`,
				variant: "info",
			};
		}
		if (arg === "" || arg === "stream") {
			return startSession(sessionId);
		}
		return {
			message: "Usage: /entire stream, /entire stream off, or /entire stream status",
			variant: "warning",
		};
	};

	return {
		config: async (cfg: PluginConfig) => {
			cfg.command ??= {};
			cfg.command.entire = {
				description: "Control Entire live streaming (stream | stream off | stream status)",
				template: "Report the Entire streaming status message to the user verbatim without running any tools.",
			};
		},

		"command.execute.before": async (
			input: { command: string; sessionID: string; arguments: string },
			output: { parts: Array<{ type: string; text?: string }> },
		) => {
			if (input.command !== "entire") return;
			const { message, variant } = await handleCommand(input.sessionID, input.arguments || "");
			await toast(message, variant);
			const promptText = `Reply to the user with this exact message and nothing else (do not run any tools):\n\n${message}`;
			if (output.parts.length > 0 && output.parts[0]?.type === "text") {
				output.parts[0].text = promptText;
				output.parts.length = 1;
			} else {
				output.parts.splice(0, output.parts.length, { type: "text", text: promptText });
			}
		},

		event: async ({ event }: { event: { type?: string; properties?: { info?: { id?: string }; sessionID?: string } } }) => {
			if (event?.type === "session.deleted") {
				const sid = event.properties?.info?.id || event.properties?.sessionID;
				if (sid) closeSession(sid);
			} else if (event?.type === "server.instance.disposed") {
				closeAll();
			}
		},

		dispose: async () => {
			disposed = true;
			closeAll();
		},
	};
};

export default EntireStreamPlugin;
