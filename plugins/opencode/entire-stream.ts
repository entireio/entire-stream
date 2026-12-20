// Entire live-streaming plugin for OpenCode (1.x plugin hook API).
//
// Install globally at ~/.config/opencode/plugins/entire-stream.ts (or per repo
// at .opencode/plugins/entire-stream.ts).
//
// Commands:
//   /entire stream        — attach `entire stream attach opencode:<id>` to this session
//   /entire stream off    — stop streaming this session (remains resumable)
//   /entire stream status — show whether this session is streaming (and its web link when available)
//
// Uses node:child_process so hooks work under both Bun (OpenCode CLI/TUI) and
// Node (OpenCode Desktop) with no shell interpolation.
import { spawn, spawnSync, type ChildProcess } from "node:child_process";

const START_TIMEOUT_MS = 10_000;
// Longer than the Entire CLI's 5 s pluginCancelGrace so the dispatcher can
// forward SIGTERM and let entire-stream flush before we escalate to SIGKILL.
const STOP_WAIT_MS = 7_000;
const MAX_OUTPUT_CHARS = 64 * 1024;
const SESSION_ID_RE = /^[A-Za-z0-9._-]+$/;
const IS_WIN = process.platform === "win32";

type ToastVariant = "info" | "success" | "warning" | "error";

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

type StreamState = {
	child: ChildProcess;
	sessionId: string;
	live: boolean;
	link: string | null;
	stopped: boolean;
	failed: boolean;
};

function clean(v: unknown): string {
	const s = typeof v === "string" ? v.replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu, "").trim() : "";
	return s.length > 160 ? `${s.slice(0, 159)}…` : s;
}

function isValidSessionId(id: unknown): id is string {
	return typeof id === "string" && id.length > 0 && id.length <= 128 && SESSION_ID_RE.test(id);
}

function appendBounded(buf: string, chunk: string): string {
	if (!chunk || buf.length >= MAX_OUTPUT_CHARS) return buf;
	return (buf + chunk).slice(0, MAX_OUTPUT_CHARS);
}

function parseLiveLine(text: string): { live: true; url: string | null } | null {
	const match = text.match(/entire stream:\s*live:\s*([^\r\n]+)\r?\n/);
	if (!match) return null;
	const line = match[1].trim();
	const urlMatch = line.match(/https?:\/\/\S+/);
	const url = urlMatch && !/\/api\/v\d+\/repos\/[^/\s]+\/stream\/sessions\//.test(urlMatch[0]) ? urlMatch[0] : null;
	return { live: true, url };
}

function formatAttachError(output: string, code: number | null): string {
	const msg = output.trim();
	if (/no such OpenCode session/i.test(msg)) {
		return "Waiting for the first message in this session — send a message first, then run /entire stream again.";
	}
	if (/already being streamed|ErrSessionLocked/i.test(msg)) {
		return `This session is already being streamed (${clean(msg.split("\n").pop() || msg)}).`;
	}
	if (/unknown command "stream"|plugin.*not installed/i.test(msg) || /^Usage:\s*\n\s*entire \[flags\]/.test(msg)) {
		return "The entire-stream plugin is not installed. Run `entire plugin install stream` and try again.";
	}
	if (/unexpected argument "attach"|unknown command "attach"/i.test(msg)) {
		return "Your entire-stream plugin is too old for /entire stream. Run `entire plugin upgrade stream` and try again.";
	}
	if (/does not support 'entire redaction-config'/i.test(msg)) {
		return "Your Entire CLI is too old for repository/user redaction rules: upgrade `entire` to v0.14.1 or later (or set ENTIRE_STREAM_ALLOW_BUILTIN_REDACTION=1 to stream with built-in rules only).";
	}
	return `Could not start streaming: ${clean(msg.split("\n").pop() || `exited with code ${code ?? "unknown"}`)}`;
}

// signalTree delivers sig to the `entire` dispatcher and its `entire-stream`
// child process together: on POSIX via the detached process group (-pid), and
// on Windows via taskkill /T so the plugin worker is not orphaned.
function signalTree(child: ChildProcess, sig: "SIGTERM" | "SIGKILL", sync = false): void {
	const pid = child.pid;
	if (!pid) return;
	if (IS_WIN) {
		// Console children spawned with windowsHide have no window to receive a
		// non-forced taskkill close message, so terminate the tree directly.
		const args = ["/F", "/T", "/PID", String(pid)];
		try {
			if (sync) {
				spawnSync("taskkill", args, { stdio: "ignore", windowsHide: true });
			} else {
				spawn("taskkill", args, { stdio: "ignore", windowsHide: true }).unref();
			}
		} catch {
			// Best effort: process may have already exited.
		}
		return;
	}
	try {
		process.kill(-pid, sig);
	} catch {
		try {
			child.kill(sig);
		} catch {
			// Child may have already exited.
		}
	}
}

type PluginOptions = {
	connectConsole?: (state: StreamState, ready: () => void, disconnect: () => void) => void;
	startTimeoutMs?: number;
	stopWaitMs?: number;
};

const EntireStreamPlugin = async ({ directory, client }: PluginInput, options?: PluginOptions) => {
	const startTimeoutMs =
		typeof options?.startTimeoutMs === "number" && options.startTimeoutMs > 0
			? options.startTimeoutMs
			: START_TIMEOUT_MS;
	const stopWaitMs =
		typeof options?.stopWaitMs === "number" && options.stopWaitMs > 0
			? options.stopWaitMs
			: STOP_WAIT_MS;
	// Only the separate terminal UI module supplies a function. Server plugin
	// configuration and slash command arguments cannot opt into control.
	const connect = typeof options?.connectConsole === "function" ? options.connectConsole : undefined;
	const streams = new Map<string, StreamState>();
	const stopping = new Map<string, Promise<void>>();
	const generations = new Map<string, number>();
	let disposed = false;

	const bumpGeneration = (sessionId: string): number => {
		const next = (generations.get(sessionId) ?? 0) + 1;
		generations.set(sessionId, next);
		return next;
	};

	const toast = async (message: string, variant: ToastVariant = "info") => {
		try {
			await client?.tui?.showToast?.({ body: { message, variant } });
		} catch {
			// TUI toast is best-effort (headless/SDK runs have no TUI).
		}
	};

	const stopSession = (sessionId: string): Promise<boolean> => {
		bumpGeneration(sessionId);
		const cur = streams.get(sessionId);
		if (!cur) return Promise.resolve(false);
		streams.delete(sessionId);
		cur.stopped = true;
		const exited =
			cur.child.exitCode !== null || cur.child.signalCode !== null
				? Promise.resolve()
				: new Promise<void>((resolve) => {
						let killTimer: ReturnType<typeof setTimeout> | undefined;
						const done = () => {
							clearTimeout(t);
							if (killTimer) clearTimeout(killTimer);
							resolve();
						};
						const t = setTimeout(() => {
							signalTree(cur.child, "SIGKILL");
							killTimer = setTimeout(done, 1000);
						}, stopWaitMs);
						cur.child.once("close", done);
						cur.child.once("error", done);
					});
		signalTree(cur.child, "SIGTERM");
		const wait = exited.finally(() => {
			if (stopping.get(sessionId) === wait) stopping.delete(sessionId);
		});
		stopping.set(sessionId, wait);
		return wait.then(() => true);
	};

	const stopAll = async () => {
		for (const sid of generations.keys()) {
			bumpGeneration(sid);
		}
		await Promise.all([...streams.keys()].map((sid) => stopSession(sid)));
	};

	const onProcessExit = () => {
		disposed = true;
		for (const cur of streams.values()) {
			cur.stopped = true;
			signalTree(cur.child, "SIGTERM", true);
		}
		streams.clear();
	};
	process.once("exit", onProcessExit);

	const signals: NodeJS.Signals[] = IS_WIN ? ["SIGTERM", "SIGINT"] : ["SIGTERM", "SIGHUP", "SIGINT"];
	const signalHandlers = new Map<NodeJS.Signals, () => void>();
	const removeSignalHandlers = () => {
		for (const [sig, handler] of signalHandlers) {
			process.off(sig, handler);
		}
		signalHandlers.clear();
	};
	for (const sig of signals) {
		const handler = () => {
			onProcessExit();
			removeSignalHandlers();
			process.off("exit", onProcessExit);
			// Re-raise only when no other listener (e.g. OpenCode itself) is
			// handling the signal so we don't cut short the host's own cleanup.
			if (process.listenerCount(sig) === 0) {
				try {
					process.kill(process.pid, sig);
				} catch {
					process.exit(1);
				}
			}
		};
		signalHandlers.set(sig, handler);
		process.on(sig, handler);
	}

	const startSession = async (sessionId: string): Promise<{ message: string; variant: ToastVariant }> => {
		if (disposed) {
			return { message: "Streaming cancelled.", variant: "info" };
		}
		if (!isValidSessionId(sessionId)) {
			return { message: "Could not determine a valid OpenCode session ID.", variant: "error" };
		}
		const gen = bumpGeneration(sessionId);
		const pendingStop = stopping.get(sessionId);
		if (pendingStop) {
			await pendingStop;
			if (disposed || generations.get(sessionId) !== gen) {
				return { message: "Streaming cancelled.", variant: "info" };
			}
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

		const child = spawn("entire", ["stream", "attach", ...(connect ? ["--console"] : []), `opencode:${sessionId}`], {
			cwd: directory,
			shell: false,
			detached: !IS_WIN,
			windowsHide: true,
			stdio: [connect ? "pipe" : "ignore", "pipe", "pipe"],
		});
		const state: StreamState = { child, sessionId, live: false, link: null, stopped: false, failed: false };
		streams.set(sessionId, state);

		let output = "";
		let settled = false;
		let resolveStart!: (res: { ok: true; link: string | null } | { ok: false; msg: string } | { timeout: true }) => void;
		const started = new Promise<{ ok: true; link: string | null } | { ok: false; msg: string } | { timeout: true }>((r) => {
			resolveStart = r;
		});

		const finishStart = (res: { ok: true; link: string | null } | { ok: false; msg: string } | { timeout: true }) => {
			if (settled) return;
			settled = true;
			clearTimeout(timer);
			resolveStart(res);
		};

		const timer = setTimeout(() => {
			finishStart({ timeout: true });
		}, startTimeoutMs);

		const onChunk = (chunk: Buffer | string) => {
			if (state.live) return;
			output = appendBounded(output, chunk.toString());
			const parsed = parseLiveLine(output);
			if (parsed && streams.get(sessionId) === state && !state.stopped) {
				state.live = true;
				state.link = parsed.url;
				finishStart({ ok: true, link: parsed.url });
			}
		};
		if (connect) {
			connect(state, () => finishStart({ ok: true, link: state.link }), () => {
				if (streams.get(sessionId) === state) void stopSession(sessionId);
			});
			child.stderr?.resume();
		} else {
			child.stdout?.on("data", onChunk);
			child.stderr?.on("data", onChunk);
		}

		child.on("error", (err: NodeJS.ErrnoException) => {
			state.failed = true;
			if (streams.get(sessionId) === state) {
				streams.delete(sessionId);
			}
			const msg =
				err.code === "ENOENT"
					? "Could not find `entire` on PATH. Install the Entire CLI and try again."
					: `Could not start streaming: ${clean(err.message)}`;
			if (!settled) {
				finishStart({ ok: false, msg });
			} else if (!state.stopped) {
				void toast(msg, "error");
			}
		});

		child.on("close", (code) => {
			if (streams.get(sessionId) === state) {
				streams.delete(sessionId);
			}
			if (state.failed) return;
			if (connect && !state.stopped) {
				const msg = "Console disconnected. Check Entire and the server, then retry /entire-console.";
				if (!settled) finishStart({ ok: false, msg });
				else void toast(msg, "warning");
				return;
			}
			if (!settled) {
				finishStart({
					ok: false,
					msg: state.stopped ? "Streaming cancelled." : formatAttachError(output, code),
				});
			} else if (!state.stopped) {
				void toast(
					state.live
						? `Entire streaming stopped unexpectedly (exit ${code ?? "unknown"}). Run /entire stream to resume.`
						: formatAttachError(output, code),
					state.live ? "warning" : "error",
				);
			}
		});

		const res = await started;
		if ("timeout" in res) {
			if (connect) {
				if (streams.get(sessionId) === state) await stopSession(sessionId);
				return { message: "Console startup timed out.", variant: "error" };
			}
			return {
				message:
					"Still starting the stream in the background (starting with the conversation so far; with built-in, repository, and user redaction rules applied). Run /entire stream status to check, or /entire stream off to stop.",
				variant: "info",
			};
		}
		if (res.ok) {
			if (connect) return { message: "Console connected. " + (res.link ?? ""), variant: "success" };
			return {
				message: res.link
					? `Streaming to Entire (starting with the conversation so far; with built-in, repository, and user redaction rules applied): ${res.link}. Run /entire stream off to stop.`
					: "Streaming to Entire (starting with the conversation so far; with built-in, repository, and user redaction rules applied). Run /entire stream off to stop.",
				variant: "success",
			};
		}
		return { message: res.msg, variant: "error" };
	};

	const handleCommand = async (sessionId: string, rawArgs: string): Promise<{ message: string; variant: ToastVariant }> => {
		const arg = rawArgs.trim().replace(/^["']|["']$/g, "").trim().replace(/\s+/g, " ").toLowerCase();
		if (arg === "stream off" || arg === "off") {
			if (!(await stopSession(sessionId))) {
				return { message: "This session is not currently streaming.", variant: "info" };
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
		...(connect && {
			toggleConsole: async (id: string) => {
				if (streams.has(id)) {
					await stopSession(id);
					await toast("Console disconnected.");
				} else {
					const result = await startSession(id);
					await toast(result.message, result.variant);
				}
			},
		}),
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
				if (sid) await stopSession(sid);
			} else if (event?.type === "server.instance.disposed") {
				await stopAll();
			}
		},

		dispose: async () => {
			disposed = true;
			process.off("exit", onProcessExit);
			removeSignalHandlers();
			await stopAll();
		},
	};
};

export default EntireStreamPlugin;
