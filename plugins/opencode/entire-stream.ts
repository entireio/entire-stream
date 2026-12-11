// Entire live-streaming plugin for OpenCode.
//
// Install globally at ~/.config/opencode/plugins/entire-stream.ts (or per repo
// at .opencode/plugins/entire-stream.ts).
//
// Commands:
//   /entire stream        — attach `entire stream attach opencode:<id>` to this session
//   /entire stream off    — stop streaming this session (remains resumable)
//   /entire stream status — show whether this session is streaming and its live link
//
// Uses node:child_process so hooks work under both Bun (OpenCode CLI/TUI) and
// Node (OpenCode Desktop) with no shell interpolation.
import { spawn, type ChildProcess } from "node:child_process";

const START_TIMEOUT_MS = 10_000;
const MAX_OUTPUT_CHARS = 64 * 1024;
const SESSION_ID_RE = /^[A-Za-z0-9._-]+$/;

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
	link: string | null;
	stopped: boolean;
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

function extractLink(text: string): string | null {
	const match = text.match(/entire stream:\s*live:\s*([^\r\n]+)\r?\n/);
	if (!match) return null;
	const line = match[1].trim();
	const urlMatch = line.match(/https?:\/\/\S+/);
	return urlMatch ? urlMatch[0] : line;
}

function formatAttachError(output: string, code: number | null): string {
	const msg = output.trim();
	if (/no such OpenCode session/i.test(msg)) {
		return "Waiting for the first message in this session — send a message first, then run /entire stream again.";
	}
	if (/already being streamed|ErrSessionLocked/i.test(msg)) {
		return `This session is already being streamed (${clean(msg.split("\n").pop() || msg)}).`;
	}
	if (/unknown command "stream"|plugin.*not installed/i.test(msg)) {
		return "The entire-stream plugin is not installed. Run `entire plugin install stream` and try again.";
	}
	if (/unexpected argument "attach"|unknown command "attach"/i.test(msg)) {
		return "Your entire-stream plugin is too old for /entire stream. Run `entire plugin upgrade stream` and try again.";
	}
	return `Could not start streaming: ${clean(msg.split("\n").pop() || `exited with code ${code ?? "unknown"}`)}`;
}

export const EntireStreamPlugin = async ({ directory, client }: PluginInput) => {
	const streams = new Map<string, StreamState>();

	const toast = async (message: string, variant: ToastVariant = "info") => {
		try {
			await client?.tui?.showToast?.({ body: { message, variant } });
		} catch {
			// TUI toast is best-effort (headless/SDK runs have no TUI).
		}
	};

	const stopSession = (sessionId: string): boolean => {
		const cur = streams.get(sessionId);
		if (!cur) return false;
		streams.delete(sessionId);
		cur.stopped = true;
		try {
			cur.child.kill("SIGTERM");
		} catch {
			// Child may have already exited.
		}
		return true;
	};

	const stopAll = () => {
		for (const sid of [...streams.keys()]) {
			stopSession(sid);
		}
	};

	const startSession = async (sessionId: string): Promise<{ message: string; variant: ToastVariant }> => {
		if (!isValidSessionId(sessionId)) {
			return { message: "Could not determine a valid OpenCode session ID.", variant: "error" };
		}
		const existing = streams.get(sessionId);
		if (existing) {
			return {
				message: existing.link
					? `Already streaming this session: ${existing.link}`
					: `Already starting stream for session ${sessionId}…`,
				variant: "info",
			};
		}

		const child = spawn("entire", ["stream", "attach", `opencode:${sessionId}`], {
			cwd: directory,
			shell: false,
			stdio: ["ignore", "pipe", "pipe"],
		});
		const state: StreamState = { child, sessionId, link: null, stopped: false };
		streams.set(sessionId, state);

		let output = "";
		let settled = false;
		let resolveStart!: (res: { ok: true; link: string } | { ok: false; msg: string } | { timeout: true }) => void;
		const started = new Promise<{ ok: true; link: string } | { ok: false; msg: string } | { timeout: true }>((r) => {
			resolveStart = r;
		});

		const finishStart = (res: { ok: true; link: string } | { ok: false; msg: string } | { timeout: true }) => {
			if (settled) return;
			settled = true;
			clearTimeout(timer);
			resolveStart(res);
		};

		const timer = setTimeout(() => {
			finishStart({ timeout: true });
		}, START_TIMEOUT_MS);

		const onChunk = (chunk: Buffer | string) => {
			if (state.link) return;
			output = appendBounded(output, chunk.toString());
			const link = extractLink(output);
			if (link && streams.get(sessionId) === state && !state.stopped) {
				state.link = link;
				finishStart({ ok: true, link });
			}
		};
		child.stdout?.on("data", onChunk);
		child.stderr?.on("data", onChunk);

		child.on("error", (err: NodeJS.ErrnoException) => {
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
			if (!settled) {
				finishStart({
					ok: false,
					msg: state.stopped ? "Streaming cancelled." : formatAttachError(output, code),
				});
			} else if (!state.stopped && !state.link) {
				void toast(formatAttachError(output, code), "error");
			}
		});

		const res = await started;
		if ("timeout" in res) {
			return {
				message:
					"Still starting the stream in the background (starting with the conversation so far; built-in secret redaction, repo redaction settings are not applied yet). Run /entire stream status to check, or /entire stream off to stop.",
				variant: "info",
			};
		}
		if (res.ok) {
			return {
				message: `Streaming to Entire (starting with the conversation so far; built-in secret redaction, repo redaction settings are not applied yet): ${res.link}. Run /entire stream off to stop.`,
				variant: "success",
			};
		}
		return { message: res.msg, variant: "error" };
	};

	const handleCommand = async (sessionId: string, rawArgs: string): Promise<{ message: string; variant: ToastVariant }> => {
		const arg = rawArgs.trim().toLowerCase();
		if (arg === "stream off" || arg === "off") {
			if (!stopSession(sessionId)) {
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
				message: cur.link
					? `Streaming session ${cur.sessionId}: ${cur.link}`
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
			output.parts = [
				{
					type: "text",
					text: `Reply to the user with this exact message and nothing else (do not run any tools):\n\n${message}`,
				},
			];
		},

		event: async ({ event }: { event: { type?: string; properties?: { info?: { id?: string }; sessionID?: string } } }) => {
			if (event?.type === "session.deleted") {
				const sid = event.properties?.info?.id || event.properties?.sessionID;
				if (sid) stopSession(sid);
			} else if (event?.type === "server.instance.disposed") {
				stopAll();
			}
		},

		dispose: async () => {
			stopAll();
		},
	};
};

export default EntireStreamPlugin;
