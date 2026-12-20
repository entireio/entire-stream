// Optional OpenCode 1.x TUI module. Keep outside the auto-loaded server plugins directory.
import { randomBytes } from "node:crypto";
import type { TuiPluginModule } from "@opencode-ai/plugin/tui";
import EntireStreamPlugin from "./entire-stream.ts";

export default {
	id: "entire-console",
	async tui(api) {
		if (!api.command) throw new Error("Entire Console requires the OpenCode 1.x terminal command API");
		const { ui, state, lifecycle } = api;
		const directory = state.path.directory;
		const seen = new Map<string, number>();
		const submitting = new Set<string>();
		const current = () => {
			const route = api.route.current;
			return route.name === "session" && typeof route.params?.sessionID === "string" ? route.params.sessionID : undefined;
		};

		const hooks = await EntireStreamPlugin({
			directory,
			client: { tui: { showToast: async ({ body }) => ui.toast(body) } },
		}, {
			// Registration can retry for 15 seconds after locating the session.
			startTimeoutMs: 30_000,
			connectConsole(stream, ready, disconnect) {
				const { child, sessionId: id } = stream;
				const prior = seen.get(id) ?? 0;
				const open = () => !child.stdout?.readableEnded && !stream.failed && !stream.stopped && !lifecycle.signal.aborted && child.exitCode === null && !child.signalCode;
				const idle = () => open() && !submitting.has(id) && current() === id && state.path.directory === directory &&
					state.session.get(id)?.directory === directory && (state.session.status(id)?.type ?? "idle") === "idle";
				const send = (frame: object) => {
					if (open() && !child.stdin?.write(JSON.stringify(frame) + "\n")) disconnect();
				};
				let busy = false;
				let closeReview: (() => void) | undefined;
				let unsubscribe: (() => void) | undefined;
				let receiptTimer: ReturnType<typeof setTimeout> | undefined;
				function cleanup() {
					clearTimeout(receiptTimer);
					unsubscribe?.();
					unsubscribe = undefined;
					closeReview?.();
				}

				async function submit(seq: number, text: string, turn_id: string) {
					// OpenCode sorts user messages by their timestamp-prefixed ID.
					const messageID = "msg_" + (Date.now() * 4096).toString(16).slice(-12) + randomBytes(7).toString("hex");
					let accepted = false;
					function read() {
						if (accepted || !open()) return;
						accepted = true;
						clearTimeout(receiptTimer);
						send({ kind: "turn.start", turn_id });
						send({ kind: "prompt.read", seq, turn_id });
					}
					submitting.add(id);
					try {
						receiptTimer = setTimeout(() => {
							if (!accepted && open()) {
								ui.toast({ message: "No prompt receipt. Check OpenCode before retrying.", variant: "warning" });
								disconnect();
							}
						}, 30_000);
						unsubscribe = api.event.on("message.updated", ({ properties: { info } }) => {
							if (info.sessionID === id && info.role === "user" && info.id === messageID) read();
						});
						const { data } = await api.client.session.prompt({
							sessionID: id, directory, messageID, parts: [{ type: "text", text }],
						});
						const reply = data?.info;
						if (reply?.role !== "assistant" || reply.sessionID !== id || reply.parentID !== messageID) {
							throw new Error("Unconfirmed OpenCode response");
						}
						read();
						send({ kind: "turn.end", turn_id, reason: reply.error ? "failed" : "completed" });
					} catch {
						// A dropped response cannot prove that OpenCode rejected the request.
						if (open()) {
							ui.toast({ message: "Check the OpenCode transcript before retrying. Console disconnected.", variant: "warning" });
							disconnect();
						}
					} finally {
						submitting.delete(id);
						cleanup();
						busy = false;
					}
				}

				function receive(line: string) {
					if (!open()) return;
					const frame = JSON.parse(line);
					if (!stream.live) {
						if (frame.kind !== "ready" || frame.session_id !== id || !frame.host_id) {
							ui.toast({ message: "Console unavailable. Use /entire stream for watch-only access.", variant: "warning" });
							return disconnect();
						}
						stream.live = true;
						if (typeof frame.url === "string" && /^https?:\/\/[^\s\p{Cc}\p{Cf}]+$/u.test(frame.url)) stream.link = frame.url;
						send({ kind: "permission.mode", permission_mode: "default", bind_prompt_turns: true });
						return ready();
					}
					if (frame.kind === "cmd.finish") {
						stream.stopped = true;
						closeReview?.();
						child.stdin?.end();
						ui.toast({ message: "Console ended. OpenCode remains open.", variant: "info" });
						return;
					}
					if (frame.kind !== "cmd.prompt") return;
					const { seq, text, turn_id, expires_at_ms: expires } = frame;
					if (!Number.isSafeInteger(seq) || seq < 1) return disconnect();
					if (seq <= prior) return send({ kind: "prompt.forgotten", seq });
					if (seq <= (seen.get(id) ?? 0)) return;
					seen.set(id, seq);
					const refuse = () => send({ kind: "prompt.cancelled", seq, why: "refused" });
					if (busy || !idle() || ui.dialog.open || typeof text !== "string" || !text.trim() ||
						/^[!/]/.test(text.trimStart()) || /[\p{Cf}\p{Zl}\p{Zp}]/u.test(text) ||
						Buffer.byteLength(text) > 16384 || typeof turn_id !== "string" || !turn_id ||
						!Number.isSafeInteger(expires) || expires <= Date.now()) return refuse();

					busy = true;
					const timer = setTimeout(() => finish(false), expires - Date.now());
					function finish(allow: boolean, clear = true) {
						if (closeReview !== cancel) return;
						closeReview = undefined;
						clearTimeout(timer);
						if (clear) ui.dialog.clear();
						if (!allow || !idle() || Date.now() >= expires) {
							busy = false;
							return refuse();
						}
						void submit(seq, text, turn_id);
					}
					const cancel = () => finish(false);
					closeReview = cancel;
					ui.dialog.replace(() => ui.DialogConfirm({
						title: "Run this Entire web prompt in " + id + " with local tool permissions?",
						message: JSON.stringify(text),
						onConfirm: () => finish(true),
						onCancel: cancel,
					}), () => finish(false, false));
				}

				let pending = "";
				child.stdin?.on("error", disconnect);
				child.stdout?.on("error", disconnect);
				child.stdout?.setEncoding("utf8").on("data", (chunk: string) => {
					try {
						const lines = (pending + chunk).split("\n");
						pending = lines.pop()!;
						if (pending.length > 131072) return disconnect();
						for (const line of lines) receive(line);
					} catch {
						disconnect();
					}
				});
				child.stdout?.once("end", cleanup);
				child.once("close", cleanup);
			},
		});
		const unregister = api.command.register(() => [{
			title: "Toggle Entire Console for this session",
			value: "entire.console",
			slash: { name: "entire-console" },
			onSelect: async (dialog) => {
				dialog?.clear();
				const id = current();
				if (!id || state.session.get(id)?.directory !== directory) {
					return ui.toast({ message: "Open a session in this directory first.", variant: "warning" });
				}
				await hooks.toggleConsole?.(id);
			},
		}]);
		const deleted = api.event.on("session.deleted", (event) => void hooks.event({ event }));
		lifecycle.onDispose(async () => {
			unregister();
			deleted();
			await hooks.dispose();
		});
	},
} satisfies TuiPluginModule;
