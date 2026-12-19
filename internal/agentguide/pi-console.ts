// Embedded after pi-extension.ts so init-agents still installs one self-contained file.
type Delivery = {
	state: StreamState;
	seq: number;
	turnID: string;
	extensionInput?: boolean;
	timer?: ReturnType<typeof setTimeout>;
	held?: { turn: PiTurn; submit: () => void };
};
type PiTurn = {
	state: StreamState;
	id: string;
	owner: { kind: "local" } | { kind: "unconfirmed" | "web"; delivery: Delivery };
	interrupted: boolean;
};

function piConsole(
	pi: ExtensionAPI,
	current: () => StreamState | null,
	stop: (ctx: ExtensionContext) => Promise<boolean>,
) {
	// Async context proves a match for receipts. Its absence never authorizes
	// a tool while a web submission might still reach Pi.
	const origin = new AsyncLocalStorage<Delivery>();
	const unresolved = new Set<string>();
	let turn: PiTurn | undefined;
	let pending: Delivery | undefined;
	// A repeated poll or a reattach in the same session must never submit twice.
	const seen = new Map<string, number>();

	function attached(state: StreamState, ctx: ExtensionContext) {
		return current() === state && !state.stopped && state.sessionId === ctx.sessionManager.getSessionId();
	}

	function write(state: StreamState, frame: object) {
		if (current() !== state || state.stopped || !state.child.stdin?.writable) return;
		state.child.stdin.write(JSON.stringify(frame) + "\n");
	}

	function finish(d: Delivery) {
		if (pending !== d) return;
		clearTimeout(d.timer);
		delete d.timer;
		pending = undefined;
	}

	// SDK input source alone includes other extensions. Require our invocation too.
	pi.on("input", (event) => {
		const d = origin.getStore();
		if (d && d === pending) d.extensionInput = event.source === "extension";
	});

	pi.on("agent_start", (_event, ctx) => {
		const delivery = origin.getStore();
		const state = delivery?.state ?? current();
		if (!state?.console) return;
		turn = {
			state, id: delivery?.turnID ?? randomUUID(), interrupted: false,
			owner: delivery ? { kind: "unconfirmed", delivery } : { kind: "local" },
		};
		if (!state.live || !attached(state, ctx) || (delivery && delivery !== pending)) return;
		write(state, { kind: "turn.start", turn_id: turn.id });
	});

	pi.on("message_start", (event, ctx) => {
		const d = origin.getStore();
		if (!d || d !== pending || event.message.role !== "user" || !attached(d.state, ctx)) return;
		if (!d.extensionInput || turn?.owner.kind !== "unconfirmed" || turn.owner.delivery !== d) return;
		// Pi input handlers can transform or swallow text. Correlate by invocation,
		// never by comparing a local user's text to the prompt.
		turn.owner = { kind: "web", delivery: d };
		write(d.state, { kind: "prompt.read", seq: d.seq, turn_id: turn.id });
		finish(d);
	});

	pi.on("agent_end", (event, ctx) => {
		const ended = turn;
		turn = undefined;
		if (ended?.state.live && attached(ended.state, ctx)) {
			// A local abort can end before any response or during tool execution.
			// Only a completed response may release the held follow-up.
			const last = event.messages.at(-1);
			const reason = last?.role === "assistant" ? last.stopReason : undefined;
			const outcome =
				ended.interrupted || !reason || reason === "aborted" || reason === "toolUse"
					? "interrupted"
					: reason === "stop"
						? "completed"
						: "failed";
			write(ended.state, { kind: "turn.end", turn_id: ended.id, reason: outcome });
			if (pending?.held?.turn === ended) {
				// Pi clears its busy flag after agent_end returns.
				if (outcome === "completed") setImmediate(pending.held.submit);
				else cancel(pending);
			}
		}
	});

	async function checkTool(name: string, input: unknown, ctx: ExtensionContext) {
		const deny = { block: true, reason: "Web turn requires local approval." };
		const requestTurn = turn;
		const owner = requestTurn?.owner;
		if (owner?.kind === "unconfirmed") return deny;
		const delivery = owner?.kind === "web" ? owner.delivery : undefined;
		const source = origin.getStore();
		if (source && source !== delivery) return deny;
		if (!delivery && pending && !pending.held) return deny;
		const session = ctx.sessionManager.getSessionId();
		// After a timeout Pi can still resume an input hook. Require local
		// approval even without async context until this session is reloaded.
		if (!delivery && !unresolved.has(session)) return;
		function valid() {
			return ctx.sessionManager.getSessionId() === session && turn === requestTurn &&
				!requestTurn?.interrupted && (!delivery || attached(delivery.state, ctx));
		}
		try {
			if (!valid() || !ctx.hasUI || !ctx.ui?.select) return deny;
			const details = JSON.stringify(input);
			if (!details || details.length > 4096 || /[\p{Cf}\p{Cc}]/u.test(details)) return deny;
			const yes = "Allow once";
			const label = delivery ? "Web turn requests " : "Unverified source requests ";
			const answer = await ctx.ui.select(label + clean(name) + ": " + details, ["Deny", yes]);
			if (answer === yes && valid()) return;
		} catch {
			// A closed UI is not approval.
		}
		return deny;
	}

	function cancel(d: Delivery, why: "refused" | "stopped" = "refused") {
		finish(d);
		write(d.state, { kind: "prompt.cancelled", seq: d.seq, why });
	}

	function unconfirmed(d: Delivery) {
		unresolved.add(d.state.sessionId);
		finish(d);
	}

	function connect(state: StreamState, ctx: ExtensionContext, ready: () => void) {
		const { child, sessionId } = state;
		const prior = seen.get(sessionId) ?? 0;
		const disconnect = () => {
			if (current() === state) void stop(ctx);
		};
		child.stdin?.on("error", disconnect);
		child.stdout?.on("error", disconnect);
		child.once("close", () => {
			if (pending?.state === state) {
				if (pending.held) finish(pending);
				else unconfirmed(pending);
			}
			if (turn?.state === state && turn.owner.kind === "local") turn = undefined;
		});

		function interruptTurn(target: unknown) {
			if (turn?.state !== state || turn.owner.kind !== "web" || target !== turn.id || turn.interrupted || ctx.isIdle()) return;
			turn.interrupted = true;
			ctx.abort();
		}

		function receive(line: string) {
			if (state.stopped) return;
			if (!attached(state, ctx)) return disconnect();
			let frame;
			try {
				frame = JSON.parse(line);
			} catch {
				return disconnect();
			}
			if (!frame || typeof frame !== "object") return disconnect();
			if (!state.live) {
				if (frame.kind === "console.unavailable") {
					ctx.ui.notify(
						"Console is unavailable on this server. Use /entire stream for watch-only streaming.",
						"warning",
					);
					return disconnect();
				}
				if (frame.kind !== "ready" || frame.session_id !== sessionId || !frame.host_id) return disconnect();
				state.live = true;
				if (typeof frame.url === "string" && /^https?:\/\/[^\s\p{Cc}\p{Cf}]+$/u.test(frame.url)) state.link = frame.url;
				ctx.ui.setStatus(STATUS_KEY, "● console");
				write(state, { kind: "permission.mode", permission_mode: "default", bind_prompt_turns: true });
				// A turn can start locally after consent but before registration.
				if (turn?.state === state) write(state, { kind: "turn.start", turn_id: turn.id });
				ready();
				return;
			}
			if (frame.kind === "cmd.finish" || frame.kind === "cmd.end") {
				// The bridge owns flushing the transcript on End. Leave Pi open.
				state.stopped = true;
				if (pending?.state === state && pending.held) finish(pending);
				if (frame.kind === "cmd.finish") interruptTurn(frame.turn_id);
				ctx.ui.notify("Console ended. Pi is still running locally.", "info");
				child.stdin?.end();
				return;
			}
			if (frame.kind === "cmd.withdraw") {
				if (
					pending?.state === state && pending.held &&
					pending.seq === frame.seq &&
					Number.isSafeInteger(frame.expires_at_ms) &&
					frame.expires_at_ms > Date.now()
				) {
					cancel(pending, "stopped");
				}
				return;
			}
			if (frame.kind === "cmd.stop") {
				interruptTurn(frame.turn_id);
				return;
			}
			if (frame.kind !== "cmd.prompt") return;
			const { seq, text, expires_at_ms: expires } = frame;
			if (!Number.isSafeInteger(seq) || seq < 1) return disconnect();
			// A new bridge cannot resolve a previous connection's receipt.
			// Release its Stop correlation without claiming success or failure.
			if (seq <= prior) return write(state, { kind: "prompt.forgotten", seq });
			if (seq <= (seen.get(sessionId) ?? 0)) return;
			seen.set(sessionId, seq);
			const d: Delivery = { state, seq, turnID: frame.turn_id };
			if (
				!Number.isSafeInteger(expires) ||
				expires <= Date.now() ||
				typeof text !== "string" ||
				!text.trim() ||
				text.trimStart().startsWith("!") ||
				Buffer.byteLength(text) > 16384
			)
				return cancel(d);
			if (text.trim().toLowerCase() === "/model") {
				// Pi's setModel persists a default. The web can only inspect it.
				const model = ctx.model?.id;
				const result = model && /^[a-z0-9][a-z0-9._:-]{0,127}$/i.test(model)
					? { kind: "model", model }
					: { kind: "unavailable" };
				write(state, { kind: "prompt.sent", seq });
				write(state, { kind: "prompt.read", seq, command_result: result });
				return;
			}
			// Older bridges cannot bind a receipt to a particular prompt.
			if (typeof d.turnID !== "string" || !/^[0-9A-HJKMNP-TV-Z]{26}$/.test(d.turnID)) return cancel(d);
			if (text.trimStart().startsWith("/") || pending || ctx.hasPendingMessages()) return cancel(d);
			if (turn && (turn.state !== state || turn.interrupted)) return cancel(d);

			// One deadline spans both waiting for the current turn and entering Pi.
			pending = d;
			d.timer = setTimeout(() => {
				if (pending !== d) return;
				if (d.held) return cancel(d);
				unconfirmed(d);
				if (attached(state, ctx)) {
					ctx.ui.notify("Console delivery unconfirmed. Check the transcript before retrying.", "warning");
					disconnect();
				}
			}, Math.min(expires - Date.now(), 30000));

			function submit() {
				// A withdrawal or disconnect can win between agent_end and setImmediate.
				if (pending !== d) return;
				delete d.held;
				if (!attached(state, ctx)) return finish(d);
				if (expires <= Date.now() || turn || !ctx.isIdle() || ctx.hasPendingMessages()) return cancel(d);
				try {
					origin.run(d, () => pi.sendUserMessage(text));
				} catch {
					cancel(d);
				}
			}
			if (turn) d.held = { turn, submit };
			else submit();
		}
		let buffer = "";
		child.stdout?.setEncoding("utf8");
		child.stdout?.on("data", (chunk: string) => {
			buffer += chunk;
			let end: number;
			while ((end = buffer.indexOf("\n")) >= 0) {
				if (end > 128 * 1024) return disconnect();
				const line = buffer.slice(0, end);
				buffer = buffer.slice(end + 1);
				receive(line);
			}
			if (buffer.length > 128 * 1024) disconnect();
		});
	}
	return { connect, checkTool };
}
