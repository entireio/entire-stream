// Embedded after pi-extension.ts so init-agents still installs one self-contained file.
type Delivery = { state: StreamState; seq: number };
type PiTurn = {
	state: StreamState;
	id: string;
	delivery?: Delivery;
	confirmed: boolean;
	interrupted: boolean;
	after?: (success: boolean) => void;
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
	let timeout: ReturnType<typeof setTimeout> | undefined;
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
		clearTimeout(timeout);
		pending = undefined;
	}

	pi.on("agent_start", (_event, ctx) => {
		const delivery = origin.getStore();
		const state = delivery?.state ?? current();
		if (!state?.console) return;
		turn = { state, id: randomUUID(), delivery, confirmed: false, interrupted: false };
		if (!state.live || !attached(state, ctx) || (delivery && delivery !== pending)) return;
		write(state, { kind: "turn.start", turn_id: turn.id });
	});

	pi.on("message_start", (event, ctx) => {
		const d = origin.getStore();
		if (!d || d !== pending || event.message.role !== "user" || !attached(d.state, ctx)) return;
		if (!turn || turn.delivery !== d) return;
		// Pi input handlers can transform or swallow text. Correlate by invocation,
		// never by comparing a local user's text to the prompt.
		turn.confirmed = true;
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
			ended.after?.(outcome === "completed");
		}
	});

	async function checkTool(name: string, input: unknown, ctx: ExtensionContext) {
		const deny = { block: true, reason: "Web turn requires local approval." };
		const requestTurn = turn;
		const delivery = requestTurn?.delivery;
		const source = origin.getStore();
		if (source && source !== delivery) return deny;
		if (!delivery && pending) return deny;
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
			const answer = await ctx.ui.select("Web turn requests " + clean(name) + ": " + details, ["Deny", yes]);
			if (answer === yes && valid()) return;
		} catch {
			// A closed UI is not approval.
		}
		return deny;
	}

	function unconfirmed(d: Delivery) {
		unresolved.add(d.state.sessionId);
		finish(d);
	}

	function connect(state: StreamState, ctx: ExtensionContext, ready: () => void) {
		const { child, sessionId } = state;
		const prior = seen.get(sessionId) ?? 0;
		let waiting: { seq: number; timer: ReturnType<typeof setTimeout> } | undefined;
		function release() {
			clearTimeout(waiting?.timer);
			waiting = undefined;
		}
		const disconnect = () => {
			if (current() === state) void stop(ctx);
		};
		child.stdin?.on("error", disconnect);
		child.stdout?.on("error", disconnect);
		child.once("close", () => {
			release();
			if (pending?.state === state) unconfirmed(pending);
			if (turn?.state === state && !turn.delivery) turn = undefined;
		});

		function interruptTurn(target: unknown) {
			if (turn?.state !== state || !turn.confirmed || target !== turn.id || turn.interrupted || ctx.isIdle()) return;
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
				write(state, { kind: "permission.mode", permission_mode: "default" });
				// A turn can start locally after consent but before registration.
				if (turn?.state === state) write(state, { kind: "turn.start", turn_id: turn.id });
				ready();
				return;
			}
			if (frame.kind === "cmd.finish" || frame.kind === "cmd.end") {
				// The bridge owns flushing the transcript on End. Leave Pi open.
				state.stopped = true;
				release();
				if (frame.kind === "cmd.finish") interruptTurn(frame.turn_id);
				ctx.ui.notify("Console ended. Pi is still running locally.", "info");
				child.stdin?.end();
				return;
			}
			if (frame.kind === "cmd.withdraw") {
				if (
					waiting &&
					waiting.seq === frame.seq &&
					Number.isSafeInteger(frame.expires_at_ms) &&
					frame.expires_at_ms > Date.now()
				) {
					release();
					write(state, { kind: "prompt.cancelled", seq: frame.seq, why: "stopped" });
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
			const cancel = () => write(state, { kind: "prompt.cancelled", seq, why: "refused" });
			if (
				!Number.isSafeInteger(expires) ||
				expires <= Date.now() ||
				typeof text !== "string" ||
				!text.trim() ||
				text.trimStart().startsWith("!") ||
				Buffer.byteLength(text) > 16384
			)
				return cancel();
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
			if (text.trimStart().startsWith("/") || pending || waiting || ctx.hasPendingMessages()) return cancel();

			// Hold one follow-up outside Pi so Stop and disconnect can still withdraw it.
			if (turn && turn.state === state && !turn.interrupted) {
				waiting = {
					seq,
					timer: setTimeout(
						() => {
							release();
							cancel();
						},
						Math.min(30000, expires - Date.now()),
					),
				};
				turn.after = (success) => {
					if (waiting?.seq !== seq) return;
					if (!success) {
						release();
						cancel();
						return;
					}
					// Pi clears its busy flag after the agent_end handlers return.
					setImmediate(() => {
						if (waiting?.seq !== seq) return;
						release();
						if (attached(state, ctx)) submit(seq, text, expires);
					});
				};
				return;
			}
			submit(seq, text, expires);
		}

		function submit(seq: number, text: string, expires: number) {
			const cancel = () => write(state, { kind: "prompt.cancelled", seq, why: "refused" });
			if (expires <= Date.now() || pending || turn || !ctx.isIdle() || ctx.hasPendingMessages()) return cancel();
			const d = { state, seq };
			pending = d;
			timeout = setTimeout(
				() => {
					if (pending !== d) return;
					unconfirmed(d);
					if (attached(state, ctx)) {
						ctx.ui.notify("Console delivery unconfirmed. Check the transcript before retrying.", "warning");
						disconnect();
					}
				},
				Math.min(expires - Date.now(), 30000),
			);
			try {
				origin.run(d, () => pi.sendUserMessage(text));
			} catch {
				finish(d);
				cancel();
			}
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
