// entire-stream: written by `entire stream init-agents --opencode`; `entire stream init-agents --remove` deletes it.
//
// Before OpenCode edits a file (its edit, write, multiedit, patch and
// apply_patch tools) or runs a shell command (bash in OpenCode 1, shell in
// 2), runs `entire stream check-edit --agent opencode` with the files, or
// the command (entire stream reads which files it writes, best effort), on
// its standard input. When a teammate's live session edited
// one, entire stream pauses the first try in this session: the plugin
// throws its reason, so OpenCode doesn't run the tool and the model is
// told to stop and tell the user; the next try goes through. If the check
// can't run (entire stream not installed, not logged in, no answer in 9
// seconds: check-edit's own 5 and entire's start), the edit goes ahead. OpenCode waits on a plugin without a
// limit and a throw blocks the edit, so this plugin keeps its own time
// limit, catches everything, and throws only to pause.
//
// One file for OpenCode 1 (server: its tool.execute.before hook) and 2
// (setup: ctx.tool.hook("execute.before")); OpenCode 1 also calls setup,
// whose hook doesn't fire there.
import { spawn } from "node:child_process";
import { resolve as resolvePath } from "node:path";

const EDIT_TOOLS = new Set(["edit", "write", "multiedit", "patch", "apply_patch"]);
const SHELL_TOOLS = new Set(["bash", "shell"]);
// Above check-edit's own 5 s (and entire's start): a pause it remembers is
// one this plugin waits for.
const LIMIT_MS = 9000;
const MAX_ANSWER = 1 << 20;

/**
 * request is what check-edit reads for a tool call: the session's folder,
 * its ID, the tool and its files (OpenCode 1's filePath, 2's path), patch
 * or shell command; null for a tool that edits no file.
 * @param {unknown} tool
 * @param {unknown} args
 * @param {unknown} sessionID
 * @param {string} cwd
 * @param {unknown} callID
 * @returns {{cwd: string, session_id: string, tool: string, tool_use_id: string, paths: string[], patchText?: string, command?: string, hook_event_name?: string} | null}
 */
function request(tool, args, sessionID, cwd, callID) {
	if (typeof tool !== "string" || !args || typeof args !== "object") return null;
	const a = /** @type {Record<string, unknown>} */ (args);
	const session_id = typeof sessionID === "string" ? sessionID : "";
	const tool_use_id = typeof callID === "string" ? callID : "";
	if (SHELL_TOOLS.has(tool)) {
		if (typeof a.command !== "string" || a.command === "") return null;
		// The command runs in workdir (OpenCode 1's and 2's bash and shell
		// tools), relative to the session's folder.
		const dir = typeof a.workdir === "string" && a.workdir !== "" ? resolvePath(cwd, a.workdir) : cwd;
		return { cwd: dir, session_id, tool, tool_use_id, paths: [], command: a.command };
	}
	if (!EDIT_TOOLS.has(tool)) return null;
	/** @type {string[]} */
	const paths = [];
	for (const p of [a.filePath, a.path]) if (typeof p === "string" && p !== "") paths.push(p);
	if (Array.isArray(a.edits)) {
		for (const e of a.edits) if (e && typeof e === "object" && typeof e.filePath === "string") paths.push(e.filePath);
	}
	const patchText = typeof a.patchText === "string" ? a.patchText : undefined;
	if (paths.length === 0 && !patchText) return null;
	return { cwd, session_id, tool, tool_use_id, paths, patchText };
}

/**
 * pauseReason runs check-edit on req: its reason when it pauses the edit,
 * else null (no pause, or the check couldn't run).
 * @param {NonNullable<ReturnType<typeof request>>} req
 * @returns {Promise<string | null>}
 */
async function pauseReason(req) {
	const a = await checkEdit(req);
	const d = a && a.hookSpecificOutput;
	return d && d.permissionDecision === "deny" && typeof d.permissionDecisionReason === "string" ? d.permissionDecisionReason : null;
}

/**
 * afterWarning runs check-edit after a shell command: its warning when the
 * command changed a file another live session edited, else null.
 * @param {NonNullable<ReturnType<typeof request>>} req
 * @returns {Promise<string | null>}
 */
async function afterWarning(req) {
	const a = await checkEdit({ ...req, hook_event_name: "PostToolUse" });
	const d = a && a.hookSpecificOutput;
	return d && typeof d.additionalContext === "string" && d.additionalContext !== "" ? d.additionalContext : null;
}

/**
 * checkEdit runs entire stream check-edit on req: its JSON answer, or null
 * (none, or it couldn't run).
 * @param {{cwd: string, hook_event_name?: string}} req
 * @returns {Promise<any>}
 */
function checkEdit(req) {
	return new Promise((resolve) => {
		let out = "";
		let done = false;
		/** @param {any} v */
		const finish = (v) => {
			if (done) return;
			done = true;
			clearTimeout(timer);
			resolve(v);
		};
		/** @type {import("node:child_process").ChildProcess} */
		let child;
		// On POSIX the check runs in a process group of its own, so the time
		// limit ends it whole: entire runs entire-stream as its child.
		const group = process.platform !== "win32";
		try {
			child = spawn("entire", ["stream", "check-edit", "--agent", "opencode"], { cwd: req.cwd, stdio: ["pipe", "pipe", "ignore"], detached: group });
		} catch {
			resolve(null);
			return;
		}
		const timer = setTimeout(() => {
			try {
				if (group && child.pid) process.kill(-child.pid, "SIGKILL");
				else child.kill();
			} catch {
				try {
					child.kill();
				} catch {}
			}
			finish(null);
		}, LIMIT_MS);
		child.on("error", () => finish(null));
		child.stdout?.on("data", (d) => {
			out += d;
			if (out.length > MAX_ANSWER) finish(null);
		});
		child.on("close", (code) => {
			if (code !== 0) return finish(null);
			try {
				finish(JSON.parse(out || "null"));
			} catch {
				finish(null);
			}
		});
		child.stdin?.on("error", () => {});
		child.stdin?.end(JSON.stringify(req));
	});
}

/** @type {Map<string, Promise<{root: string, ok: boolean}>>} */
const roots = new Map();
// A root lookup's own limit, on top of check-edit's (LIMIT_MS): together
// within OpenCode's patience for a tool call.
const ROOT_LIMIT_MS = 1500;
const MAX_ROOT_DEPTH = 8;

/**
 * rootSession is the session a subagent's (child) session belongs to: the
 * top of its parentID chain, as OpenCode's client reads it (the plugin
 * input's client: client.session.get), so a subagent's edit is checked as
 * its parent session's (the one that streams) and remembered with it. With
 * no client it is sessionID as it is; when a lookup fails partway, the
 * furthest ancestor it reached, that time.
 * Only an answer the client gave (a root, or no parent) is kept, for the
 * plugin's life; a failed or late lookup is tried again at the next call.
 * @param {any} client
 * @param {unknown} sessionID
 * @returns {Promise<unknown>}
 */
async function rootSession(client, sessionID) {
	if (!client || typeof sessionID !== "string" || sessionID === "") return sessionID;
	let p = roots.get(sessionID);
	if (!p) {
		p = climb(client, sessionID);
		roots.set(sessionID, p);
	}
	const r = await p;
	if (!r.ok) roots.delete(sessionID);
	return r.root;
}

/**
 * climb follows id's parents to the top: ok when every step was answered.
 * @param {any} client
 * @param {string} id
 * @returns {Promise<{root: string, ok: boolean}>}
 */
async function climb(client, id) {
	const deadline = Date.now() + ROOT_LIMIT_MS;
	let cur = id;
	for (let i = 0; i < MAX_ROOT_DEPTH; i++) {
		const step = await parentOf(client, cur, deadline);
		if (!step.ok) return { root: cur, ok: false }; // the furthest ancestor reached
		if (!step.parent || step.parent === cur) return { root: cur, ok: true };
		cur = step.parent;
	}
	return { root: cur, ok: true };
}

/**
 * parentOf is session id's parentID (null: it has none), ok when the
 * client answered. OpenCode's SDK takes {path: {id}} (1.x) or {sessionID}
 * (later).
 * @param {any} client
 * @param {string} id
 * @param {number} deadline
 * @returns {Promise<{parent: string | null, ok: boolean}>}
 */
async function parentOf(client, id, deadline) {
	const session = client && client.session;
	if (!session || typeof session.get !== "function") return { parent: null, ok: false };
	for (const args of [{ path: { id } }, { sessionID: id }]) {
		if (Date.now() >= deadline) break;
		try {
			const r = await withLimit(session.get(args), deadline - Date.now());
			const s = r && typeof r === "object" && "data" in r ? r.data : r;
			if (s && typeof s === "object" && s.id === id) return { parent: typeof s.parentID === "string" && s.parentID !== "" ? s.parentID : null, ok: true };
		} catch {}
	}
	return { parent: null, ok: false };
}

/**
 * parents is the session of the agent that started OpenCode, from the
 * variables Codex and Claude Code set for what they start (OpenCode passes
 * its environment to plugins), so OpenCode isn't paused about it.
 */
function parents() {
	/** @type {Record<string, string>} */
	const c = {};
	const codex = process.env.CODEX_THREAD_ID || process.env.CODEX_SESSION_ID;
	if (codex) c.parent_codex = codex;
	if (process.env.CLAUDE_CODE_SESSION_ID) c.parent_claude = process.env.CLAUDE_CODE_SESSION_ID;
	return c;
}

/**
 * asSession is root when it is a session ID, else fallback.
 * @param {unknown} root
 * @param {string} fallback
 */
function asSession(root, fallback) {
	return typeof root === "string" && root !== "" ? root : fallback;
}

/**
 * withLimit is p, or a rejection after ms.
 * @param {Promise<any>} p
 * @param {number} ms
 */
function withLimit(p, ms) {
	return new Promise((resolve, reject) => {
		const t = setTimeout(() => reject(new Error("time")), Math.max(0, ms));
		Promise.resolve(p).then(
			(v) => {
				clearTimeout(t);
				resolve(v);
			},
			(e) => {
				clearTimeout(t);
				reject(e);
			},
		);
	});
}

/**
 * guard throws to pause the edit; anything else, it lets go ahead.
 * @param {unknown} tool
 * @param {unknown} args
 * @param {unknown} sessionID
 * @param {string} cwd
 * @param {unknown} callID
 */
async function guard(tool, args, sessionID, cwd, callID, client) {
	let reason = null;
	try {
		const req = request(tool, args, sessionID, cwd, callID);
		// Only for a tool that is checked: the root's lookup, then the check.
		if (req) reason = await pauseReason({ ...req, ...parents(), session_id: asSession(await rootSession(client, sessionID), req.session_id) });
	} catch {
		reason = null;
	}
	if (reason) throw new Error(reason);
}

/**
 * warnAfter is the warning to add to a shell command's output when it
 * changed a file another live session edited, else null. It never throws.
 * @param {unknown} tool
 * @param {unknown} args
 * @param {unknown} sessionID
 * @param {string} cwd
 * @param {unknown} callID
 * @returns {Promise<string | null>}
 */
async function warnAfter(tool, args, sessionID, cwd, callID, client) {
	try {
		if (typeof tool !== "string" || !SHELL_TOOLS.has(tool)) return null;
		const req = request(tool, args, sessionID, cwd, callID);
		return req ? await afterWarning({ ...req, ...parents(), session_id: asSession(await rootSession(client, sessionID), req.session_id) }) : null;
	} catch {
		return null;
	}
}

/** @param {unknown} dir */
function folderOr(dir) {
	return typeof dir === "string" && dir !== "" ? dir : process.cwd();
}

export default {
	id: "entire-stream",
	/**
	 * OpenCode 1. (The types are @opencode-ai/plugin's, for checking only.)
	 * @param {import("@opencode-ai/plugin").PluginInput} input
	 * @returns {Promise<import("@opencode-ai/plugin").Hooks>}
	 */
	async server(input) {
		const cwd = folderOr(input && input.directory);
		const client = input && input.client;
		return {
			"tool.execute.before": async (i, o) => guard(i && i.tool, o && o.args, i && i.sessionID, cwd, i && i.callID, client),
			// After a shell command: its output gets the warning (the model reads it).
			"tool.execute.after": async (i, o) => {
				try {
					const w = await warnAfter(i && i.tool, (i && i.args) || {}, i && i.sessionID, cwd, i && i.callID, client);
					if (w && o && typeof o.output === "string") o.output += "\n\n" + w;
				} catch {}
			},
		};
	},
	/** OpenCode 2. @param {any} ctx */
	async setup(ctx) {
		try {
			const cwd = folderOr(ctx && ctx.location && ctx.location.directory);
			// OpenCode 2's context: its client, when it gives one (else a
			// subagent's session is checked under its own ID).
			const client = ctx && ctx.client;
			if (ctx && ctx.tool && typeof ctx.tool.hook === "function") {
				await ctx.tool.hook("execute.before", async (/** @type {any} */ e) => guard(e && e.tool, e && e.input, e && e.sessionID, cwd, e && e.id, client));
				// After a shell command: its result gets the warning (the model reads it).
				await ctx.tool.hook("execute.after", async (/** @type {any} */ e) => {
					try {
						if (!e || e.status !== "completed" || !e.result) return;
						const w = await warnAfter(e.tool, e.input, e.sessionID, cwd, e.id, client);
						if (!w) return;
						const r = e.result;
						if (typeof r.content === "string") r.content += "\n\n" + w;
						else if (Array.isArray(r.content) && r.content.length > 0) r.content = [...r.content, { type: "text", text: w }];
						else r.output = (typeof r.output === "string" ? r.output + "\n\n" : "") + w;
					} catch {}
				});
			}
		} catch {
			// No check, rather than a plugin that fails to load.
		}
	},
};
