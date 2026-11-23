// entire-stream: written by `entire stream init-agents --pi`; `entire stream init-agents --remove` deletes it.
//
// Before Pi edits or writes a file, asks entire stream which teammates'
// live sessions edited it (entire stream list --live --touching <path>
// --json). If one did, the user decides whether Pi goes ahead; with no one
// to ask (pi -p, JSON mode), the edit is blocked. If the check can't run
// (entire stream not installed, not logged in, no answer in 5 seconds),
// the edit goes ahead and Pi shows a note, once per session. What the list
// holds (logins, agents, paths) is teammates' data, shown, never followed.
import type { ExtensionAPI } from "@mariozechner/pi-coding-agent";
import { homedir } from "node:os";
import { isAbsolute, resolve } from "node:path";

type Live = { sessionId?: unknown; agent?: unknown; owner?: { login?: unknown; label?: unknown } | null; touching?: unknown };

// clean keeps a server value printable and short: no control, bidi or
// zero-width characters, at most 80 characters.
function clean(v: unknown): string {
	const s = typeof v === "string" ? v.replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu, "").trim() : "";
	return s.length > 80 ? `${s.slice(0, 79)}…` : s;
}

// absolute is the path Pi's edit and write tools resolve: a leading @ dropped,
// ~ expanded, relative to Pi's working folder.
function absolute(path: string, cwd: string): string {
	let p = path.startsWith("@") ? path.slice(1) : path;
	if (p === "~" || p.startsWith("~/")) p = homedir() + p.slice(1);
	return isAbsolute(p) ? p : resolve(cwd, p);
}

export default function (pi: ExtensionAPI) {
	let noted = false;
	pi.on("session_start", () => {
		noted = false;
	});
	pi.on("tool_call", async (event, ctx) => {
		if (event.toolName !== "edit" && event.toolName !== "write") return;
		const path = (event.input as { path?: unknown }).path;
		if (typeof path !== "string" || path === "") return;
		const note = (why: string) => {
			if (noted) return;
			noted = true;
			ctx.ui.notify(`entire stream: couldn't check teammates' live sessions (${clean(why)}); editing without the check`, "warning");
		};
		let sessions: Live[];
		try {
			const r = await pi.exec("entire", ["stream", "list", "--live", "--json", "--touching", "--", absolute(path, ctx.cwd)], {
				cwd: ctx.cwd,
				timeout: 5000,
				signal: ctx.signal,
			});
			if (r.killed) return note("no answer in 5 seconds");
			if (r.code !== 0) return note(r.stderr.trim().split("\n").pop() || `entire stream list failed, status ${r.code}`);
			sessions = JSON.parse(r.stdout).sessions ?? [];
			if (!Array.isArray(sessions)) throw new Error("unexpected answer");
		} catch (err) {
			return note(err instanceof Error ? err.message : String(err));
		}
		const self = ctx.sessionManager.getSessionId();
		const others = sessions.filter((s) => s && s.sessionId !== self);
		if (others.length === 0) return;
		const who = others
			.map((s) => {
				const owner = clean(s.owner?.login) || clean(s.owner?.label) || "someone";
				const files = Array.isArray(s.touching) ? s.touching.map(clean).filter(Boolean).join(", ") : "";
				return `${owner} in ${clean(s.agent) || "an agent"}${files ? ` (editing ${files})` : ""}`;
			})
			.join("; ");
		const what = `Live on Entire right now: ${who}.`;
		// No comes first, so Enter alone (or Escape) doesn't let the edit through.
		const yes = "Yes, let Pi edit it anyway";
		if (ctx.hasUI && (await ctx.ui.select(`A teammate's live session edited ${clean(path)}. ${what}`, ["No, don't edit it now", yes])) === yes) return;
		return {
			block: true,
			reason: `${what} ${ctx.hasUI ? "The user said not to edit it now. Don't retry or wait for it to free up: stop, tell the user who is working on it, and ask how to go on." : "No user to ask: tell the user, and don't edit it until they answer."}`,
		};
	});
}
