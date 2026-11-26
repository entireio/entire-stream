package agentguide

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

// The hook files init-agents --claude and --codex add check-edit's hook to,
// relative to the repository's root: project files, shared with the team
// when committed, never the user's own settings.
const (
	ClaudeSettingsFile = ".claude/settings.json"
	CodexHooksFile     = ".codex/hooks.json"
)

// The hook events check-edit runs at: before an edit (all three agents)
// and, for Claude Code, after one ran.
const (
	PreToolUse  = "PreToolUse"
	PostToolUse = "PostToolUse"
)

// CheckEditCommand is the command the hooks run, for an agent: check-edit,
// silent when it can't run. Claude Code and Codex run a hook's command
// through a shell (sh -c; Claude Code on Windows through Git Bash), and
// show a notice for every hook that fails: a teammate who shares the
// committed hook but has no entire, no stream plugin, or one without
// check-edit would see one at every edit. Its error output is dropped and
// its failure made a success; a pause is check-edit's output on success,
// so it is kept. Both forms are POSIX shell: Claude Code runs a hook's
// command with /bin/sh (Git Bash on Windows), so its ${VAR:-} expands;
// Codex runs it with the user's $SHELL -lc (cmd.exe /C on Windows), which
// may be fish, where an unknown command (no entire) is an error || true
// doesn't catch, so Codex's command runs its own sh -c. Claude Code's also
// gives check-edit how Claude Code runs
// (--entrypoint, from CLAUDE_CODE_ENTRYPOINT, expanded by the hook's
// shell): entire runs its plugins with a filtered environment (only OS
// basics and ENTIRE_*, LC_*, XDG_*), so the variable itself never reaches
// check-edit. Codex's must stay the same from one release to the next:
// Codex trusts a hook by its command, and a changed one needs the user's
// review again.
//
// Claude Code's also passes, the same way, the Codex session that started
// it, if one did (CODEX_THREAD_ID, which Codex sets for the commands it
// runs: a claude -p worker of Codex's), so check-edit doesn't pause it
// about that session. Codex's passes none: its hooks run in its shared
// app-server daemon, whose environment is its starter's, not the session's
// (a CLAUDE_CODE_SESSION_ID there would make every session the daemon
// serves take that Claude Code session for its parent).
func CheckEditCommand(agent string) string {
	if agent == Claude {
		return `entire stream check-edit --agent claude --entrypoint "${CLAUDE_CODE_ENTRYPOINT:-}" --parent-codex "${CODEX_THREAD_ID:-}" 2>/dev/null || true`
	}
	return "sh -c 'entire stream check-edit --agent " + agent + " 2>/dev/null || true'"
}

// CheckEditCommandWindows is the command Codex runs on Windows
// (hooks.json's commandWindows, which Codex 0.172 reads beside command for
// a hook handler), where it hands the line to a Windows shell: the plain
// call, with nothing a shell reads (no quotes, redirections or ||), so
// cmd.exe and PowerShell run it alike. check-edit itself prints nothing
// but an answer and exits 0; a Windows teammate without entire, or
// without the stream plugin, sees Codex's notice of a failed hook (the
// edit still goes ahead). "" for an agent without a Windows form.
func CheckEditCommandWindows(agent string) string {
	if agent != Codex {
		return ""
	}
	return checkEditPrefix + " --agent " + agent
}

// checkEditPrefix is in every command of check-edit's hooks (ourCommand
// tells which are init-agents').
const checkEditPrefix = "entire stream check-edit"

// CheckEditBudget bounds a whole check-edit run: past it, the edit goes
// ahead. The agents' limits on the hook (hookTimeout, the OpenCode
// plugin's LIMIT_MS) leave room above it for entire's start and the
// answer, so a pause check-edit remembers (EditPauseOnce) is never cut off
// before it is shown.
const CheckEditBudget = 5 * time.Second

// hookTimeout is the agents' own limit on the hook, in seconds: a backstop
// to CheckEditBudget.
const hookTimeout = 10

// commandHook is the type of a hook that runs a command.
const commandHook = "command"

// hookFile is a JSON file of hooks (Claude Code's settings, Codex's
// hooks.json: the same shape) and the events init-agents adds its group
// to.
type hookFile struct {
	path    string
	agent   string
	matcher string // the edit tools
	events  []string
}

// The matchers take Claude Code's Bash and Codex's shell too: their
// commands' file writes are checked best effort (ScanShell); a command
// that writes no file it can tell is let through without a lookup.
var (
	// Claude Code asks before an edit and is told after one ran (check-edit
	// remembers then that the user let it go ahead).
	claudeHooks = hookFile{ClaudeSettingsFile, Claude, "Edit|Write|MultiEdit|NotebookEdit|Bash", []string{PreToolUse, PostToolUse}}
	// Codex's apply_patch tool also answers to Edit and Write in matchers;
	// its shell tool to Bash. After a tool ran, only a shell command's
	// changes are checked (ShellAfter).
	codexHooks = hookFile{CodexHooksFile, Codex, "apply_patch|Edit|Write|Bash", []string{PreToolUse, PostToolUse}}
)

// hookGroup is a hook event's group: a matcher and its hooks (its keys in
// the order the agents' docs write them).
type hookGroup struct {
	Matcher string      `json:"matcher"`
	Hooks   []hookEntry `json:"hooks"`
}

type hookEntry struct {
	Type    string `json:"type"`
	Command string `json:"command"`
	// CommandWindows is Codex's command on Windows (none for Claude Code).
	CommandWindows string `json:"commandWindows,omitempty"`
	Timeout        int    `json:"timeout,omitempty"`
}

// group is init-agents' group for h.
func (h hookFile) group() hookGroup {
	return hookGroup{h.matcher, []hookEntry{{commandHook, CheckEditCommand(h.agent), CheckEditCommandWindows(h.agent), hookTimeout}}}
}

// ours reports whether a group is init-agents': one hook, running one of
// the commands init-agents writes or has written (ourCommand). A group that
// runs check-edit beside the user's own hooks, or a command of the user's
// that runs it (a wrapper), is the user's.
func ours(raw json.RawMessage) bool {
	var g hookGroup
	if json.Unmarshal(raw, &g) != nil || len(g.Hooks) != 1 {
		return false
	}
	h := g.Hooks[0]
	return h.Type == commandHook && ourCommand(h.Command) && (h.CommandWindows == "" || ourCommand(h.CommandWindows))
}

// ourCommand reports whether cmd is a command init-agents writes for an
// agent's hook: CheckEditCommand, or the plain call (Codex's
// commandWindows).
func ourCommand(cmd string) bool {
	cmd = strings.TrimSpace(cmd)
	for _, a := range HookAgents {
		if cmd == CheckEditCommand(a) || cmd == checkEditPrefix+" --agent "+a {
			return true
		}
	}
	return false
}

// describe names a user's group for a note: its matcher and commands.
func describe(raw json.RawMessage) string {
	var g hookGroup
	if json.Unmarshal(raw, &g) != nil {
		return "a group"
	}
	var cmds []string
	for _, h := range g.Hooks {
		cmds = append(cmds, h.Command)
	}
	return fmt.Sprintf("matcher %q: %s", g.Matcher, strings.Join(cmds, ", "))
}

// member is one key of a JSON object and its value, as written.
type member struct {
	key   string
	value json.RawMessage
}

// The containers of a hook file init-agents may create, as hookRecord
// names them: the file itself, "hooks", and "hooks.<event>".
const createdFile = "file"

func createdEvent(event string) string { return "hooks." + event }

// hookEdit is a hook file's planned change.
type hookEdit struct {
	next []byte // the new content; nil when unchanged
	del  bool   // nothing is left that wasn't init-agents': delete the file
	// created is what this install creates (a hookRecord entry).
	created []string
	// shifted is the user's groups whose place in their event's list
	// changed (a group of init-agents' before them went).
	shifted []string
}

// withHook plans a hook file's content data (exists: the file is there)
// with init-agents' group in each of h's events (install), or without it.
// Only the objects and arrays on the way to the groups (the file's,
// "hooks", each event's) are written anew, in the file's indentation and
// line endings; every other value is kept byte for byte. A new group goes
// at the end of its event's list, so the user's groups keep their places
// (Codex trusts its hooks by place). On remove, a container left empty is
// deleted only when made (what the hookRecord says install created) names
// it: one the user had stays, empty. Content that isn't a JSON object, or a
// "hooks" or event of another type, is refused rather than rewritten.
func withHook(data []byte, exists bool, h hookFile, install bool, made []string) (hookEdit, error) {
	var e hookEdit
	if !exists {
		if !install {
			return e, nil
		}
		data = []byte("{}\n")
		e.created = append(e.created, createdFile)
	}
	crlf := bytes.Contains(data, []byte("\r\n"))
	text := bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n")) // JSON strings hold no raw CR
	ind := indentOf(text)
	root, err := objectMembers(text)
	if err != nil {
		return e, fmt.Errorf("%s isn't a JSON object init-agents can read (comments or trailing commas?): %w; add the hook by hand", h.path, err)
	}
	hooksRaw, hadHooks := find(root, "hooks")
	var hooks []member
	if hadHooks {
		if hooks, err = objectMembers(hooksRaw); err != nil {
			return e, fmt.Errorf("%s: \"hooks\" is not an object: %w", h.path, err)
		}
	} else if install {
		e.created = append(e.created, "hooks")
	}
	want, err := indented(h.group(), strings.Repeat(ind, 3), ind)
	if err != nil {
		return e, fmt.Errorf("%s: %w", h.path, err)
	}
	changed := false
	for _, event := range h.events {
		raw, had := find(hooks, event)
		var groups []json.RawMessage
		if had {
			if err := json.Unmarshal(raw, &groups); err != nil {
				return e, fmt.Errorf("%s: \"hooks\".%q is not an array: %w", h.path, event, err)
			}
		} else if install {
			e.created = append(e.created, createdEvent(event))
		}
		var kept []json.RawMessage
		placed, dropped := false, false
		for _, g := range groups {
			switch {
			case !ours(g):
				if dropped {
					e.shifted = append(e.shifted, event+" "+describe(g))
				}
				kept = append(kept, g)
			case install && !placed: // ours, updated where it is
				kept, placed = append(kept, want), true
			default:
				dropped = true
			}
		}
		if install && !placed {
			kept = append(kept, want)
		}
		if len(kept) == len(groups) && sameJSON(kept, groups) {
			continue
		}
		changed = true
		if len(kept) == 0 && slices.Contains(made, createdEvent(event)) {
			hooks = unset(hooks, event)
		} else {
			hooks = set(hooks, event, writeArray(kept, 2, ind))
		}
	}
	if !changed {
		return hookEdit{}, nil
	}
	if len(hooks) == 0 && !install && slices.Contains(made, "hooks") {
		root = unset(root, "hooks")
	} else {
		root = set(root, "hooks", writeObject(hooks, 1, ind))
	}
	if len(root) == 0 && !install && slices.Contains(made, createdFile) {
		e.del = true
		return e, nil
	}
	out := writeObject(root, 0, ind)
	if !exists || bytes.HasSuffix(text, []byte("\n")) {
		out = append(out, '\n')
	}
	if crlf {
		out = bytes.ReplaceAll(out, []byte("\n"), []byte("\r\n"))
	}
	e.next = out
	return e, nil
}

// indented is v as json.MarshalIndent writes it, without HTML escaping
// (the command's "2>/dev/null" as it is, not "2\u003e/dev/null").
func indented(v any, prefix, ind string) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent(prefix, ind)
	if err := enc.Encode(v); err != nil {
		return nil, err //nolint:wrapcheck // the caller names the file
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// sameJSON reports whether a and b hold the same values.
func sameJSON(a, b []json.RawMessage) bool {
	for i := range a {
		var x, y bytes.Buffer
		if json.Compact(&x, a[i]) != nil || json.Compact(&y, b[i]) != nil || !bytes.Equal(x.Bytes(), y.Bytes()) {
			return false
		}
	}
	return true
}

// indentOf is the indentation of data's first indented line, else two
// spaces.
func indentOf(data []byte) string {
	for line := range strings.Lines(string(data)) {
		t := strings.TrimLeft(line, " \t")
		if n := len(line) - len(t); n > 0 && strings.TrimSpace(t) != "" {
			return line[:n]
		}
	}
	return "  "
}

// objectMembers reads a JSON object's members in order, each value as
// written. A key given twice is refused: which one counts depends on the
// reader.
func objectMembers(data []byte) ([]member, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return nil, errors.Join(errors.New("not an object"), err)
	}
	var ms []member
	for d.More() {
		t, err := d.Token()
		if err != nil {
			return nil, err //nolint:wrapcheck // the caller names the file
		}
		key, _ := t.(string) //nolint:errcheck // a key is always a string
		if _, dup := find(ms, key); dup {
			return nil, fmt.Errorf("the key %q is there twice", key)
		}
		var v json.RawMessage
		if err := d.Decode(&v); err != nil {
			return nil, err //nolint:wrapcheck // as above
		}
		ms = append(ms, member{key, v})
	}
	if _, err := d.Token(); err != nil {
		return nil, err //nolint:wrapcheck // as above
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("more after the object")
	}
	return ms, nil
}

func find(ms []member, key string) (json.RawMessage, bool) {
	for _, m := range ms {
		if m.key == key {
			return m.value, true
		}
	}
	return nil, false
}

// set gives key value v, where it is, else at the end.
func set(ms []member, key string, v json.RawMessage) []member {
	for i := range ms {
		if ms[i].key == key {
			ms[i].value = v
			return ms
		}
	}
	return append(ms, member{key, v})
}

func unset(ms []member, key string) []member {
	out := ms[:0:0]
	for _, m := range ms {
		if m.key != key {
			out = append(out, m)
		}
	}
	return out
}

// writeObject writes members at depth (in ind units), one per line.
func writeObject(ms []member, depth int, ind string) []byte {
	if len(ms) == 0 {
		return []byte("{}")
	}
	var b bytes.Buffer
	b.WriteString("{\n")
	for i, m := range ms {
		k, _ := json.Marshal(m.key) //nolint:errcheck,errchkjson // a string always marshals
		b.WriteString(strings.Repeat(ind, depth+1))
		b.Write(k)
		b.WriteString(": ")
		b.Write(m.value)
		if i < len(ms)-1 {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	b.WriteString(strings.Repeat(ind, depth) + "}")
	return b.Bytes()
}

// writeArray writes elements at depth (in ind units), one per line.
func writeArray(els []json.RawMessage, depth int, ind string) []byte {
	if len(els) == 0 {
		return []byte("[]")
	}
	var b bytes.Buffer
	b.WriteString("[\n")
	for i, e := range els {
		b.WriteString(strings.Repeat(ind, depth+1))
		b.Write(e)
		if i < len(els)-1 {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	b.WriteString(strings.Repeat(ind, depth) + "]")
	return b.Bytes()
}
