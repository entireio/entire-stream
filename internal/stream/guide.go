package stream

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/agentguide"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

const (
	agentGuideCmd = "agent-guide"
	initAgentsCmd = "init-agents"
)

// agentGuideAbout describes `entire stream agent-guide` in its -h.
const agentGuideAbout = `Prints entire stream's guide for coding agents: check teammates' live
sessions (entire stream list --live --touching) before editing a file.
Writes nothing; entire stream init-agents puts it in this repository's
AGENTS.md and CLAUDE.md.
`

// initAgentsAbout describes `entire stream init-agents` in its -h.
const initAgentsAbout = `Puts entire stream's guide for coding agents in this repository: writes it
to ` + agentguide.GuideFile + ` and adds a short block pointing to it to
AGENTS.md and CLAUDE.md at the repository's root (creating them when
missing), between <!-- entire-stream:begin --> and <!-- entire-stream:end -->.
Claude Code, Codex, OpenCode, Cursor, Droid and Pi read those files, so their agents
check teammates' live sessions before editing. Nothing else in the files
changes (other tools' blocks included), and no agent's settings are
touched (unless asked: --claude, --codex, --opencode, --pi below), and
never the user's own settings for every project. Running it again updates the block and the guide; --remove takes
them out. Commit the files to share the guide with your team.

With --pi it also writes a Pi extension to ` + agentguide.PiExtensionFile + `,
which Pi loads when started at the repository's root: before Pi edits or
writes a file it runs entire stream list --live --touching on it and, if a
teammate's live session edited it, asks you whether Pi goes ahead (Pi reads
AGENTS.md but doesn't run the checks itself), only when asked. It refuses
to replace a file there that isn't its own. --remove deletes it too (with or without --pi).

With --claude, --codex and --opencode it also sets up a check before every
file edit in that agent, which runs entire stream check-edit: hooks in
` + agentguide.ClaudeSettingsFile + ` (Claude Code: PreToolUse and PostToolUse) or
` + agentguide.CodexHooksFile + ` (Codex: PreToolUse and PostToolUse), merged with what is there (the
user's keys and hooks kept as they are, its own groups added last, what it
created recorded in ` + agentguide.HookRecordFile + `), and a plugin at
` + agentguide.OpenCodePluginFile + ` (OpenCode 1 and 2). When a teammate's
live session edited the file, the edit pauses: Claude Code asks you, with
who, the agent, the file and their task, until an edit of the file has run
in the session; Codex, OpenCode and a headless Claude Code (claude -p) are
stopped once per file and session and told to tell you, and their next
try, after you say to go ahead, goes through (every later try does: it
never blocks). A new session on the file pauses about itself
again. If the check can't run (no entire, no stream plugin, not logged in,
no answer in 5 seconds), the edit goes ahead: silently, but for one note
per session in Claude Code. Shell commands (Claude Code's and Codex's Bash,
OpenCode's bash and shell) are checked too, best effort: by the files
their redirections, tee, sed -i, cp, mv, rm and the like name; a script
or program they run isn't read, but files an inline script (python3 -
<<EOF, node -e) names count, and after a shell command the agent is told
of any file it changed that a teammate's live session is editing. Codex
runs a project's hooks only once you trust them:
start codex here, run /hooks, review entire stream's hook and trust it.
In a linked git worktree Codex reads the primary checkout's
` + agentguide.CodexHooksFile + `, not the worktree's: --codex there writes
only the worktree's file and says so; run it in the primary checkout too.
These are project files: commit them to share the check with your team.
--remove takes them out too (with or without the flags), and plain
init-agents never writes them.
`

// codexTrustNote is what init-agents --codex tells the user: Codex runs a
// project's hooks only once they are trusted, and a hook it hasn't
// reviewed is silently not run.
var codexTrustNote = `Codex runs these hooks only once you trust them: start codex here, run /hooks,
and review and trust both of entire stream's hooks, PreToolUse and PostToolUse
(` + "`" + agentguide.CheckEditCommand(agentguide.Codex) + "`" + `). Until then Codex edits without the check.
Each teammate trusts them once.`

// runAgentGuide is `entire stream agent-guide`: the guide, as text.
func runAgentGuide(args []string, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(agentGuideCmd, "entire stream "+agentGuideCmd, agentGuideAbout, errout)
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", agentGuideCmd, err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if _, err := io.WriteString(out, agentguide.Guide); err != nil {
		return fmt.Errorf("write guide: %w", err)
	}
	return nil
}

// runInitAgents is `entire stream init-agents [--pi] [--remove]`, in the checkout
// containing the working directory.
func runInitAgents(ctx context.Context, args []string, out, errout io.Writer) error {
	flags := agentrun.NewFlagSet(initAgentsCmd, "entire stream "+initAgentsCmd+" [--pi] [--claude] [--codex] [--opencode] [--remove]", initAgentsAbout, errout)
	remove := flags.Bool("remove", false, "take the guide, its blocks, the Pi extension and the edit checks out instead")
	withPi := flags.Bool("pi", false, "also write the Pi extension that checks live sessions before Pi edits a file")
	withClaude := flags.Bool("claude", false, "also add the hook that checks live sessions before Claude Code edits a file")
	withCodex := flags.Bool("codex", false, "also add the hook that checks live sessions before Codex edits a file")
	withOpenCode := flags.Bool("opencode", false, "also write the plugin that checks live sessions before OpenCode edits a file")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return nil
	} else if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", initAgentsCmd, err)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("working directory: %w", err)
	}
	checkout, err := agentrun.ResolveCheckout(ctx, cwd)
	if err != nil {
		return err
	}
	if err := rootRefusal(checkout.Repo, *remove); err != nil {
		return err
	}
	links, err := gitLinks(ctx, checkout.Repo)
	if err != nil {
		return err
	}
	opts := agentguide.Options{GitLinks: links, Pi: *withPi, Claude: *withClaude, Codex: *withCodex, OpenCode: *withOpenCode}
	if !*remove {
		if err := userSettingsRefusal(checkout.Repo, opts); err != nil {
			return err
		}
	}
	// Every write and delete passes the guard: on --remove the path checks
	// only (taking init-agents' own files out of an ordinary repository is
	// never refused for what else is in its folders).
	opts.Guard = guardUserSettings
	if *remove {
		opts.Guard = guardUserSettingsPaths
	}
	apply := agentguide.Install
	if *remove {
		apply = agentguide.Remove
	}
	changes, err := apply(checkout.Repo, opts)
	codexTouched := false
	for _, c := range changes {
		fmt.Fprintf(out, "%s %s\n", c.What, c.Path)
		if c.Note != "" {
			fmt.Fprintln(out, c.Note)
		}
		codexTouched = codexTouched || (c.Path == agentguide.CodexHooksFile && c.What != agentguide.LeftHook)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", initAgentsCmd, err)
	}
	if !*remove && codexTouched {
		fmt.Fprintln(out, codexTrustNote)
	}
	if !*remove && *withCodex && linkedWorktree(ctx, checkout.Repo) {
		fmt.Fprintln(out, codexWorktreeNote)
	}
	if len(changes) == 0 {
		fmt.Fprintln(out, "nothing to change: the guide is already", map[bool]string{false: "in place", true: "out"}[*remove])
	}
	return nil
}

// codexWorktreeNote is what init-agents --codex says in a linked worktree,
// where Codex doesn't read the worktree's hooks file.
var codexWorktreeNote = `This is a linked git worktree: Codex reads its hooks here from the primary
checkout's ` + agentguide.CodexHooksFile + `, not this worktree's, so it won't run the check written
here. Run entire stream init-agents --codex in the primary checkout as well
(init-agents doesn't write another checkout's files).`

// linkedWorktree reports whether repo is a linked git worktree (its git
// directory isn't the repository's common one).
func linkedWorktree(ctx context.Context, repo string) bool {
	out, err := exec.CommandContext(ctx, "git", "-C", repo, "rev-parse", "--path-format=absolute", "--git-dir", "--git-common-dir").Output() //nolint:gosec // fixed executable and arguments; repo is git's own toplevel
	if err != nil {
		return false
	}
	dirs := strings.Split(strings.TrimSpace(string(out)), "\n")
	return len(dirs) == 2 && !sameLocation(dirs[0], dirs[1])
}

// gitLinks are the instruction files git's index records as symbolic links
// (mode 120000). A checkout with core.symlinks=false (Git for Windows'
// default) holds such a link as a regular file with its target in it:
// init-agents must not append the block to it.
func gitLinks(ctx context.Context, repo string) (map[string]bool, error) {
	out, err := exec.CommandContext(ctx, "git", "-C", repo, "ls-files", "-s", "--", "AGENTS.md", "CLAUDE.md").Output() //nolint:gosec // fixed executable and arguments; repo is git's own toplevel
	if err != nil {
		return nil, fmt.Errorf("%s: read git's index: %w", initAgentsCmd, err)
	}
	links := map[string]bool{}
	for _, l := range strings.Split(string(out), "\n") {
		meta, name, ok := strings.Cut(l, "\t") // "<mode> <object> <stage>\t<path>"
		if ok && strings.HasPrefix(meta, "120000 ") {
			links[name] = true
		}
	}
	return links, nil
}

// userSettingsRefusal refuses, before anything is written, the hook,
// plugin and extension files of a checkout where they are the user's own
// settings for every project: a checkout whose .claude is Claude Code's
// settings folder ($CLAUDE_CONFIG_DIR, else ~/.claude) or whose .codex is
// Codex's home ($CODEX_HOME, else ~/.codex), compared as
// files (sameLocation: links followed, even to a folder not made yet, and
// case as the file system has it: a dotfiles repository that ~/.claude
// links into); and a checkout at the home folder, for --opencode and --pi
// too, for a clear message before anything is written. The writes
// themselves are what keeps the user's settings safe: each passes
// guardUserSettings right before it happens.
func userSettingsRefusal(repo string, opts agentguide.Options) error {
	home, _ := os.UserHomeDir() //nolint:errcheck // "": only the variables are compared
	atHome := home != "" && sameLocation(repo, home)
	var flags []string
	if opts.Claude && (atHome || isUserSettings(filepath.Join(repo, ".claude"))) {
		flags = append(flags, "--claude")
	}
	if opts.Codex && (atHome || isUserSettings(filepath.Join(repo, ".codex"))) {
		flags = append(flags, "--codex")
	}
	if opts.OpenCode && atHome {
		flags = append(flags, "--opencode")
	}
	if opts.Pi && atHome {
		flags = append(flags, "--pi")
	}
	if len(flags) == 0 {
		return nil
	}
	return fmt.Errorf("%s %s: %w (this checkout, %s, is your home folder, or its .claude or .codex is, or links to, your ~/.claude, ~/.codex, CLAUDE_CONFIG_DIR or CODEX_HOME): refusing to write them; nothing was written. Run it in a project's checkout", initAgentsCmd, strings.Join(flags, " "), errUserSettings, repo)
}

// errUserSettings is a write refused into the user's own agent settings.
var errUserSettings = errors.New("the files there are your own agent settings, used in every project")

// userSettings is where the user's own agent settings for every project
// are: files (Claude Code's settings.json, Codex's hooks.json) and folders
// (theirs, and OpenCode's and Pi's global plugin and extension folders),
// from the variables when set (they may not reach this plugin) and the
// defaults always.
func userSettings() (files, dirs []string) {
	home, _ := os.UserHomeDir() //nolint:errcheck // "": only the variables
	var claude, codex []string
	if v := os.Getenv("CLAUDE_CONFIG_DIR"); v != "" {
		claude = append(claude, v)
	}
	if v := os.Getenv("CODEX_HOME"); v != "" {
		codex = append(codex, v)
	}
	config := os.Getenv("XDG_CONFIG_HOME")
	if home != "" {
		claude = append(claude, filepath.Join(home, ".claude"))
		codex = append(codex, filepath.Join(home, ".codex"))
		if config == "" {
			config = filepath.Join(home, ".config")
		}
		dirs = append(dirs, filepath.Join(home, ".pi", "agent"), filepath.Join(home, ".pi", "agent", "extensions"),
			// Droid's (~/.factory/AGENTS.md, its droids, hooks) and Cursor's
			// (~/.cursor: rules, hooks, MCP) global folders.
			filepath.Join(home, ".factory"), filepath.Join(home, ".cursor"))
	}
	if config != "" {
		dirs = append(dirs, filepath.Join(config, "opencode"), filepath.Join(config, "opencode", "plugin"), filepath.Join(config, "opencode", "plugins"))
	}
	for _, d := range claude {
		files, dirs = append(files, filepath.Join(d, "settings.json")), append(dirs, d)
	}
	for _, d := range codex {
		files, dirs = append(files, filepath.Join(d, "hooks.json")), append(dirs, d)
	}
	return files, dirs
}

// isUserSettings reports whether folder dir is one of the user's own
// settings folders.
func isUserSettings(dir string) bool {
	_, dirs := userSettings()
	return slices.ContainsFunc(dirs, func(s string) bool { return sameLocation(dir, s) })
}

// guardUserSettings is agentguide.Options.Guard on install, the one check
// every file init-agents writes passes, all before any is written and each
// again right before its write: the path checks (guardUserSettingsPaths),
// and, for a file in an agent's folder (its hooks, plugin or extension),
// that folder not looking like that agent's own home by what is in it
// (homeLike: CLAUDE_CONFIG_DIR or CODEX_HOME may name it without reaching
// this plugin).
func guardUserSettings(file string) error {
	if err := guardUserSettingsPaths(file); err != nil {
		return err
	}
	if dir, mark := homeLike(filepath.Dir(file)); mark != "" {
		return fmt.Errorf("%s: %s looks like an agent's own settings folder, used in every project (it has %s): refusing to change it; nothing was written. If it isn't one, move %s aside while you run init-agents", file, dir, mark, filepath.Join(dir, strings.SplitN(mark, " ", 2)[0]))
	}
	return nil
}

// guardUserSettingsPaths is agentguide.Options.Guard on --remove (which
// takes out only init-agents' own files and hooks, whatever is beside
// them) and part of guardUserSettings: it refuses a file that is one of
// the user's own settings files, one in one of their settings folders, and
// one directly in the home folder (Claude Code reads a parent folder's
// CLAUDE.md: ~/CLAUDE.md is in every session under it). Each is compared
// as a file, links followed.
func guardUserSettingsPaths(file string) error {
	files, dirs := userSettings()
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		dirs = append(dirs, home)
	}
	folder := filepath.Dir(file)
	if slices.ContainsFunc(files, func(g string) bool { return sameLocation(file, g) }) ||
		slices.ContainsFunc(dirs, func(d string) bool { return sameLocation(folder, d) }) {
		return fmt.Errorf("%s: %w: refusing to change it; nothing was written", file, errUserSettings)
	}
	return nil
}

// rootRefusal (on --remove, only the folders; a by-contents look never
// stops an uninstall) refuses init-agents altogether (the guide and the
// instruction files too) in a checkout whose root is the home folder or
// one of the user's own settings folders: its AGENTS.md and CLAUDE.md
// would be global (~/.claude/CLAUDE.md is Claude Code's global memory,
// ~/CLAUDE.md is read by every session under the home folder).
func rootRefusal(repo string, remove bool) error {
	_, dirs := userSettings()
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		dirs = append(dirs, home)
	}
	if slices.ContainsFunc(dirs, func(d string) bool { return sameLocation(repo, d) }) {
		return fmt.Errorf("%s: this checkout (%s) is your home folder or one of your agents' own settings folders, used in every project: refusing to write its guide, instruction files or hooks; nothing was written", initAgentsCmd, repo)
	}
	if combo := hasCombo(repo, rootHomeMarks); combo != "" && !remove {
		return fmt.Errorf("%s: this checkout (%s) looks like an agent's own settings folder, used in every project (it has %s): refusing to write its guide, instruction files or hooks; nothing was written. If it isn't one, move %s aside while you run init-agents", initAgentsCmd, repo, combo, strings.SplitN(combo, " ", 2)[0])
	}
	return nil
}

// homeMarks are, per agent folder a hook, plugin or extension file goes
// in, what only that agent's own home holds, in combination (a project's
// folder of that name has none of these together): Claude Code's
// (.credentials.json, or projects/ with history.jsonl), Codex's (auth.json
// with sessions/ or config.toml), Pi's agent folder (auth.json with
// sessions/). OpenCode's global config folder holds what a project's
// .opencode does (opencode.json, plugins): its paths are checked only.
var homeMarks = map[string][][]string{
	".claude": {{".credentials.json"}, {"projects", "history.jsonl"}},
	".codex":  {{authJSON, sessionsDir}, {authJSON, "config.toml"}},
	".pi":     {{authJSON, sessionsDir}},
}

// What only an agent's own home has: Codex's and Pi's login and sessions.
const (
	authJSON    = "auth.json"
	sessionsDir = "sessions"
)

// homeLike is the agent folder folder is or holds a file of (.claude,
// .codex; for a plugins or extensions folder, the folder holding it) and
// what in it only that agent's home has (homeMarks), or "" when it has
// none. (A checkout's root is judged by rootHomeMarks alone, in
// rootRefusal.)
func homeLike(folder string) (string, string) {
	dir := folder
	if b := filepath.Base(folder); b == "extensions" || b == "plugins" || b == "plugin" {
		dir = filepath.Dir(folder)
	}
	if combo := hasCombo(dir, homeMarks[filepath.Base(dir)]); combo != "" {
		return dir, combo
	}
	return "", ""
}

// hasCombo is the first of combos whose every entry dir holds, joined, or
// "".
func hasCombo(dir string, combos [][]string) string {
	for _, combo := range combos {
		has := true
		for _, m := range combo {
			if _, err := os.Lstat(filepath.Join(dir, m)); err != nil {
				has = false
				break
			}
		}
		if has {
			return strings.Join(combo, " and ")
		}
	}
	return ""
}

// rootHomeMarks are the combinations of homeMarks (never a single file)
// that make a checkout's root, whatever its name, look like an agent's own
// home: a CLAUDE_CONFIG_DIR or CODEX_HOME kept in git under another name.
var rootHomeMarks = [][]string{{"projects", "history.jsonl"}, {authJSON, "config.toml", sessionsDir}}

// maxLinkHops bounds the links sameLocation follows.
const maxLinkHops = 40

// sameLocation reports whether paths a and b are the same file or folder.
// When both exist, the system decides: os.Stat on the paths as given (links
// anywhere in them resolved) and os.SameFile. Otherwise each is resolved
// through every link on its way (resolvePath: a link to a folder not made
// yet followed too), and they are the same when the deepest folder of each
// that exists is the same folder (os.SameFile) and the rest of their paths
// past it are the same (case ignored).
func sameLocation(a, b string) bool {
	ia, errA := os.Stat(a)
	ib, errB := os.Stat(b)
	if errA == nil && errB == nil {
		return os.SameFile(ia, ib)
	}
	baseA, restA := existingBase(resolvePath(a))
	baseB, restB := existingBase(resolvePath(b))
	ia, errA = os.Stat(baseA)
	ib, errB = os.Stat(baseB)
	return errA == nil && errB == nil && os.SameFile(ia, ib) && strings.EqualFold(restA, restB)
}

// existingBase splits p into its deepest existing folder and the rest.
func existingBase(p string) (string, string) {
	rest := ""
	for {
		if _, err := os.Stat(p); err == nil {
			return p, rest
		}
		parent := filepath.Dir(p)
		if parent == p {
			return p, rest
		}
		rest = filepath.Join(filepath.Base(p), rest)
		p = parent
	}
}

// resolvePath is p absolute with every symbolic link on its way followed
// (at most maxLinkHops in all), each relative target taken from the
// link's own folder, whether or not the end, or a link's target, exists.
func resolvePath(p string) string {
	p, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	hops := 0
	var walk func(p string) string
	walk = func(p string) string {
		vol := filepath.VolumeName(p)
		parts := strings.Split(strings.TrimPrefix(p[len(vol):], string(filepath.Separator)), string(filepath.Separator))
		cur := vol + string(filepath.Separator)
		for i, part := range parts {
			if part == "" {
				continue
			}
			next := filepath.Join(cur, part)
			info, err := os.Lstat(next)
			if err != nil || info.Mode()&os.ModeSymlink == 0 || hops >= maxLinkHops {
				cur = next
				continue
			}
			hops++
			t, err := os.Readlink(next)
			if err != nil {
				cur = next
				continue
			}
			if !filepath.IsAbs(t) {
				t = filepath.Join(cur, t)
			}
			rest := filepath.Join(parts[i+1:]...)
			return walk(filepath.Join(walk(filepath.Clean(t)), rest))
		}
		return filepath.Clean(cur)
	}
	return walk(p)
}
