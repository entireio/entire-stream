package streamcmd

// The heads-up hooks Claude gets for one run, on its command line
// (--settings): nothing is written to Claude's settings.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

const (
	settingsOption = "--settings"
	// editMatcher is the PostToolUse hook's matcher (a regular
	// expression): Claude's edit tools, and only them.
	editMatcher = "^(Write|Edit|MultiEdit|NotebookEdit)$"
	// hooksKey is the settings' and a matcher group's hooks.
	hooksKey = "hooks"
	// hookTimeout is the hooks' timeout in seconds, Claude's limit on the
	// subcommand (which answers within hookWait anyway).
	hookTimeout = 5
	// maxSettingsFile bounds a --settings file read.
	maxSettingsFile = 1 << 20
	// maxInlineSettings bounds an inline --settings with the hooks: the
	// command line has a size limit.
	maxInlineSettings = 64 << 10
)

// claudeSubcommands are claude's subcommands and their aliases (claude
// --help, 2.1.322; config and migrate-installer from earlier versions):
// they run no session, so they get no hooks.
var claudeSubcommands = []string{
	"agents", "attach", "auth", "auto-mode", "config", "doctor", "gateway",
	"import", installCmd, "kill", "logs", mcpCmd, "migrate-installer",
	pluginCmd, "plugins", "purge", "respawn", "rm", "setup-token", "stop",
	"ultrareview", updateCmd, "upgrade",
}

// Subcommands of claude's, and of other agents'.
const (
	installCmd = "install"
	mcpCmd     = "mcp"
	pluginCmd  = "plugin"
	updateCmd  = "update"
)

// claudeSubcommand is the claude subcommand args run (claude mcp …), which
// runs no session; false when they run a session.
func claudeSubcommand(args []string) (string, bool) {
	first := scanClaudeArgs(args).first
	return first, slices.Contains(claudeSubcommands, first)
}

// headsUpHooks is the "hooks" settings of the heads-up: a UserPromptSubmit
// hook and a PostToolUse hook on the edit tools, each running exe's
// heads-up subcommand on socket, every argument shell-quoted.
func headsUpHooks(exe, socket string) map[string][]any {
	hook := func(event string) map[string]any {
		return map[string]any{"type": "command", "timeout": hookTimeout,
			"command": shellQuote(exe) + " " + headsUpCmd + " --socket " + shellQuote(socket) + " --event " + event}
	}
	return map[string][]any{
		hookUserPromptSubmit: {map[string]any{hooksKey: []any{hook(hookUserPromptSubmit)}}},
		hookPostToolUse:      {map[string]any{"matcher": editMatcher, hooksKey: []any{hook(hookPostToolUse)}}},
	}
}

// shellQuote quotes s for a POSIX shell: in single quotes, each single
// quote in s closed, escaped and reopened.
func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// withHeadsUp returns claude's arguments with hooks added for the run: a
// new --settings first, or merged into the one given (--settings <v> or
// --settings=<v>). An inline one stays inline (up to maxInlineSettings with
// the hooks); a file (read relative to dir, claude's working directory) is
// never copied onto the command line, which anyone can read: the merged
// settings are written 0600 to settingsFile, in the private socket folder,
// and passed by that path (the caller removes it). A --settings given more
// than once, one without a value, or one that can't be read, parsed or
// written leaves the arguments as they are, with why, as does a claude
// subcommand (claude mcp …), which runs no session.
func withHeadsUp(args []string, dir string, hooks map[string][]any, settingsFile string) ([]string, error) {
	if sub, ok := claudeSubcommand(args); ok {
		return args, fmt.Errorf("claude %s runs no session", sub)
	}
	at := scanClaudeArgs(args).settings
	switch len(at) {
	case 0:
		settings, err := json.Marshal(map[string]any{hooksKey: hooks})
		if err != nil {
			return args, fmt.Errorf("encode the hooks: %w", err)
		}
		return append([]string{settingsOption, string(settings)}, args...), nil
	case 1:
	default:
		return args, errors.New("--settings is given more than once")
	}
	i := at[0].arg
	value, attached := strings.CutPrefix(args[i], settingsOption+"=")
	if !attached {
		if i+1 >= len(args) {
			return args, errors.New("--settings has no value")
		}
		value = args[i+1]
	}
	inline := strings.HasPrefix(strings.TrimSpace(value), "{")
	merged, err := mergeHooks(value, inline, dir, hooks)
	if err != nil {
		return args, err
	}
	switch {
	case !inline:
		if err := writePrivate(settingsFile, merged); err != nil {
			return args, fmt.Errorf("write the merged --settings: %w", err)
		}
		value = settingsFile
	case len(merged) > maxInlineSettings:
		return args, fmt.Errorf("--settings is over %d bytes with the hooks (pass it as a file)", maxInlineSettings)
	default:
		value = string(merged)
	}
	out := append([]string(nil), args...)
	if attached {
		out[i] = settingsOption + "=" + value
	} else {
		out[i+1] = value
	}
	return out, nil
}

// writePrivate writes data to a new file at path, 0600: whatever was there
// (a crashed run's file, a link) is removed first, and the file is created
// only if nothing took its place.
func writePrivate(path string, data []byte) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err //nolint:wrapcheck // the caller says which file
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|noFollow, 0o600) //nolint:gosec // our own file in the private socket folder
	if err != nil {
		return err //nolint:wrapcheck // the caller says which file
	}
	_, werr := f.Write(data)
	return errors.Join(werr, f.Close())
}

// mergeHooks is the settings value (inline JSON, or a file's path) with
// hooks appended to its own, as JSON.
func mergeHooks(value string, inline bool, dir string, hooks map[string][]any) ([]byte, error) {
	data := []byte(value)
	if !inline {
		var err error
		if data, err = readSettingsFile(value, dir); err != nil {
			return nil, err
		}
	}
	var settings map[string]json.RawMessage
	if err := json.Unmarshal(data, &settings); err != nil || settings == nil {
		return nil, errors.New("--settings is not a JSON object")
	}
	own := map[string][]json.RawMessage{}
	if raw, ok := settings[hooksKey]; ok && string(raw) != "null" {
		if err := json.Unmarshal(raw, &own); err != nil {
			return nil, errors.New("--settings has hooks that are not an object of arrays")
		}
	}
	for event, groups := range hooks {
		for _, g := range groups {
			b, err := json.Marshal(g)
			if err != nil {
				return nil, fmt.Errorf("encode the hooks: %w", err)
			}
			own[event] = append(own[event], b)
		}
	}
	h, err := json.Marshal(own)
	if err != nil {
		return nil, fmt.Errorf("encode the hooks: %w", err)
	}
	settings[hooksKey] = h
	out, err := json.Marshal(settings)
	if err != nil {
		return nil, fmt.Errorf("encode --settings: %w", err)
	}
	return out, nil
}

// readSettingsFile reads the owner's --settings file at path (relative to
// dir): a regular file of at most maxSettingsFile bytes.
func readSettingsFile(path, dir string) ([]byte, error) {
	if !filepath.IsAbs(path) {
		path = filepath.Join(dir, path)
	}
	// Opened without blocking (a FIFO would block the launch), then
	// refused unless it is a regular file.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0) //nolint:gosec // the owner's own --settings file, read only
	if err != nil {
		return nil, fmt.Errorf("read --settings: %w", err)
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("--settings %s is not a file that can be read", path)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSettingsFile+1))
	if err != nil {
		return nil, fmt.Errorf("read --settings: %w", err)
	}
	if len(data) > maxSettingsFile {
		return nil, fmt.Errorf("--settings file %s is over %d bytes", path, maxSettingsFile)
	}
	return data, nil
}
