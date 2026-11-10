package claude

// The heads-up hooks Claude gets for one run, on its command line
// (--settings): nothing is written to Claude's settings.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

const (
	// SettingsOption is claude's option that takes settings for the run.
	SettingsOption = "--settings"
	// The hook events of the heads-up: Claude's next prompt, and its next
	// edit.
	UserPromptSubmit = "UserPromptSubmit"
	PostToolUse      = "PostToolUse"
	// editMatcher is the PostToolUse hook's matcher (a regular
	// expression): Claude's edit tools, and only them.
	editMatcher = "^(Write|Edit|MultiEdit|NotebookEdit)$"
	// hooksKey is the settings' and a matcher group's hooks.
	hooksKey = "hooks"
	// hookTimeout is the hooks' timeout in seconds, Claude's limit on the
	// hook's command.
	hookTimeout = 5
	// maxSettingsFile bounds a --settings file read.
	maxSettingsFile = 1 << 20
	// jsonNull is JSON's null, as a raw value.
	jsonNull = "null"
	// maxInlineSettings bounds an inline --settings with the hooks: the
	// command line has a size limit.
	maxInlineSettings = 64 << 10
)

// subcommands are claude's subcommands and their aliases (claude --help,
// 2.1.322; config and migrate-installer from earlier versions): they run
// no session, so they get no hooks.
var subcommands = []string{
	"agents", "attach", "auth", "auto-mode", "config", "doctor", "gateway",
	"import", "install", "kill", "logs", "mcp", "migrate-installer",
	"plugin", "plugins", "purge", "respawn", "rm", "setup-token", "stop",
	"ultrareview", "update", "upgrade",
}

// Subcommand reports whether claude's first positional argument first is
// one of its subcommands (claude mcp …), which run no session.
func Subcommand(first string) bool { return slices.Contains(subcommands, first) }

// HeadsUpHooks is the "hooks" settings of the heads-up: a UserPromptSubmit
// hook and a PostToolUse hook on the edit tools, each running
// command(event), a shell command line (Claude runs it with sh -c).
func HeadsUpHooks(command func(event string) string) map[string][]any {
	hook := func(event string) map[string]any {
		return map[string]any{"type": "command", "timeout": hookTimeout, "command": command(event)}
	}
	return map[string][]any{
		UserPromptSubmit: {map[string]any{hooksKey: []any{hook(UserPromptSubmit)}}},
		PostToolUse:      {map[string]any{"matcher": editMatcher, hooksKey: []any{hook(PostToolUse)}}},
	}
}

// WithHooks returns claude's arguments with hooks added for the run: a new
// --settings first, or merged into the one given (--settings <v> or
// --settings=<v>), where settingsAt says it is (the arguments' indexes
// of each --settings, from the caller's scan of claude's options). An
// inline one stays inline (up to maxInlineSettings with the hooks); a file
// (read relative to dir, claude's working directory) is never copied onto
// the command line, which anyone can read: the merged settings are given
// to write, which keeps them private and returns their path, passed in
// the value's place (the caller removes the file). A --settings given more
// than once, one without a value, or one that can't be read, parsed or
// written leaves the arguments as they are, with why.
func WithHooks(args []string, settingsAt []int, dir string, hooks map[string][]any, write func([]byte) (string, error)) ([]string, error) {
	switch len(settingsAt) {
	case 0:
		settings, err := json.Marshal(map[string]any{hooksKey: hooks})
		if err != nil {
			return args, fmt.Errorf("encode the hooks: %w", err)
		}
		return append([]string{SettingsOption, string(settings)}, args...), nil
	case 1:
	default:
		return args, errors.New("--settings is given more than once")
	}
	i := settingsAt[0]
	value, attached := strings.CutPrefix(args[i], SettingsOption+"=")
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
		path, err := write(merged)
		if err != nil {
			return args, fmt.Errorf("write the merged --settings: %w", err)
		}
		value = path
	case len(merged) > maxInlineSettings:
		return args, fmt.Errorf("--settings is over %d bytes with the hooks (pass it as a file)", maxInlineSettings)
	default:
		value = string(merged)
	}
	out := append([]string(nil), args...)
	if attached {
		out[i] = SettingsOption + "=" + value
	} else {
		out[i+1] = value
	}
	return out, nil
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
	if raw, ok := settings[hooksKey]; ok && string(raw) != jsonNull {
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

// MaxHookInput bounds the hook input InSubagent is given: the JSON Claude
// writes on a hook's stdin (a PostToolUse input holds the tool's input and
// result, a Write's whole file among them).
const MaxHookInput = 1 << 20

// InSubagent reports whether the hook whose input (its stdin JSON) is
// input fired inside a subagent: agent_id is set there, and absent for the
// main agent, unless claude was launched with --agent, which sets agent_id
// and agent_type (its name) for the main agent too; mainAgent is that
// name ("" without --agent). Input that isn't a JSON object is an error:
// the caller can't tell. (UserPromptSubmit never fires in a subagent.)
func InSubagent(input []byte, mainAgent string) (bool, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(input, &fields); err != nil || fields == nil {
		return false, errors.New("the hook input is not a JSON object")
	}
	var id, typ string
	for name, v := range map[string]*string{"agent_id": &id, "agent_type": &typ} {
		if raw, ok := fields[name]; ok && string(raw) != jsonNull {
			if err := json.Unmarshal(raw, v); err != nil {
				return false, fmt.Errorf("the hook input's %s is not a string", name)
			}
		}
	}
	return id != "" && (mainAgent == "" || typ != mainAgent), nil
}

// WriteHookContext writes the answer of a hook for event that adds text to
// the agent's context (hookSpecificOutput.additionalContext), as Claude
// reads it from the hook's stdout.
func WriteHookContext(w io.Writer, event, text string) error {
	var answer struct {
		Output struct {
			Event   string `json:"hookEventName"`
			Context string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	answer.Output.Event, answer.Output.Context = event, text
	return json.NewEncoder(w).Encode(answer) //nolint:wrapcheck // the caller only checks it was written
}
