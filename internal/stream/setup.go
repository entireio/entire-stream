package stream

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// claudeHookEvents are the hooks the stream listens to (T2): read triggers,
// approval/failure/compaction/exit signals. They decide nothing.
var claudeHookEvents = []string{
	"SessionStart", "UserPromptSubmit", "PostToolBatch", "PermissionRequest", "PermissionDenied",
	"Notification", "Stop", hookStopFailure, "PostCompact", "SessionEnd",
}

// hookMarker identifies this plugin's hook entries among the user's.
const hookMarker = " hook claude"

// DefaultClaudeSettings is the user-level Claude Code settings file.
func DefaultClaudeSettings() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("locate the Claude settings: %w", err)
	}
	return filepath.Join(home, ".claude", "settings.json"), nil
}

// SetupClaude adds (or with remove, removes) this plugin's hook entries in
// a Claude Code settings file and reports what it did on w. Other settings
// and hooks are kept; running the setup again replaces our entries rather
// than duplicating them. The previous file is kept next to it as
// <file>.entire-stream.bak. A hooks section of an unexpected shape is
// refused rather than rewritten.
func SetupClaude(w io.Writer, settings string, remove bool) error {
	// The path the plugin was run as (e.g. the managed plugin bin entry),
	// not its symlink target, so a reinstall keeps hooks working.
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("locate entire-stream: %w", err)
	}
	doc := map[string]any{}
	old, err := os.ReadFile(settings) //nolint:gosec // G304: the settings file the user named
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return fmt.Errorf("read %s: %w", settings, err)
	default:
		if err := json.Unmarshal(old, &doc); err != nil {
			return fmt.Errorf("%s is not valid JSON; not changing it: %w", settings, err)
		}
		if doc == nil {
			doc = map[string]any{}
		}
	}
	hooks, err := hookSection(doc)
	if err != nil {
		return fmt.Errorf("%s: %w; not changing it", settings, err)
	}
	ours := shellQuote(exe) + hookMarker
	removed, err := removeOurHooks(hooks, ours)
	if err != nil {
		return fmt.Errorf("%s: %w; not changing it", settings, err)
	}
	if !remove {
		for _, event := range claudeHookEvents {
			groups, _ := hooks[event].([]any) //nolint:errcheck // removeOurHooks checked the shape; absent means none
			hooks[event] = append(groups, map[string]any{"hooks": []any{map[string]any{"type": "command", "command": ours, "timeout": 5}}})
		}
	}
	if len(hooks) == 0 {
		delete(doc, "hooks")
	} else {
		doc["hooks"] = hooks
	}
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", settings, err)
	}
	if err := writeSettings(settings, old, append(b, '\n')); err != nil {
		return err
	}
	if remove {
		fmt.Fprintf(w, "removed %d entire-stream hook(s) from %s\n", removed, settings)
	} else {
		fmt.Fprintf(w, "installed entire-stream hooks for %d Claude events in %s (command: %s%s)\n", len(claudeHookEvents), settings, exe, hookMarker)
		fmt.Fprintln(w, "running Claude sessions pick up the hooks on their next event; new sessions appear in the picker after their first hook")
	}
	return nil
}

// hookSection returns the settings' hooks object, creating it when absent.
func hookSection(doc map[string]any) (map[string]any, error) {
	v, ok := doc["hooks"]
	if !ok || v == nil {
		return map[string]any{}, nil
	}
	hooks, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New(`"hooks" is not an object`)
	}
	return hooks, nil
}

// removeOurHooks drops this plugin's entries (ours, or any earlier
// entire-stream hook command) from every event, keeping everything else.
func removeOurHooks(hooks map[string]any, ours string) (int, error) {
	removed := 0
	for event, v := range hooks {
		groups, ok := v.([]any)
		if !ok {
			return 0, fmt.Errorf("hooks.%s is not a list", event)
		}
		var keep []any
		for _, g := range groups {
			gm, ok := g.(map[string]any)
			if !ok {
				return 0, fmt.Errorf("hooks.%s has an entry that is not an object", event)
			}
			entries, _ := gm["hooks"].([]any) //nolint:errcheck // a group without a hook list has none of ours
			var mine, others []any
			for _, h := range entries {
				hm, _ := h.(map[string]any)      //nolint:errcheck // not an object: not ours, kept as is
				cmd, _ := hm["command"].(string) //nolint:errcheck // no command: not ours
				if cmd == ours || (strings.Contains(cmd, clientName) && strings.HasSuffix(cmd, hookMarker)) {
					mine = append(mine, h)
				} else {
					others = append(others, h)
				}
			}
			removed += len(mine)
			if len(mine) == 0 {
				keep = append(keep, g)
			} else if len(others) > 0 {
				gm["hooks"] = others
				keep = append(keep, gm)
			}
		}
		if len(keep) == 0 {
			delete(hooks, event)
		} else {
			hooks[event] = keep
		}
	}
	return removed, nil
}

// writeSettings replaces the settings file atomically, keeping the old
// content as a backup.
func writeSettings(settings string, old, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(settings), 0o700); err != nil {
		return fmt.Errorf("create %s: %w", filepath.Dir(settings), err)
	}
	if old != nil {
		if err := os.WriteFile(settings+".entire-stream.bak", old, 0o600); err != nil { //nolint:gosec // G703: next to the settings file the user named
			return fmt.Errorf("back up %s: %w", settings, err)
		}
	}
	tmp := fmt.Sprintf("%s.tmp-%d", settings, time.Now().UnixNano())
	if err := os.WriteFile(tmp, content, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, settings); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("replace %s: %w", settings, err)
	}
	return nil
}

func shellQuote(s string) string {
	if !strings.ContainsAny(s, " '\"\\$`!*?&;|<>()") {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func sortBy[T any](s []T, less func(a, b T) bool) {
	sort.SliceStable(s, func(i, j int) bool { return less(s[i], s[j]) })
}
