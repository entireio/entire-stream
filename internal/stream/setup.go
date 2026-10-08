package stream

import (
	"encoding/json"
	"errors"
	"fmt"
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
	"Notification", "Stop", "StopFailure", "PostCompact", "SessionEnd",
}

// hookMarker identifies this plugin's hook entries among the user's.
const hookMarker = " hook claude"

// DefaultClaudeSettings is the user-level Claude Code settings file.
func DefaultClaudeSettings() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".claude", "settings.json")
}

// SetupClaude adds (or with remove, removes) this plugin's hook entries in
// a Claude Code settings file. Other settings and hooks are kept; running
// the setup again replaces our entries rather than duplicating them. The
// previous file is kept next to it as <file>.entire-stream.bak.
func SetupClaude(settings string, remove bool) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	// Keep the path the plugin was run as (e.g. the managed plugin bin
	// entry), not its symlink target, so a reinstall keeps hooks working.
	var doc map[string]any
	old, err := os.ReadFile(settings)
	switch {
	case errors.Is(err, os.ErrNotExist):
		doc = map[string]any{}
	case err != nil:
		return err
	default:
		if err := json.Unmarshal(old, &doc); err != nil {
			return fmt.Errorf("%s is not valid JSON; not changing it: %w", settings, err)
		}
		if doc == nil {
			doc = map[string]any{}
		}
	}
	hooks, _ := doc["hooks"].(map[string]any)
	if hooks == nil {
		hooks = map[string]any{}
	}
	ours := shellQuote(exe) + hookMarker
	removed := 0
	for event, v := range hooks {
		groups, _ := v.([]any)
		var keep []any
		for _, g := range groups {
			gm, _ := g.(map[string]any)
			entries, _ := gm["hooks"].([]any)
			var mine, others []any
			for _, h := range entries {
				hm, _ := h.(map[string]any)
				if cmd, _ := hm["command"].(string); cmd == ours || (strings.Contains(cmd, "entire-stream") && strings.HasSuffix(cmd, hookMarker)) {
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
	if !remove {
		for _, event := range claudeHookEvents {
			groups, _ := hooks[event].([]any)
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
		return err
	}
	if err := os.MkdirAll(filepath.Dir(settings), 0o700); err != nil {
		return err
	}
	if old != nil {
		_ = os.WriteFile(settings+".entire-stream.bak", old, 0o600)
	}
	tmp := fmt.Sprintf("%s.tmp-%d", settings, time.Now().UnixNano())
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, settings); err != nil {
		return err
	}
	if remove {
		fmt.Printf("removed %d entire-stream hook(s) from %s\n", removed, settings)
	} else {
		fmt.Printf("installed entire-stream hooks for %d Claude events in %s (command: %s%s)\n", len(claudeHookEvents), settings, exe, hookMarker)
		fmt.Println("running Claude sessions pick up the hooks on their next event; new sessions appear in the picker after their first hook")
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
