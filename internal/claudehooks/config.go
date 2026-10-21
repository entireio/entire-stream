// Package claudehooks installs only this observer's hooks into Claude's local,
// uncommitted settings. It is independent of Entire's checkpoint integration.
package claudehooks

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

const SettingsPath = ".claude/settings.local.json"
const Command = "entire stream hook"

var events = []string{"SessionStart", "UserPromptSubmit", "Stop", "StopFailure", "SessionEnd", "SubagentStart", "SubagentStop"}

type rawObject = map[string]json.RawMessage

func object(data []byte) (rawObject, error) {
	var m rawObject
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode settings object: %w", err)
	}
	if m == nil {
		return nil, errors.New("expected a JSON object, not null")
	}
	return m, nil
}

func parse(data []byte) (rawObject, rawObject, error) {
	if len(data) == 0 {
		data = []byte("{}")
	}
	root, err := object(data)
	if err != nil {
		return nil, nil, fmt.Errorf("decode local settings: %w", err)
	}
	hooks := rawObject{}
	if raw, ok := root["hooks"]; ok {
		hooks, err = object(raw)
		if err != nil {
			return nil, nil, fmt.Errorf("decode hooks: %w", err)
		}
	}
	return root, hooks, nil
}

func owned(raw json.RawMessage) bool {
	var h struct {
		Type    string `json:"type"`
		Command string `json:"command"`
	}
	return json.Unmarshal(raw, &h) == nil && h.Type == "command" && h.Command == Command
}

// strip removes only our exact command, including from shared matcher groups.
// All unknown fields on other commands and on surviving groups are retained.
func strip(raw json.RawMessage) (json.RawMessage, int, error) {
	var groups []json.RawMessage
	if err := json.Unmarshal(raw, &groups); err != nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, 0, errors.New("hook event must be an array")
	}
	kept := make([]json.RawMessage, 0, len(groups))
	removed := 0
	for _, g := range groups {
		group, err := object(g)
		if err != nil {
			return nil, 0, err
		}
		var entries []json.RawMessage
		if err := json.Unmarshal(group["hooks"], &entries); err != nil || entries == nil {
			return nil, 0, errors.New("matcher hooks must be an array")
		}
		rest := make([]json.RawMessage, 0, len(entries))
		n := 0
		for _, entry := range entries {
			if owned(entry) {
				n++
			} else {
				rest = append(rest, entry)
			}
		}
		removed += n
		if n == 0 {
			kept = append(kept, g)
			continue
		}
		if len(rest) == 0 {
			continue
		}
		group["hooks"], err = json.Marshal(rest)
		if err != nil {
			return nil, 0, fmt.Errorf("encode remaining hooks: %w", err)
		}
		updated, err := json.Marshal(group)
		if err != nil {
			return nil, 0, fmt.Errorf("encode hook group: %w", err)
		}
		kept = append(kept, updated)
	}
	out, err := json.Marshal(kept)
	if err != nil {
		return nil, 0, fmt.Errorf("encode retained groups: %w", err)
	}
	return out, removed, nil
}

func desiredGroup() json.RawMessage {
	return json.RawMessage(`{"matcher":"","hooks":[{"type":"command","command":"entire stream hook","timeout":2}]}`)
}

// Merge is pure: callers handle consent, git locality and atomic file writes.
func Merge(data []byte, install bool) ([]byte, error) {
	root, hooks, err := parse(data)
	if err != nil {
		return nil, err
	}
	removed := 0
	for event, raw := range hooks {
		updated, n, err := strip(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", event, err)
		}
		if n > 0 {
			if bytes.Equal(updated, []byte("[]")) {
				delete(hooks, event)
			} else {
				hooks[event] = updated
			}
		}
		removed += n
	}
	if !install && removed == 0 {
		return data, nil
	}
	if install {
		for _, event := range events {
			var groups []json.RawMessage
			if raw := hooks[event]; raw != nil {
				if err := json.Unmarshal(raw, &groups); err != nil {
					return nil, fmt.Errorf("decode existing groups: %w", err)
				}
			}
			groups = append(groups, desiredGroup())
			hooks[event], err = json.Marshal(groups)
			if err != nil {
				return nil, fmt.Errorf("encode event hooks: %w", err)
			}
		}
	}
	if len(hooks) == 0 {
		delete(root, "hooks")
	} else {
		root["hooks"], err = json.Marshal(hooks)
		if err != nil {
			return nil, fmt.Errorf("encode settings hooks: %w", err)
		}
	}
	out, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode merged settings: %w", err)
	}
	return append(out, '\n'), nil
}

func complete(data []byte) (bool, error) {
	_, hooks, err := parse(data)
	if err != nil {
		return false, err
	}
	// Validate all events before deciding installation is safe.
	for _, raw := range hooks {
		if _, _, err := strip(raw); err != nil {
			return false, err
		}
	}
	for _, event := range events {
		raw, ok := hooks[event]
		if !ok {
			return false, nil
		}
		var groups []struct {
			Matcher string            `json:"matcher"`
			Hooks   []json.RawMessage `json:"hooks"`
		}
		if err := json.Unmarshal(raw, &groups); err != nil {
			return false, fmt.Errorf("decode installed hooks: %w", err)
		}
		count := 0
		for _, g := range groups {
			if g.Matcher != "" {
				continue
			}
			for _, h := range g.Hooks {
				if owned(h) {
					count++
				}
			}
		}
		if count != 1 {
			return false, nil
		}
	}
	return true, nil
}
