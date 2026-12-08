package agentguide

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// writeSettings writes .entire/settings.json (and settings.local.json when
// local isn't empty) in a new repository folder and returns it.
func writeSettings(t *testing.T, shared, local string) string {
	t.Helper()
	repo := t.TempDir()
	if shared == "" && local == "" {
		return repo
	}
	if err := os.Mkdir(filepath.Join(repo, ".entire"), 0o755); err != nil {
		t.Fatal(err)
	}
	if shared != "" {
		if err := os.WriteFile(filepath.Join(repo, SettingsFile), []byte(shared), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if local != "" {
		if err := os.WriteFile(filepath.Join(repo, localSettingsFile), []byte(local), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return repo
}

// readSettingsFile is the repository's SettingsFile as text.
func readSettingsFile(t *testing.T, repo string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repo, SettingsFile))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

const (
	intentOnJSON = `{"session_intent": true}`
	notJSON      = `{"enabled": tru`
)

// The state follows the CLI's merge: either file turns it on, and the local
// file's own value wins over the shared one.
func TestReadIntent(t *testing.T) {
	for name, tt := range map[string]struct {
		shared, local string
		want          IntentState
	}{
		"no settings":            {"", "", IntentNoSettings},
		"off by default":         {`{"enabled": true}`, "", IntentOff},
		"on":                     {`{"enabled": true, "session_intent": true}`, "", IntentOn},
		"on locally":             {`{"enabled": true}`, intentOnJSON, IntentOn},
		"local turns shared off": {intentOnJSON, `{"session_intent": false}`, IntentOffLocally},
		"local without the key":  {intentOnJSON, `{"telemetry": false}`, IntentOn},
		"only a local file":      {"", intentOnJSON, IntentNoSettings},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := ReadIntent(writeSettings(t, tt.shared, tt.local))
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("ReadIntent = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestReadIntentRejectsBadSettings(t *testing.T) {
	for name, shared := range map[string]string{
		"not JSON":    notJSON,
		"not object":  `[1]`,
		"not boolean": `{"session_intent": "yes"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ReadIntent(writeSettings(t, shared, "")); err == nil {
				t.Fatal("ReadIntent accepted bad settings")
			}
		})
	}
}

// TurnOnIntent adds or flips only the session_intent key: the file's other
// keys, their order, its indentation and line endings stay as they were.
func TestTurnOnIntent(t *testing.T) {
	for name, tt := range map[string]struct{ before, after string }{
		"adds the key": {
			"{\n  \"enabled\": true,\n  \"telemetry\": false\n}\n",
			"{\n  \"enabled\": true,\n  \"telemetry\": false,\n  \"session_intent\": true\n}\n",
		},
		"keeps four-space indentation": {
			"{\n    \"enabled\": true\n}",
			"{\n    \"enabled\": true,\n    \"session_intent\": true\n}",
		},
		"keeps CRLF": {
			"{\r\n  \"enabled\": true\r\n}\r\n",
			"{\r\n  \"enabled\": true,\r\n  \"session_intent\": true\r\n}\r\n",
		},
		"empty object": {
			"{}\n",
			"{\n  \"session_intent\": true\n}\n",
		},
		"flips false": {
			"{\n  \"session_intent\": false,\n  \"enabled\": true\n}\n",
			"{\n  \"session_intent\": true,\n  \"enabled\": true\n}\n",
		},
		"key text inside a string untouched": {
			"{\n  \"note\": \"\\\"session_intent\\\": false\",\n  \"session_intent\": false\n}\n",
			"{\n  \"note\": \"\\\"session_intent\\\": false\",\n  \"session_intent\": true\n}\n",
		},
		"nested object untouched": {
			"{\n  \"checkpoints\": {\n    \"primary\": {\"type\": \"git-refs\"}\n  }\n}\n",
			"{\n  \"checkpoints\": {\n    \"primary\": {\"type\": \"git-refs\"}\n  },\n  \"session_intent\": true\n}\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			repo := writeSettings(t, tt.before, "")
			change, err := TurnOnIntent(repo)
			if err != nil {
				t.Fatal(err)
			}
			if change.Path != SettingsFile {
				t.Fatalf("change = %+v, want %s", change, SettingsFile)
			}
			got, err := os.ReadFile(filepath.Join(repo, SettingsFile))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.after {
				t.Fatalf("settings =\n%q\nwant\n%q", got, tt.after)
			}
			if state, err := ReadIntent(repo); err != nil || state != IntentOn {
				t.Fatalf("after TurnOnIntent: ReadIntent = %v, %v", state, err)
			}
		})
	}
}

func TestTurnOnIntentAlreadyOnChangesNothing(t *testing.T) {
	before := "{\n  \"session_intent\": true\n}\n"
	repo := writeSettings(t, before, "")
	change, err := TurnOnIntent(repo)
	if err != nil {
		t.Fatal(err)
	}
	if change != (Change{}) {
		t.Fatalf("change = %+v, want none", change)
	}
	if got := readSettingsFile(t, repo); got != before {
		t.Fatalf("settings changed to %q", got)
	}
}

// TurnOnIntent never creates Entire's settings (a repository without them
// isn't set up for Entire, so its agents record nothing) and refuses a file
// it can't edit safely.
func TestTurnOnIntentRefuses(t *testing.T) {
	for name, shared := range map[string]string{
		"no settings":       "",
		"settings not JSON": notJSON,
		"not boolean":       `{"session_intent": "yes"}`,
		"key nested too":    "{\n  \"agents\": {\"session_intent\": false},\n  \"session_intent\": false\n}\n",
	} {
		t.Run(name, func(t *testing.T) {
			repo := writeSettings(t, shared, "")
			if _, err := TurnOnIntent(repo); err == nil {
				t.Fatal("TurnOnIntent succeeded")
			}
			if shared == "" {
				if _, err := os.Stat(filepath.Join(repo, SettingsFile)); !os.IsNotExist(err) {
					t.Fatalf("settings file created: %v", err)
				}
				return
			}
			if got := readSettingsFile(t, repo); got != shared {
				t.Fatalf("settings changed to %q", got)
			}
		})
	}
}

func TestTurnOnIntentRefusesALink(t *testing.T) {
	repo := writeSettings(t, `{"enabled": true}`, "")
	target := filepath.Join(repo, ".entire", "real.json")
	if err := os.Rename(filepath.Join(repo, SettingsFile), target); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real.json", filepath.Join(repo, SettingsFile)); err != nil {
		t.Skip("no symlinks here:", err)
	}
	if _, err := TurnOnIntent(repo); err == nil {
		t.Fatal("TurnOnIntent wrote through a link")
	}
	var v map[string]any
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal(data, &v) != nil || v["session_intent"] != nil {
		t.Fatalf("link target changed: %s", data)
	}
}
