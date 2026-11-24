package main

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"unicode"

	"gopkg.in/yaml.v3"
)

// pluginMetadata is the part of entire-plugin.yml the Entire CLI reads when
// it installs or upgrades the plugin from its repository (from the
// repository's root at the release tag).
type pluginMetadata struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
	AgentHelp   bool   `yaml:"agent_help"`
}

// entire-plugin.yml stays installable: a value the CLI can't decode fails
// the whole install (agent_help quoted as "true" is a string, not a
// boolean), a name the CLI won't list hides the plugin, and a description
// it won't show is dropped from `entire agent-help`.
func TestPluginMetadata(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../entire-plugin.yml")
	if err != nil {
		t.Fatal(err)
	}
	meta, err := decodePluginMetadata(data)
	if err != nil {
		t.Fatalf("the CLI can't decode entire-plugin.yml: %v", err)
	}
	if meta.Name != "stream" {
		t.Errorf("name = %q, want stream (entire stream ...)", meta.Name)
	}
	if !regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`).MatchString(meta.Name) {
		t.Errorf("name %q isn't one the CLI lists", meta.Name)
	}
	if !meta.AgentHelp {
		t.Error("agent_help isn't true: `entire agent-help` won't point agents at `entire agent-help stream`")
	}
	if err := checkDescription(meta.Description); err != nil {
		t.Error(err)
	}
}

// The checks reject what the CLI rejects.
func TestPluginMetadataChecks(t *testing.T) {
	t.Parallel()
	if _, err := decodePluginMetadata([]byte("name: stream\nagent_help: \"true\"\n")); err == nil {
		t.Error(`agent_help: "true" decoded; the CLI fails the install on it`)
	}
	for _, d := range []string{
		"",
		strings.Repeat("x", 101),
		"two\nlines",
		"a\ttab",
		"no\u00a0break",
		"zero\u200bwidth",
		"variation\ufe0fselector",
		"hangul\u3164filler",
		"halfwidth\uffa0filler",
	} {
		if checkDescription(d) == nil {
			t.Errorf("description %q passed; the CLI drops or cuts it", d)
		}
	}
	if err := checkDescription("Check a teammate's live session (files, tasks) — 100% read-only"); err != nil {
		t.Errorf("a plain description failed: %v", err)
	}
}

func decodePluginMetadata(data []byte) (pluginMetadata, error) {
	var meta pluginMetadata
	err := yaml.Unmarshal(data, &meta)
	return meta, err
}

// checkDescription applies the CLI's rule for the line `entire agent-help`
// shows: one line, only letters, numbers, punctuation, symbols and plain
// spaces, and not the Hangul fillers (letters that show blank), or the CLI
// drops it; and at most 100 characters, or the CLI cuts it to 99 and "…".
func checkDescription(d string) error {
	if strings.TrimSpace(d) == "" {
		return errors.New("description is empty")
	}
	if n := len([]rune(d)); n > 100 {
		return fmt.Errorf("description is %d characters; the CLI cuts it past 100", n)
	}
	for _, r := range d {
		hangulFiller := r == '\u115f' || r == '\u1160' || r == '\u3164' || r == '\uffa0'
		if hangulFiller || (r != ' ' && !unicode.In(r, unicode.L, unicode.N, unicode.P, unicode.S)) {
			return fmt.Errorf("description has %U, for which the CLI drops it", r)
		}
	}
	return nil
}
