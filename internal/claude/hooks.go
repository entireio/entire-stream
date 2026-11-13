package claude

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
)

// Bounds of what HooksOff reads.
const (
	// maxSettingsBytes bounds what is read of one Claude settings file.
	maxSettingsBytes = 1 << 20
	// maxDropIns bounds the managed drop-in documents read.
	maxDropIns = 64
)

// managedSettingsDir is the folder of an organization's managed settings,
// which override every other, by operating system (Claude Code 2.1.322):
// managed-settings.json and the drop-ins in managed-settings.d/.
var managedSettingsDir = map[string]string{
	"darwin": "/Library/Application Support/ClaudeCode",
	"linux":  "/etc/claude-code",
}

// HooksOff says why Claude won't run hooks passed on its command line
// (--settings), or "" when nothing read says so: the managed settings
// disable all hooks or allow only managed ones, or the user's settings in
// the Claude home disable all hooks. It only reads, and only files: the
// MDM profiles and server-managed settings are not checked. An unreadable
// file says nothing.
func HooksOff(cfg Config) string {
	return hooksOff(managedSettingsDir[runtime.GOOS], filepath.Join(cfg.ClaudeHome, "settings.json"))
}

func hooksOff(managedDir, user string) string {
	if managedDir != "" {
		// Claude merges the documents in order, a later value winning; the
		// message names the document that set the value that stands.
		var off, only struct {
			on  bool
			doc string
		}
		for _, path := range managedDocuments(managedDir) {
			var m struct {
				DisableAllHooks       *bool `json:"disableAllHooks"`
				AllowManagedHooksOnly *bool `json:"allowManagedHooksOnly"`
			}
			if !readSettings(path, &m) {
				continue
			}
			if m.DisableAllHooks != nil {
				off.on, off.doc = *m.DisableAllHooks, path
			}
			if m.AllowManagedHooksOnly != nil {
				only.on, only.doc = *m.AllowManagedHooksOnly, path
			}
		}
		switch {
		case off.on:
			return "Claude's managed settings (" + off.doc + ") disable all hooks"
		case only.on:
			return "Claude's managed settings (" + only.doc + ") allow only managed hooks"
		}
	}
	var u struct {
		DisableAllHooks bool `json:"disableAllHooks"`
	}
	if readSettings(user, &u) && u.DisableAllHooks {
		return "Claude's settings (" + user + ") disable all hooks"
	}
	return ""
}

// managedDocuments is the managed settings file of dir, then its drop-ins
// (managed-settings.d/*.json, not hidden, in name order), as Claude Code
// reads them; at most maxDropIns drop-ins, the later ones unread.
func managedDocuments(dir string) []string {
	docs := []string{filepath.Join(dir, "managed-settings.json")}
	dropIns := filepath.Join(dir, "managed-settings.d")
	entries, err := os.ReadDir(dropIns)
	if err != nil {
		return docs
	}
	for _, e := range entries {
		if len(docs) > maxDropIns {
			break
		}
		if n := e.Name(); strings.HasSuffix(n, ".json") && !strings.HasPrefix(n, ".") {
			docs = append(docs, filepath.Join(dropIns, n))
		}
	}
	return docs
}

// readSettings decodes the JSON settings file path into v; false when it
// is missing, not a regular file (a FIFO would block the open), too large
// or malformed.
func readSettings(path string, v any) bool {
	// Opened without blocking (a FIFO would block the start), then refused
	// unless it is a regular file: no gap between the check and the open.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0) //nolint:gosec // Claude's own settings files, read only
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSettingsBytes+1))
	if err != nil || len(data) > maxSettingsBytes {
		return false
	}
	return json.Unmarshal(data, v) == nil
}
