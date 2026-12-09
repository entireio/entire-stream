package claude

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"github.com/entireio/entire-stream/internal/localfs"
)

// maxWindowRecord bounds the read of a window record.
const maxWindowRecord = 64 << 10

// WindowRecord is what Claude Code records about one of its processes, in
// sessions/<pid>.json under its home: the session it runs (it follows
// /clear), its kind ("interactive", "bg") and how it was started
// ("cli": the terminal; "sdk-cli": `claude -p` and the SDK).
type WindowRecord struct {
	SessionID  string `json:"sessionId"`
	Kind       string `json:"kind"`
	Entrypoint string `json:"entrypoint"`
}

// Interactive reports whether the record is a session someone types into
// in the terminal or in the local Claude Desktop Code view.
func (r WindowRecord) Interactive() bool {
	return r.Kind == "interactive" && (r.Entrypoint == "cli" || (r.Entrypoint == "claude-desktop" && r.SessionID != ""))
}

// ReadWindowRecord is Claude Code's record of process pid under home; ok is
// false when there is none (an older Claude writes none).
func ReadWindowRecord(home string, pid int) (rec WindowRecord, ok bool, err error) {
	root, err := os.OpenRoot(filepath.Join(home, "sessions"))
	if errors.Is(err, fs.ErrNotExist) {
		return WindowRecord{}, false, nil
	}
	if err != nil {
		return WindowRecord{}, false, fmt.Errorf("open Claude's sessions folder: %w", err)
	}
	defer root.Close()
	f, err := localfs.OpenRead(root, strconv.Itoa(pid)+".json")
	if errors.Is(err, fs.ErrNotExist) {
		return WindowRecord{}, false, nil
	}
	if err != nil {
		return WindowRecord{}, false, fmt.Errorf("open Claude's record of process %d: %w", pid, err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxWindowRecord))
	if err != nil {
		return WindowRecord{}, false, fmt.Errorf("read Claude's record of process %d: %w", pid, err)
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return WindowRecord{}, false, fmt.Errorf("parse the record of Claude process %d: %w", pid, err)
	}
	return rec, true, nil
}
