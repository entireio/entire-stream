package pi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// ErrSeveralRunning: Running found more than one session running the
// command.
var ErrSeveralRunning = errors.New("several Pi sessions are running the command")

const (
	// runningWithin is how recently a session's file must have been written
	// for Running to read it: Pi saves the call just before it runs it.
	runningWithin = 10 * time.Minute
	// maxRunningReads bounds the files Running reads, newest first.
	maxRunningReads = 16
	// maxLastEntry bounds the tail Running reads for a file's last entry
	// (the call's message holds the model's thinking too).
	maxLastEntry = 4 << 20
)

// Running is the session of the checkout that is running command now:
// the one whose file's last entry is a bash tool call, not yet answered,
// whose command contains command. Pi saves the call before it runs it, so
// a command Pi runs finds its own session this way. It fails with
// ErrUnknownSession when no session is, and ErrSeveralRunning when more
// than one is.
func Running(cfg Config, command string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	files, err := scan(cfg, true)
	if err != nil {
		return Session{}, err
	}
	slices.SortFunc(files, func(a, b sessionFile) int { return b.info.ModTime().Compare(a.info.ModTime()) })
	repo := newCheckout(cfg.Repo)
	var found []Session
	for i, f := range files {
		if i == maxRunningReads || time.Since(f.info.ModTime()) > runningWithin {
			break
		}
		if !runsCommand(f, command) {
			continue
		}
		ok, h, err := f.store.present(f.name)
		if !ok || err != nil || !repo.contains(h.CWD) {
			continue
		}
		found = append(found, Session{ID: h.ID, CWD: h.CWD, Dir: h.CWD, File: filepath.Join(f.store.dir, f.name), store: f.store, name: f.name})
	}
	switch len(found) {
	case 0:
		return Session{}, fmt.Errorf("pi: %w running %q", ErrUnknownSession, command)
	case 1:
		return found[0], nil
	default:
		return Session{}, fmt.Errorf("pi: %w (%q)", ErrSeveralRunning, command)
	}
}

// runsCommand reports whether f's last entry is an assistant message whose
// tool calls include a bash call whose command contains command.
func runsCommand(f sessionFile, command string) bool {
	file, err := f.store.openRead(f.name)
	if err != nil {
		return false
	}
	defer file.Close()
	size := f.info.Size()
	start := max(size-maxLastEntry, 0)
	tail := make([]byte, size-start)
	if _, err := file.ReadAt(tail, start); err != nil && !errors.Is(err, io.EOF) {
		return false
	}
	tail = bytes.TrimRight(tail, "\n")
	if i := bytes.LastIndexByte(tail, '\n'); i >= 0 {
		tail = tail[i+1:]
	}
	var entry struct {
		Type    string `json:"type"`
		Message struct {
			Role    string        `json:"role"`
			Content []contentPart `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(tail, &entry) != nil || entry.Type != "message" || entry.Message.Role != "assistant" {
		return false
	}
	return slices.ContainsFunc(entry.Message.Content, func(c contentPart) bool {
		return c.Type == "toolCall" && c.Name == "bash" && strings.Contains(c.Arguments.Command, command)
	})
}

// contentPart is a part of a message's content, as far as Running reads
// it: a tool call's name and its bash command.
type contentPart struct {
	Type      string `json:"type"`
	Name      string `json:"name"`
	Arguments struct {
		Command string `json:"command"`
	} `json:"arguments"`
}
