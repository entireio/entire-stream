package codex

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

const (
	// maxStreamID is the longest session ID entire-api takes
	// ([A-Za-z0-9._:-]{1,128}).
	maxStreamID = 128
	// childSep joins a root session's ID and a subagent's thread ID in the
	// subagent's stream ID, as Claude's and OpenCode's subagents are named.
	childSep = ":agent:"
	// maxSpawnLine bounds a rollout line spawnScan reads, its newline
	// included: a spawn record is a few hundred bytes, while other lines
	// (the tools on offer, a long output) can run to megabytes.
	maxSpawnLine = 1 << 20
)

// childSessionID is the stream ID of root session root's subagent thread
// (a subagent's own subagents are root's children too), or "" when thread
// isn't a Codex thread ID, is root itself, or the ID would be longer than
// entire-api takes.
func childSessionID(root, thread string) string {
	id := root + childSep + thread
	if !ValidID(thread) || thread == root || len(id) > maxStreamID {
		return ""
	}
	return id
}

// subagentNaming names the subagents a session of root's spawns: each
// streams as root's child, and a spawn is named by its task name (else its
// agent path, else the tool's name). A child is spawned once, by the first
// call naming it: Codex names it again in each later call that interacts
// with it, and its card stays on the spawn.
func subagentNaming(root string) *sessionsource.SubagentNaming {
	return &sessionsource.SubagentNaming{
		ChildSessionID: func(thread string) string { return childSessionID(root, thread) },
		Describe:       describeSpawn,
		OnePerChild:    true,
	}
}

// describeSpawn names a Codex tool call: a spawn_agent call by its
// task_name (the response path's arguments), else its agent_path (the item
// path's input, "/root/<task_name>"), else the tool's name. Its task is
// always empty: the one argument that says what the subagent is asked to
// do, message, is encrypted in the rollouts of Codex's own model provider,
// and a plain string can't be told from an encrypted one by its shape, so
// it is never shown.
func describeSpawn(toolName string, input json.RawMessage) (name, task string) {
	var in struct {
		TaskName  string `json:"task_name"`
		AgentPath string `json:"agent_path"`
	}
	_ = json.Unmarshal(input, &in) //nolint:errcheck // a field of another type stays empty
	for _, n := range []string{in.TaskName, in.AgentPath, toolName} {
		if n = strings.TrimSpace(n); n != "" {
			return n, ""
		}
	}
	return "", ""
}

// spawn is a subagent a rollout line names as spawned.
type spawn struct {
	thread string    // the subagent's thread ID
	at     time.Time // the line's timestamp; zero when it has none
}

// subagentActivity is the item type of Codex's spawn records.
var subagentActivity = []byte(`"SubAgentActivity"`)

// spawnedThreads are the subagents a rollout line names as spawned (one at
// most). Codex (0.172 to 0.176, on the item and the response path alike)
// writes one record per spawn: an event_msg line whose payload is an
// item_completed of a SubAgentActivity item, kind "started", whose
// agent_thread_id is the subagent's thread. Its later "completed" record
// names the same thread and is no spawn. Only the line's own fields are
// read, so a line quoting a record in its text names nothing, and only a
// valid thread ID is named.
func spawnedThreads(line []byte) []spawn {
	if !bytes.Contains(line, subagentActivity) {
		return nil
	}
	var l struct {
		Timestamp string `json:"timestamp"`
		Type      string `json:"type"`
		Payload   struct {
			Type string `json:"type"`
			Item struct {
				Type          string `json:"type"`
				Kind          string `json:"kind"`
				AgentThreadID string `json:"agent_thread_id"`
			} `json:"item"`
		} `json:"payload"`
	}
	if json.Unmarshal(line, &l) != nil || l.Type != eventMsg || l.Payload.Type != "item_completed" {
		return nil
	}
	it := l.Payload.Item
	if it.Type != "SubAgentActivity" || it.Kind != "started" || !ValidID(it.AgentThreadID) {
		return nil
	}
	at, err := time.Parse(time.RFC3339Nano, l.Timestamp)
	if err != nil {
		at = time.Time{}
	}
	return []spawn{{thread: it.AgentThreadID, at: at}}
}

// spawnScan finds the subagents one rollout file spawns, reading each
// complete line once as the file grows.
type spawnScan struct {
	off int64 // bytes read, always up to a newline
}

// update reads the file's (opened with open) complete lines from where the
// last update stopped and returns the subagents they spawn, in order (a
// thread restated, or named again after a rewrite, is returned again: the
// follower knows its children). A line longer than maxSpawnLine is skipped; a
// partial last line is read again once complete; a file rewritten shorter
// is read from its start.
func (s *spawnScan) update(open func() (*os.File, error)) ([]spawn, error) {
	f, err := open()
	if err != nil {
		return nil, fmt.Errorf("codex: read the session's subagents: %w", err)
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.Size() < s.off { // rewritten: read it again
		s.off = 0
	}
	if _, err := f.Seek(s.off, io.SeekStart); err != nil {
		return nil, fmt.Errorf("codex: read the session's subagents: %w", err)
	}
	r := bufio.NewReaderSize(f, 64*1024)
	var found []spawn
	var line []byte // the line so far, unless it passed maxSpawnLine
	var n int64     // the line's bytes so far
	for {
		part, err := r.ReadSlice('\n')
		n += int64(len(part))
		if n <= maxSpawnLine {
			line = append(line, part...)
		}
		if err == nil { // a complete line
			if n <= maxSpawnLine {
				found = append(found, spawnedThreads(line)...)
			}
			s.off += n
			line, n = line[:0], 0
			continue
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) { // a partial line is read again when complete
			return found, nil
		}
		return found, fmt.Errorf("codex: read the session's subagents: %w", err)
	}
}

// errChildRefused: a spawned subagent's rollout can't be streamed as the
// launcher's child (it names another session or parent, isn't a
// subagent's, or can't be read); never looked for again.
var errChildRefused = errors.New("not streaming the Codex subagent")

// locateChild finds the first rollout file of subagent thread, which
// thread launcher spawned (at spawned, the spawn line's time, zero when
// unknown). It looks in the subagent's own day folder, from the time its
// ID holds (a UUIDv7), else around spawned, and the next day's, never
// walking from the launcher's day (a resumed session can spawn weeks
// later) and never through a link. The file's session_meta must name
// thread, a subagent's, spawned by launcher. The first file by the name
// found is the one: a link or another non-regular file by it is refused.
//
// Every error wraps either ErrUnknownSession (look again later: the file
// or its session_meta isn't written yet, or a day folder can't be listed
// for now) or errChildRefused (never look again).
func locateChild(cfg Config, thread string, spawned time.Time, launcher string) (Rollout, error) {
	if !ValidID(thread) {
		return Rollout{}, fmt.Errorf("codex: %w %q: %w", errChildRefused, thread, ErrInvalidID)
	}
	if !ValidID(launcher) || launcher == thread {
		return Rollout{}, fmt.Errorf("codex: %w %s: its launcher %q is not another Codex thread", errChildRefused, thread, printable(launcher))
	}
	var days []string
	if at, ok := idTime(thread); ok {
		days = []string{dayFolder(at), dayFolder(at.AddDate(0, 0, 1))}
	} else if !spawned.IsZero() {
		// The rollout may be named just before the spawn line's time.
		at := spawned.Local()
		days = []string{dayFolder(at.AddDate(0, 0, -1)), dayFolder(at), dayFolder(at.AddDate(0, 0, 1))}
	} else {
		return Rollout{}, fmt.Errorf("codex: %w %s: neither its ID nor its spawn line tells when it began", errChildRefused, thread)
	}
	for _, day := range days {
		entries, err := readDayFolder(cfg.CodexHome, day)
		if err != nil {
			return Rollout{}, listError(thread, err)
		}
		for _, e := range entries {
			if firstFileID(e.Name()) != thread {
				continue
			}
			if !e.Type().IsRegular() {
				path := filepath.Join(cfg.CodexHome, rolloutsFolder, filepath.FromSlash(day), e.Name())
				return Rollout{}, fmt.Errorf("codex: %w %s: %s is not a regular file", errChildRefused, thread, printable(path))
			}
			return checkChild(cfg, thread, launcher, day, e.Name())
		}
	}
	return Rollout{}, fmt.Errorf("codex: %w %s: its rollout isn't written yet", ErrUnknownSession, thread)
}

// listError is locateChild's error for a day folder it can't list: a
// folder of more entries than it reads, or a link (localfs refuses one
// with an error of its own, not the system's), is refused; the system's
// errors (a folder unreadable for now, too many open files) are looked at
// again.
func listError(thread string, err error) error {
	var sys *fs.PathError
	if errors.Is(err, errTooManyEntries) || !errors.As(err, &sys) {
		return fmt.Errorf("%w %s: %w", errChildRefused, thread, err)
	}
	return fmt.Errorf("%w %s: %w", ErrUnknownSession, thread, err)
}

// checkChild verifies the rollout name in day folder day is subagent
// thread's, spawned by launcher (see locateChild).
func checkChild(cfg Config, thread, launcher, day, name string) (Rollout, error) {
	path := filepath.Join(cfg.CodexHome, rolloutsFolder, filepath.FromSlash(day), name)
	meta, err := readRolloutMeta(cfg.CodexHome, day, name)
	switch {
	case errors.Is(err, ErrUnknownSession): // session_meta not written yet
		return Rollout{}, fmt.Errorf("codex: subagent %s: %w", thread, err)
	case errors.Is(err, fs.ErrNotExist): // removed since listed
		return Rollout{}, fmt.Errorf("codex: %w %s: its rollout isn't written yet", ErrUnknownSession, thread)
	case err != nil:
		return Rollout{}, fmt.Errorf("codex: %w %s: %s: %w", errChildRefused, thread, printable(path), err)
	case meta.ID != thread:
		return Rollout{}, fmt.Errorf("codex: %w %s: %s names session %q", errChildRefused, thread, printable(path), printable(meta.ID))
	case !meta.subagent():
		return Rollout{}, fmt.Errorf("codex: %w %s: %s is not a subagent's", errChildRefused, thread, printable(path))
	case meta.parent() != launcher:
		return Rollout{}, fmt.Errorf("codex: %w %s: %s was spawned by %q, not %s", errChildRefused, thread, printable(path), printable(meta.parent()), launcher)
	}
	return Rollout{ID: thread, Path: path, CWD: meta.CWD}, nil
}
