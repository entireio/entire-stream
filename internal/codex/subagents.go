package codex

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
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
// agent path, else the tool's name).
func subagentNaming(root string) *sessionsource.SubagentNaming {
	return &sessionsource.SubagentNaming{
		ChildSessionID: func(thread string) string { return childSessionID(root, thread) },
		Describe:       describeSpawn,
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
	off  int64           // bytes read, always up to a newline
	seen map[string]bool // the threads named so far
}

// update reads the file's (opened with open) complete lines from where the
// last update stopped and returns the subagents they spawn that no earlier
// line named, in order. A line longer than maxSpawnLine is skipped; a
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
	if s.seen == nil {
		s.seen = map[string]bool{}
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
				for _, sp := range spawnedThreads(line) {
					if !s.seen[sp.thread] {
						s.seen[sp.thread] = true
						found = append(found, sp)
					}
				}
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
