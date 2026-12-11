package opencode

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

const (
	// statusPending and statusRunning are a tool part's states before it
	// finished.
	statusPending = "pending"
	statusRunning = "running"
	// maxStreamID is the longest session ID entire-api takes
	// ([A-Za-z0-9._:-]{1,128}).
	maxStreamID = 128
	// childSep joins a root session's ID and a subagent's in the
	// subagent's stream ID, as Claude's subagents are named.
	childSep = ":agent:"
	// taskTool is the tool that launches a subagent, as the CLI's adapter
	// normalizes it (OpenCode 2's subagent tool too).
	taskTool = "task"
	// maxTaskRunes caps a subagent's task taken from its description or
	// prompt.
	maxTaskRunes = 200
	// formatSubagents is the stream format's tag (Transcript.FormatTag) of
	// an OpenCode session whose task calls insert subagent.spawned events
	// (Transcript.Subagents). A stream recorded before (no tag) starts
	// again once from seq 1: resumed, its later events would otherwise be
	// renumbered.
	formatSubagents = "opencode/2"
)

// launch is a task call that names a subagent session.
type launch struct {
	part   string // the tool part's ID: one call (callID may repeat)
	child  string // the subagent's OpenCode session ID, untrusted
	status string // pending, running, completed or error
}

// running is whether the call has not finished.
func (l launch) running() bool { return l.status == statusPending || l.status == statusRunning }

// snapshot is what this package reads of a normalized message snapshot.
type snapshot struct {
	Info struct {
		Role string `json:"role"`
		Time struct {
			Completed int64 `json:"completed"`
		} `json:"time"`
	} `json:"info"`
	Parts []struct {
		ID    string `json:"id"`
		Type  string `json:"type"`
		Tool  string `json:"tool"`
		State struct {
			Status   string `json:"status"`
			Metadata struct {
				SessionID string `json:"sessionId"`
			} `json:"metadata"`
		} `json:"state"`
	} `json:"parts"`
}

// launches are the task calls of a session's normalized message snapshots
// (transcript.OpenCodeSnapshotLines) that name a subagent session, in
// order, whatever their status: a running call names its subagent before
// the CLI's adapter links it (it does once the call completes).
func launches(lines [][]byte) []launch {
	var out []launch
	for _, line := range lines {
		var m snapshot
		if json.Unmarshal(line, &m) != nil {
			continue
		}
		for _, p := range m.Parts {
			if p.Type == "tool" && p.Tool == taskTool && p.ID != "" && p.State.Metadata.SessionID != "" {
				out = append(out, launch{part: p.ID, child: p.State.Metadata.SessionID, status: p.State.Status})
			}
		}
	}
	return out
}

// unfinished is whether a session's normalized snapshots show work not
// done: no message yet (a background call done before its subagent wrote
// one), a tool part pending or running, or a last message that is the
// user's (no reply yet) or an assistant's not completed. OpenCode 2's
// export of a subagent's result normalizes to a user message too: a
// session whose last message is one counts as unfinished, until its reply
// or the stuck bound (follow.go's stuckAfter).
func unfinished(lines [][]byte) bool {
	last, completed := "", false
	for _, line := range lines {
		var m snapshot
		if json.Unmarshal(line, &m) != nil || m.Info.Role == "" {
			continue
		}
		last, completed = m.Info.Role, m.Info.Time.Completed != 0
		for _, p := range m.Parts {
			if p.Type == "tool" && (p.State.Status == statusPending || p.State.Status == statusRunning) {
				return true
			}
		}
	}
	return last == "" || last == "user" || last == "assistant" && !completed
}

// exportParent is the session an export names as its parent
// (info.parentID, in OpenCode 1 and 2 exports alike); "" for none. An
// export it can't read (cut short, or stray output) is an error: it says
// nothing of the parent, and is tried again as a failed export is.
func exportParent(export []byte) (string, error) {
	var e struct {
		Info struct {
			ParentID string `json:"parentID"`
		} `json:"info"`
	}
	if err := json.Unmarshal(export, &e); err != nil {
		return "", fmt.Errorf("read the export: %w", err)
	}
	return e.Info.ParentID, nil
}

// childStreamID is the stream ID of root session root's subagent child;
// false when child isn't an OpenCode session ID, is root itself, or the ID
// would be longer than entire-api takes.
func childStreamID(root, child string) (string, bool) {
	id := root + childSep + child
	return id, ValidID(child) && child != root && len(id) <= maxStreamID
}

// launcherOf is the OpenCode session a stream ID of root's streams: root
// itself, or the subagent of root:agent:<child>; false for any other.
func launcherOf(root, stream string) (string, bool) {
	if stream == root && ValidID(root) {
		return root, true
	}
	child, ok := strings.CutPrefix(stream, root+childSep)
	if !ok {
		return "", false
	}
	if _, valid := childStreamID(root, child); !valid {
		return "", false
	}
	return child, true
}

// subagentNaming names the subagents a session of root's launches: each
// streams as root's child (a subagent's own ones too), and a task call is
// named by its subagent type and described by its description, else its
// prompt's first line.
func subagentNaming(root string) *sessionsource.SubagentNaming {
	return &sessionsource.SubagentNaming{
		ChildSessionID: func(agentID string) string {
			if id, ok := childStreamID(root, agentID); ok {
				return id
			}
			return "" // never a stream of ours
		},
		Describe: describeTask,
	}
}

// describeTask names a task call by the subagent type it asks for (else
// the tool's name) and describes it by its description (else the first
// line of its prompt).
func describeTask(toolName string, input json.RawMessage) (name, task string) {
	var in struct {
		SubagentType string `json:"subagent_type"`
		Description  string `json:"description"`
		Prompt       string `json:"prompt"`
	}
	_ = json.Unmarshal(input, &in) //nolint:errcheck // a field of another type stays empty
	name = strings.TrimSpace(in.SubagentType)
	if name == "" {
		name = toolName
	}
	task = strings.TrimSpace(in.Description)
	if task == "" {
		task, _, _ = strings.Cut(strings.TrimSpace(in.Prompt), "\n")
		task = strings.TrimSpace(task)
	}
	if runes := []rune(task); len(runes) > maxTaskRunes {
		task = string(runes[:maxTaskRunes-1]) + "…"
	}
	return name, task
}
