package stream

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/entireio/entire-stream/internal/streamobserver"
)

// ListRow is one discovered session in `entire stream list`.
type ListRow struct {
	Provider string
	ID       string
	Project  string
	State    string
	Updated  time.Time
	Action   string
}

// ClaudeSource locates the Claude transcripts to list: main's checkout and
// Claude home conventions, resolved by the caller. Err reports why they
// could not be resolved (the Codex rows are still listed).
type ClaudeSource struct {
	Home, Repo string
	Err        error
}

// List prints the sessions both providers expose, read-only: it installs
// no hooks, starts no capture and subscribes to nothing. A provider that
// cannot be read is reported and the other is still listed.
func List(ctx context.Context, w io.Writer, claude ClaudeSource) {
	w = safeWriter{w} // thread names and previews are session content
	var rows []ListRow
	var notes []string
	codex, err := codexRows(ctx)
	if err != nil {
		notes = append(notes, "codex: "+err.Error())
	}
	rows = append(rows, codex...)
	cl, err := claudeRows(claude)
	if err != nil {
		notes = append(notes, "claude: "+err.Error())
	}
	rows = append(rows, cl...)
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Updated.After(rows[j].Updated) })
	printRows(w, rows)
	for _, n := range notes {
		fmt.Fprintln(w, "note:", n)
	}
}

func printRows(w io.Writer, rows []ListRow) {
	if len(rows) == 0 {
		fmt.Fprintln(w, "No sessions found.")
		return
	}
	for _, r := range rows {
		state := r.State
		if !r.Updated.IsZero() {
			state += ", " + ago(r.Updated)
		}
		fmt.Fprintf(w, "%-6s %s\n  project  %s\n  state    %s\n  action   %s\n\n", r.Provider, r.ID, firstNonEmpty(r.Project, "(unknown)"), state, r.Action)
	}
}

// claudeRows lists the selected checkout's Claude transcripts. A transcript
// says nothing about whether its session is running.
func claudeRows(src ClaudeSource) ([]ListRow, error) {
	if src.Err != nil {
		return nil, src.Err
	}
	ts, err := streamobserver.Transcripts(src.Home, src.Repo)
	if err != nil {
		return nil, fmt.Errorf("list transcripts: %w", err)
	}
	rows := make([]ListRow, 0, len(ts))
	for _, t := range ts {
		rows = append(rows, ListRow{Provider: providerClaude, ID: t.SessionID, Project: src.Repo, Updated: t.Modified,
			State:  "transcript found; running state unknown",
			Action: "use `entire stream` and its printed opt-in instructions (attaching by ID is not supported)"})
	}
	return rows, nil
}

// codexRows lists the threads loaded in the shared daemon, roots with their
// attachment command and subagents with the root that streams them.
func codexRows(ctx context.Context) ([]ListRow, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	info, err := codexDaemon(ctx)
	if err != nil {
		return nil, err
	}
	c, err := dialCodex(ctx, info.SocketPath, nil)
	if err != nil {
		return nil, err
	}
	defer c.close()
	if err := c.initialize(ctx); err != nil {
		return nil, err
	}
	loaded, err := codexLoaded(ctx, c)
	if err != nil {
		return nil, err
	}
	threads := map[string]codexThread{}
	for id := range loaded {
		t, err := readThread(ctx, c, id)
		if err != nil {
			t = codexThread{ID: id}
		}
		threads[id] = t
	}
	rows := make([]ListRow, 0, len(threads))
	for id, t := range threads {
		r := ListRow{Provider: providerCodex, ID: id, Project: t.Cwd, State: firstNonEmpty(codexState(t.Status.Type, t.Status.ActiveFlags), t.Status.Type, "loaded")}
		if t.UpdatedAt > 0 {
			r.Updated = time.Unix(t.UpdatedAt, 0)
		}
		if title := firstNonEmpty(t.Name, t.Preview); title != "" {
			r.State += " — " + oneLine(title, 60)
		}
		if t.ParentThreadID == "" {
			r.Action = "entire stream codex:" + id
		} else {
			root := t.ParentThreadID
			for seen := map[string]bool{}; !seen[root]; {
				seen[root] = true
				if p := threads[root].ParentThreadID; p != "" {
					root = p
				}
			}
			r.State = "subagent " + firstNonEmpty(t.AgentNickname, t.AgentRole) + " of " + t.ParentThreadID + "; " + r.State
			r.Action = "streamed with its root: entire stream codex:" + root
		}
		rows = append(rows, r)
	}
	return rows, nil
}
