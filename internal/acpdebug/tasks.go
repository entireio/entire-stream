package acpdebug

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// task is one subagent launch, kept on the parent session (served as
// /debug/sessions "tasks", keyed by launching toolCallId).
type task struct {
	ToolCallID  string     `json:"toolCallId"`
	Version     int        `json:"version"`
	Agent       string     `json:"agent"`
	Type        string     `json:"type,omitempty"`
	Description string     `json:"description,omitempty"`
	Prompt      string     `json:"prompt,omitempty"`
	Model       string     `json:"model,omitempty"`
	Status      string     `json:"status"`
	Abandoned   bool       `json:"abandoned,omitempty"`
	StartedAt   time.Time  `json:"startedAt"`
	EndedAt     *time.Time `json:"endedAt,omitempty"`
	DurationMs  *int64     `json:"durationMs,omitempty"`
	ToolUses    *int64     `json:"toolUses,omitempty"`
	Result      string     `json:"result,omitempty"`
	ChildID     string     `json:"childId,omitempty"`
	ChildState  string     `json:"childState,omitempty"` // a streamed child's own state (subagent_state_update)
	// Children lists every child session of a call that ran several (Pi's
	// parallel tasks or chain), ChildID first, each with its own state;
	// nil while the call has one child. When set, ChildState is their
	// aggregate (childrenState).
	Children   []taskChild `json:"children,omitempty"`
	Background bool        `json:"background,omitempty"` // runs on after its launching call returned
	Calls      []string    `json:"calls,omitempty"`
	Tokens     *tokenUsage `json:"tokens,omitempty"`

	finished    bool   // the finish line was logged
	startLogged bool   // the "subagent started" line was logged
	childWarned bool   // a conflicting child id was reported
	refused     string // a child id not linked (warned once)
	hint        string // the subagent's id, matched against announced child sessions
	reported    bool   // ChildState is the agent's own final report: the mirror keeps it
}

// taskChild is one of a multi-child task's child sessions.
type taskChild struct {
	SessionID string `json:"sessionId"`
	State     string `json:"state,omitempty"`
}

// hasChild reports whether id is one of the task's linked child sessions.
func (tk *task) hasChild(id string) bool {
	if id == "" {
		return false
	}
	if tk.ChildID == id {
		return true
	}
	for _, c := range tk.Children {
		if c.SessionID == id {
			return true
		}
	}
	return false
}

// childIDs returns the task's linked child sessions, ChildID first.
func (tk *task) childIDs() []string {
	if len(tk.Children) == 0 {
		if tk.ChildID == "" {
			return nil
		}
		return []string{tk.ChildID}
	}
	ids := make([]string, len(tk.Children))
	for i, c := range tk.Children {
		ids[i] = c.SessionID
	}
	return ids
}

// childrenState is a multi-child task's overall state: the state of the
// first listed child that ended neither running nor completed, if any; else
// running while any child runs (or has no state yet), else completed.
func childrenState(children []taskChild) string {
	running := false
	for _, c := range children {
		switch {
		case c.State == "" || subagentRunning[c.State]:
			running = true
		case c.State != callCompleted:
			return c.State
		}
	}
	if running {
		return stateRunning
	}
	return callCompleted
}

// addChildLocked links ch, another child the call that launched tk ran
// (Pi's parallel tasks or chain), to tk next to its first child.
func (t *tracker) addChildLocked(s *session, tk *task, ch *child, ev *events) {
	for _, other := range s.Tasks {
		if other.hasChild(ch.SessionID) {
			return
		}
	}
	if len(tk.Children) == 0 {
		tk.Children = []taskChild{{SessionID: tk.ChildID, State: tk.ChildState}}
	}
	tk.Children = append(tk.Children, taskChild{SessionID: ch.SessionID, State: ch.State})
	ev.add(markInfo, "subagent %s → child session %s", tk.ToolCallID, ch.SessionID)
	t.taskChangedLocked(s, tk)
}

// applyTaskLocked folds one tool call update into the session's tasks.
func (t *tracker) applyTaskLocked(s *session, c call, u update, tc *toolCall, ev *events) {
	open := openCopilotLocked(s)
	r := recognize(u, s.Tasks, open)
	if r.Unattributed > 1 {
		ids := make([]string, 0, len(open))
		for _, tk := range open {
			ids = append(ids, tk.ToolCallID)
		}
		if key := strings.Join(ids, ","); key != s.copilotWarned {
			s.copilotWarned = key
			s.Warnings++
			ev.add(markWarn, "subagent call not attributed: %d Copilot subagents running", r.Unattributed)
		}
	}
	if r.Belongs != "" {
		if tk := s.Tasks[r.Belongs]; tk != nil {
			if prev, seen := s.taskOfCall[u.ToolCallID]; !seen || prev != tk.ToolCallID {
				s.taskOfCall[u.ToolCallID] = tk.ToolCallID
				tk.Calls = append(tk.Calls, u.ToolCallID)
				t.taskChangedLocked(s, tk)
			}
			if r.Warn != "" && !tk.childWarned {
				tk.childWarned = true
				s.Warnings++
				ev.add(markWarn, "%s", r.Warn)
			}
		}
	}
	if r.Task != nil {
		t.mergeTaskLocked(s, c, r.Task, ev)
	}
	for _, f := range r.Reports {
		before := s.Tasks[f.ToolCallID].ChildState
		t.mergeTaskLocked(s, c, f, ev)
		s.Tasks[f.ToolCallID].reported = true
		if f.ChildState != before {
			ev.add(markEnd, "subagent %s %s (reported by the agent)", f.ToolCallID, f.ChildState)
		}
	}
	if tk := s.Tasks[u.ToolCallID]; tk != nil {
		t.taskStatusLocked(s, tk, tc, ev)
	}
}

// openCopilotLocked lists the session's Copilot tasks neither finished nor
// abandoned, oldest first.
func openCopilotLocked(s *session) []*task {
	var out []*task
	for _, tk := range s.Tasks {
		if tk.Agent == agentCopilot && !tk.finished && !tk.Abandoned {
			out = append(out, tk)
		}
	}
	sort.Slice(out, func(i, j int) bool { return taskBefore(out[i], out[j]) })
	return out
}

// taskBefore orders tasks by start time, then toolCallId.
func taskBefore(a, b *task) bool {
	if !a.StartedAt.Equal(b.StartedAt) {
		return a.StartedAt.Before(b.StartedAt)
	}
	return a.ToolCallID < b.ToolCallID
}

// mergeTaskLocked creates the task if new, merges f into it, and links its
// child session once the agent names the subagent.
func (t *tracker) mergeTaskLocked(s *session, c call, f *taskFields, ev *events) {
	tk, isNew := s.Tasks[f.ToolCallID], false
	if tk == nil {
		tk = &task{ToolCallID: f.ToolCallID, Agent: f.Agent, StartedAt: t.now(), Status: callPending}
		if tc := s.Tools[f.ToolCallID]; tc != nil {
			tk.Status = tc.Status
		}
		s.Tasks[f.ToolCallID] = tk
		isNew = true
	}
	if f.ChildID != "" && f.ChildID == tk.refused {
		g := *f
		g.ChildID = ""
		f = &g
	}
	changed, newChild := mergeFields(tk, f)
	// Claude and OpenCode announce the call before its input (Claude even
	// sends the description before the type): log the start once the type
	// is known, or at the latest when the subagent gets a child session,
	// finishes or is abandoned.
	if tk.Type != "" {
		logTaskStart(tk, ev)
	}
	if f.Tokens != nil && changed {
		t.sumSubagentTokensLocked(s)
	}
	if newChild {
		logTaskStart(tk, ev)
		t.linkChildLocked(s, tk, c, ev)
	}
	if newChild && tk.ChildID != "" {
		if tk.finished || tk.Abandoned { // the id came with or after the end
			state := tk.Status
			if tk.Abandoned && !tk.finished {
				state = "abandoned"
			}
			t.endChildLocked(s, tk, state, ev)
		}
	}
	if tk.ChildID == "" && tk.hint != "" {
		for _, ch := range s.Subagents {
			if t.linkStreamedLocked(s, tk, ch, ev) {
				changed = true
				break
			}
		}
	}
	if isNew || changed {
		t.taskChangedLocked(s, tk)
	}
}

// hintNames reports whether a child session id is the one the subagent id
// hint names: the id itself (Codex threads), or the entire stream
// observer's "<parent>:agent:<agentId>" for a Claude subagent transcript.
func hintNames(childID, hint string) bool {
	return childID == hint || strings.HasSuffix(childID, ":agent:"+hint)
}

// linkStreamedLocked links tk to ch when ch is a child session of s the
// client announced itself (subagent_spawned) and tk's hint names it. Such a
// child streams its own updates and lifecycle: the task never creates or
// ends it, and only mirrors its state.
func (t *tracker) linkStreamedLocked(s *session, tk *task, ch *child, ev *events) bool {
	cs := t.sessions[ch.SessionID]
	if tk.ChildID != "" || tk.hint == "" || cs == nil || !cs.announced || cs.Parent != s.ID || !hintNames(ch.SessionID, tk.hint) {
		return false
	}
	for _, other := range s.Tasks {
		if other.hasChild(ch.SessionID) {
			return false
		}
	}
	tk.ChildID = ch.SessionID
	t.mirrorChildState(tk, ch.State)
	if name := firstNonEmpty(tk.Type, tk.Description); ch.Name == "" && name != "" {
		ch.Name, cs.Name = name, name
	}
	ev.add(markInfo, "subagent %s → child session %s", tk.ToolCallID, ch.SessionID)
	return true
}

// childAnnouncedLocked runs when the client names ch, a child session of
// s (spawned, renamed or a new state): it links the task whose hint names
// it, and mirrors its state on the linked task.
func (t *tracker) childAnnouncedLocked(s *session, ch *child, ev *events) {
	for _, tk := range s.Tasks {
		if !tk.hasChild(ch.SessionID) {
			continue
		}
		changed, state := false, ch.State
		if len(tk.Children) > 0 {
			for i := range tk.Children {
				if c := &tk.Children[i]; c.SessionID == ch.SessionID && ch.State != "" && c.State != ch.State {
					c.State, changed = ch.State, true
				}
			}
			state = childrenState(tk.Children)
		}
		if t.mirrorChildState(tk, state) || changed {
			t.taskChangedLocked(s, tk)
		}
		return
	}
	var match []*task
	for _, tk := range s.Tasks {
		if tk.ChildID == "" && tk.hint != "" && hintNames(ch.SessionID, tk.hint) {
			match = append(match, tk)
		}
	}
	sort.Slice(match, func(i, j int) bool { return taskBefore(match[i], match[j]) })
	if len(match) > 0 && t.linkStreamedLocked(s, match[0], ch, ev) {
		t.taskChangedLocked(s, match[0])
	}
}

// linkChildLocked links the task's newly named child session. The id is
// the agent's word, so it may name only a new session, one already a child
// of s, or a parentless session of s's owner; otherwise (or when the cycle
// guard refuses it) the task keeps no child id.
func (t *tracker) linkChildLocked(s *session, tk *task, c call, ev *events) {
	id := tk.ChildID
	if cs, ok := t.sessions[id]; ok && cs.Parent != s.ID && (cs.Parent != "" || cs.Owner.Key != s.Owner.Key) {
		tk.ChildID, tk.refused = "", id
		s.Warnings++
		ev.add(markWarn, "subagent %s names session %s, which is not its child; not linked", tk.ToolCallID, id)
		return
	}
	ch := t.childLocked(s, id, c, ev)
	if ch == nil { // a cycle (warned)
		tk.ChildID, tk.refused = "", id
		return
	}
	ev.add(markInfo, "subagent %s → child session %s", tk.ToolCallID, id)
	cs := t.sessions[id]
	if cs != nil && cs.announced { // it streams its own lifecycle
		t.mirrorChildState(tk, ch.State)
		return
	}
	if cs == nil || cs.Status != statusEnded { // a reused id keeps its end
		ch.State = stateRunning
	}
	if ch.Name == "" {
		ch.Name = firstNonEmpty(tk.Type, tk.Description)
	}
	if cs != nil {
		cs.fromTask = true
		if cs.Name == "" {
			cs.Name = ch.Name
		}
	}
}

// logTaskStart logs a task's start once.
func logTaskStart(tk *task, ev *events) {
	if tk.startLogged {
		return
	}
	tk.startLogged = true
	if tk.Agent == agentGuess {
		ev.add(markInfo, "looks like a subagent (guess): %s %q (%s)", firstNonEmpty(tk.Type, "?"), preview(tk.Description), tk.ToolCallID)
		return
	}
	ev.add(markInfo, "subagent started: %s %q (%s, %s)", firstNonEmpty(tk.Type, "?"), preview(firstNonEmpty(tk.Description, tk.Prompt)), tk.Agent, tk.ToolCallID)
}

// sumSubagentTokensLocked recomputes the session's subagentTokens from its
// tasks' reported tokens (field-wise; nil while none reported).
func (t *tracker) sumSubagentTokensLocked(s *session) {
	var sum tokenUsage
	found := false
	for _, tk := range s.Tasks {
		if tk.Tokens == nil {
			continue
		}
		found = true
		sum.Input += tk.Tokens.Input
		sum.Output += tk.Tokens.Output
		sum.CachedRead += tk.Tokens.CachedRead
		sum.CachedWrite += tk.Tokens.CachedWrite
		sum.Thought += tk.Tokens.Thought
		sum.Total += tk.Tokens.Total
	}
	if found {
		s.SubagentTokens = &sum
	}
}

// taskStatusLocked follows the launching call's status (never rewritten,
// like toolCalls) and finishes the task once it completes or fails, also
// when the task was first seen already finished (its status then came
// with it, unchanged here).
func (t *tracker) taskStatusLocked(s *session, tk *task, tc *toolCall, ev *events) {
	if tc == nil {
		return
	}
	changed := tc.Status != tk.Status
	tk.Status = tc.Status
	if (tk.Status == callCompleted || tk.Status == callFailed) && !tk.finished {
		logTaskStart(tk, ev)
		tk.finished = true
		now := t.now()
		tk.EndedAt = &now
		if tk.Background && tk.Status == callCompleted {
			// The subagent runs on: its child ends with the session, or
			// when abandoned.
			ev.add(markInfo, "subagent %s launched in background", tk.ToolCallID)
		} else {
			ev.add(markEnd, "subagent %s %s%s", tk.ToolCallID, tk.Status, finishDetails(tk, now))
			t.endChildLocked(s, tk, tk.Status, ev)
		}
		changed = true
	}
	if changed {
		t.taskChangedLocked(s, tk)
	}
}

// finishDetails is ": 7.2s, 32,036 tokens (…), 1 tool use(s), \"result\"",
// with only the parts that are known.
func finishDetails(tk *task, ended time.Time) string {
	var parts []string
	if tk.DurationMs != nil {
		parts = append(parts, fmt.Sprintf("%.1fs", float64(*tk.DurationMs)/1000))
	} else {
		parts = append(parts, fmt.Sprintf("%.1fs", ended.Sub(tk.StartedAt).Seconds()))
	}
	if tk.Tokens != nil {
		parts = append(parts, fmt.Sprintf("%s tokens (in %s, out %s, cached %s)", thousands(tk.Tokens.Total), thousands(tk.Tokens.Input), thousands(tk.Tokens.Output), thousands(tk.Tokens.CachedRead)))
	}
	if tk.ToolUses != nil {
		unit := "tool uses"
		if *tk.ToolUses == 1 {
			unit = "tool use"
		}
		parts = append(parts, fmt.Sprintf("%d %s", *tk.ToolUses, unit))
	}
	if tk.Result != "" {
		parts = append(parts, fmt.Sprintf("%q", tk.Result))
	}
	return ": " + strings.Join(parts, ", ")
}

// thousands formats n with comma separators (32036 → "32,036").
func thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var b strings.Builder
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// endChildLocked sets the task's child entry to state and ends the child
// session through endLocked (the path subagent_state_update uses).
func (t *tracker) endChildLocked(s *session, tk *task, state string, ev *events) {
	if tk.ChildID == "" {
		return
	}
	if cs := t.sessions[tk.ChildID]; cs != nil && cs.announced {
		return // it reports its own end
	}
	for _, ch := range s.Subagents {
		if ch.SessionID == tk.ChildID {
			ch.State = state
		}
	}
	if cs := t.sessions[tk.ChildID]; cs != nil && cs.Parent == s.ID {
		t.endLocked(cs, statusEnded, "subagent "+state, ev)
	}
}

// mirrorChildState copies a streamed child's state onto its task. The
// agent's own final report wins until the child runs again (given more
// work), after which the stream's states count again.
func (t *tracker) mirrorChildState(tk *task, state string) bool {
	if state == "" || tk.ChildState == state {
		return false
	}
	if tk.reported && !subagentRunning[state] {
		return false
	}
	tk.reported = false
	tk.ChildState = state
	return true
}

// backgroundChildrenLocked marks the child sessions s's background tasks
// created as of unknown outcome (also one that already ended on its own:
// nothing reported how its subagent finished) and returns those still to
// end, in task order.
func (t *tracker) backgroundChildrenLocked(s *session) []*session {
	tasks := make([]*task, 0, len(s.Tasks))
	for _, tk := range s.Tasks {
		tasks = append(tasks, tk)
	}
	sort.Slice(tasks, func(i, j int) bool { return taskBefore(tasks[i], tasks[j]) })
	var out []*session
	for _, tk := range tasks {
		cs := t.sessions[tk.ChildID]
		if !tk.Background || tk.ChildID == "" || cs == nil || cs.announced || cs.Parent != s.ID {
			continue
		}
		for _, ch := range s.Subagents {
			if ch.SessionID == tk.ChildID && (ch.State == "" || subagentRunning[ch.State]) {
				ch.State = "unknown"
			}
		}
		if !cs.closedOrEnded() {
			out = append(out, cs)
		}
	}
	return out
}

// taskOf returns the task (its launching toolCallId) a tool call belongs
// to: its own for a launching call, its subagent's for a nested one.
func (t *tracker) taskOf(sessID, toolCallID string) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.sessions[sessID]
	if s == nil {
		return "", false
	}
	if _, ok := s.Tasks[toolCallID]; ok {
		return toolCallID, true
	}
	id, ok := s.taskOfCall[toolCallID]
	return id, ok
}

// taskChange is one task frame for one live-view target.
type taskChange struct {
	Target target
	Frame  []byte
}

// taskChangedLocked bumps the task's version and records its frame for
// every current target of the session (computed now: session/close clears
// Viewers right after ending the session, and its views must still learn
// how its tasks ended). The server keeps only live views among them. The
// viewers of the task's child session get it too: a child page shows the
// task that launched it.
func (t *tracker) taskChangedLocked(s *session, tk *task) {
	tk.Version++
	frame := taskFrame(s.ID, tk)
	if t.outbox == nil {
		t.outbox = map[string]int{}
	}
	targets := t.targetsLocked(s.ID, "")
	seen := make(map[string]bool, len(targets))
	for _, tg := range targets {
		seen[tg.Conn] = true
	}
	for _, id := range tk.childIDs() {
		cs, ok := t.sessions[id]
		if !ok {
			continue
		}
		conns := make([]string, 0, len(cs.Viewers))
		for conn := range cs.Viewers {
			if !seen[conn] {
				conns = append(conns, conn)
			}
		}
		sort.Strings(conns)
		for _, conn := range conns {
			seen[conn] = true
			targets = append(targets, target{Conn: conn, Key: id, Always: true})
		}
	}
	for _, tg := range targets {
		key := tg.Conn + "\x00" + tg.Key + "\x00" + s.ID + "\x00" + tk.ToolCallID
		if i, ok := t.outbox[key]; ok {
			t.outboxSeq[i].Frame = frame
			continue
		}
		t.outbox[key] = len(t.outboxSeq)
		t.outboxSeq = append(t.outboxSeq, taskChange{Target: tg, Frame: frame})
	}
}

// takeTaskChanges drains the outbox.
func (t *tracker) takeTaskChanges() []taskChange {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.outboxSeq
	t.outbox, t.outboxSeq = nil, nil
	return out
}

// taskFrame is the SSE event a live view gets for a task change.
func taskFrame(sessID string, tk *task) []byte {
	b, err := json.Marshal(struct {
		SessionID string `json:"sessionId"`
		Task      *task  `json:"task"`
	}{sessID, tk})
	if err != nil {
		return nil
	}
	return append(append([]byte("event: task\ndata: "), b...), "\n\n"...)
}

// taskSnapshotLocked returns frames for the tasks a live view of s shows:
// s's and its descendants' (children whose Parent points back), and, for a
// child session, the parent's task that launched it.
func (t *tracker) taskSnapshotLocked(s *session) [][]byte {
	var out [][]byte
	seen := map[string]bool{}
	var walk func(cur *session)
	walk = func(cur *session) {
		if seen[cur.ID] {
			return
		}
		seen[cur.ID] = true
		ids := make([]string, 0, len(cur.Tasks))
		for id := range cur.Tasks {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return taskBefore(cur.Tasks[ids[i]], cur.Tasks[ids[j]]) })
		for _, id := range ids {
			out = append(out, taskFrame(cur.ID, cur.Tasks[id]))
		}
		for _, ch := range cur.Subagents {
			if cs := t.sessions[ch.SessionID]; cs != nil && cs.Parent == cur.ID {
				walk(cs)
			}
		}
	}
	walk(s)
	// Only the parent can hold the task that launched s (a grandparent's
	// task names the parent as its child).
	if p := t.sessions[s.Parent]; p != nil && p.ID != s.ID {
		for _, tk := range p.Tasks {
			if tk.hasChild(s.ID) {
				out = append(out, taskFrame(p.ID, tk))
			}
		}
	}
	return out
}
