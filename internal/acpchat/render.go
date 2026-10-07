package acpchat

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

// renderer writes the conversation to out. Renders come from the agent read
// goroutine and from request goroutines, so every write holds mu.
type renderer struct {
	mu        sync.Mutex
	out       io.Writer
	agentOpen bool // an "agent: " line is in progress
	// promptOpen: an input prompt ("you: ") is printed and no line was read
	// yet, so the cursor sits after it.
	promptOpen bool
	titles     map[string]string
}

func newRenderer(out io.Writer) *renderer {
	return &renderer{out: out, titles: map[string]string{}}
}

// line prints s on its own line, first ending any in-progress agent text.
func (r *renderer) line(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.agentOpen {
		fmt.Fprintln(r.out)
		r.agentOpen = false
	}
	fmt.Fprintln(r.out, s)
}

// agentText streams a chunk of the agent's reply.
func (r *renderer) agentText(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.agentOpen {
		fmt.Fprint(r.out, "agent: ")
		r.agentOpen = true
	}
	fmt.Fprint(r.out, s)
}

// prompt prints the input prompt without a trailing newline.
func (r *renderer) prompt(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.agentOpen {
		fmt.Fprintln(r.out)
		r.agentOpen = false
	}
	fmt.Fprint(r.out, s)
	r.promptOpen = true
}

// inputDone records that the user finished a line (the terminal echoed the
// newline), so the cursor is at the start of a line again.
func (r *renderer) inputDone() {
	r.mu.Lock()
	r.promptOpen = false
	r.mu.Unlock()
}

// breakPrompt ends a pending input prompt's line, so output that arrives
// while nothing was typed starts on its own line.
func (r *renderer) breakPrompt() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.promptOpen {
		fmt.Fprintln(r.out)
		r.promptOpen = false
	}
}

// updateParams is the part of session/update params the renderer reads.
type updateParams struct {
	Update struct {
		Kind       string `json:"sessionUpdate"`
		ToolCallID string `json:"toolCallId"`
		Title      string `json:"title"`
		Status     string `json:"status"`
		// Content is an object for message chunks but an array for tool
		// calls, so it is decoded only where it is used.
		Content json.RawMessage `json:"content"`
		Entries []struct {
			Content string `json:"content"`
			Status  string `json:"status"`
		} `json:"entries"`
	} `json:"update"`
}

// update renders one session/update; kinds it does not know are ignored.
func (r *renderer) update(p updateParams) {
	u := p.Update
	switch u.Kind {
	case "agent_message_chunk":
		var c struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(u.Content, &c) == nil && c.Type == "text" {
			r.agentText(c.Text)
		}
	case "tool_call":
		r.setTitle(u.ToolCallID, u.Title)
		status := u.Status
		if status == "" {
			status = "pending"
		}
		r.line(fmt.Sprintf("  ⚙ %s [%s]", r.title(u.ToolCallID), status))
	case "tool_call_update":
		if u.Title != "" {
			r.setTitle(u.ToolCallID, u.Title)
		}
		if u.Status == "completed" || u.Status == "failed" {
			r.line(fmt.Sprintf("  ⚙ %s %s", r.title(u.ToolCallID), u.Status))
		}
	case "plan":
		for _, e := range u.Entries {
			r.line(fmt.Sprintf("  ☐ %s (%s)", e.Content, e.Status))
		}
	}
}

func (r *renderer) setTitle(id, title string) {
	r.mu.Lock()
	r.titles[id] = title
	r.mu.Unlock()
}

func (r *renderer) title(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t := r.titles[id]; t != "" {
		return t
	}
	return id
}
