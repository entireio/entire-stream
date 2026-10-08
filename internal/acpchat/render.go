package acpchat

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"unicode/utf8"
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
	fmt.Fprintln(r.out, termText(s))
}

// agentText streams a chunk of the agent's reply.
func (r *renderer) agentText(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.agentOpen {
		fmt.Fprint(r.out, "agent: ")
		r.agentOpen = true
	}
	fmt.Fprint(r.out, termText(s))
}

// prompt prints the input prompt without a trailing newline.
func (r *renderer) prompt(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.agentOpen {
		fmt.Fprintln(r.out)
		r.agentOpen = false
	}
	fmt.Fprint(r.out, termText(s))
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

// termText is termSafe for multi-line text: newlines and tabs stay, every
// other control character is shown escaped. Everything the renderer prints
// goes through it, so no agent reply, tool title, plan entry or name can
// drive the terminal.
func termText(s string) string {
	if !strings.ContainsFunc(s, needsTermEscape) {
		return s
	}
	var b strings.Builder
	for len(s) > 0 {
		i := strings.IndexAny(s, "\n\t")
		if i < 0 {
			b.WriteString(termSafe(s))
			break
		}
		b.WriteString(termSafe(s[:i]))
		b.WriteByte(s[i])
		s = s[i+1:]
	}
	return b.String()
}

// needsTermEscape reports whether r is a control character termText escapes
// (or one of the newlines and tabs it keeps, which termSafe would change).
func needsTermEscape(r rune) bool {
	return r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) || r == utf8.RuneError
}

// TermSafe makes s safe to print to a terminal (see termSafe).
func TermSafe(s string) string { return termSafe(s) }

// termSafe makes text from elsewhere (other participants, the agent's
// listings) safe to print: it stays on one line, and control characters
// that could drive the terminal (C0, DEL, C1: escape sequences, OSC
// title changes, ...) are shown escaped.
func termSafe(s string) string {
	var b strings.Builder
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		switch {
		case r == utf8.RuneError && size == 1:
			// A stray byte; some terminals read 0x80-0x9f as C1.
			fmt.Fprintf(&b, `\x%02x`, s[0])
		case r == '\n' || r == '\r' || r == '\t':
			b.WriteByte(' ')
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, `\x%02x`, r)
		case r >= 0x80 && r <= 0x9f:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteString(s[:size])
		}
		s = s[size:]
	}
	return b.String()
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
