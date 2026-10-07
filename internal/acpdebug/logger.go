package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// Direction of a logged message relative to the debug server.
const (
	dirIn  = "in"
	dirOut = "out"
)

// entry is one logged event. It is also the JSONL record shape; JSONL always
// carries the complete message, the pretty log may abbreviate it.
type entry struct {
	Seq     int             `json:"seq,omitempty"` // set for entries carrying a message
	Time    time.Time       `json:"time"`
	Dir     string          `json:"dir"`
	HTTP    string          `json:"http"` // e.g. "POST", "GET", "SSE"
	Proto   string          `json:"proto,omitempty"`
	Conn    string          `json:"conn,omitempty"`
	Session string          `json:"session,omitempty"`
	Who     string          `json:"who,omitempty"`
	Note    string          `json:"note,omitempty"`
	Events  []string        `json:"events,omitempty"`
	Msg     json.RawMessage `json:"msg,omitempty"`
	Raw     string          `json:"raw,omitempty"` // body that was not valid JSON
}

// longString is the length past which the pretty log abbreviates a JSON
// string value (base64 images, file contents, raw tool output).
const longString = 400

// logger writes a human-readable log and, optionally, a JSONL record per
// entry. Each entry is written with one Write under a mutex so concurrent
// handlers never interleave.
type logger struct {
	mu      sync.Mutex
	out     io.Writer
	jsonl   io.Writer
	compact bool
	full    bool // never abbreviate message bodies

	seq    int
	stored map[int]json.RawMessage // last storedMessages messages, by seq
}

// storedMessages bounds how many full messages /debug/messages can serve.
const storedMessages = 10_000

func (l *logger) log(e entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(e.Msg) > 0 {
		l.seq++
		e.Seq = l.seq
		if l.stored == nil {
			l.stored = map[int]json.RawMessage{}
		}
		l.stored[e.Seq] = e.Msg
		delete(l.stored, e.Seq-storedMessages)
	}
	if l.out != nil {
		io.WriteString(l.out, pretty(e, l.compact, l.full))
	}
	if l.jsonl != nil {
		b, _ := json.Marshal(e)
		l.jsonl.Write(append(b, '\n'))
	}
}

// message returns a stored message by sequence number.
func (l *logger) message(seq int) (json.RawMessage, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	m, ok := l.stored[seq]
	return m, ok
}

// events logs lifecycle events that are not tied to one request.
func (l *logger) events(conn string, ev events) {
	if len(ev) > 0 {
		l.log(entry{Time: time.Now(), Dir: dirIn, HTTP: "-", Conn: conn, Events: ev})
	}
}

const indent = "             "

func pretty(e entry, compact, full bool) string {
	var b strings.Builder
	arrow := "←"
	if e.Dir == dirOut {
		arrow = "→"
	}
	fmt.Fprintf(&b, "%s %s %-4s", e.Time.Format("15:04:05.000"), arrow, e.HTTP)
	if e.Seq > 0 {
		fmt.Fprintf(&b, " #%d", e.Seq)
	}
	if e.Conn != "" {
		fmt.Fprintf(&b, " conn=%s", e.Conn)
	}
	if e.Session != "" {
		fmt.Fprintf(&b, " sess=%s", e.Session)
	}
	if e.Who != "" {
		fmt.Fprintf(&b, " who=%s", e.Who)
	}
	if e.Proto != "" {
		fmt.Fprintf(&b, " (%s)", e.Proto)
	}
	b.WriteString("\n")
	if len(e.Msg) > 0 {
		var m message
		_ = json.Unmarshal(e.Msg, &m)
		fmt.Fprintf(&b, "%s%s\n", indent, summarize(m))
	}
	if e.Raw != "" {
		fmt.Fprintf(&b, "%snon-JSON body: %q\n", indent, abbreviate(e.Raw))
	}
	if e.Note != "" {
		fmt.Fprintf(&b, "%s%s\n", indent, e.Note)
	}
	for _, ev := range e.Events {
		fmt.Fprintf(&b, "%s%s\n", indent, ev)
	}
	if len(e.Msg) > 0 && !compact {
		body, cut := e.Msg, 0
		if !full {
			body, cut = abbreviateJSON(e.Msg)
		}
		var buf bytes.Buffer
		if json.Indent(&buf, body, indent, "  ") == nil {
			fmt.Fprintf(&b, "%s%s\n", indent, buf.String())
		}
		if cut > 0 {
			fmt.Fprintf(&b, "%s(%d long string(s) abbreviated; full message: GET /debug/messages/%d, or run with --full)\n", indent, cut, e.Seq)
		}
	}
	return b.String()
}

// abbreviateJSON shortens long string values for display, preserving field
// order, numbers and everything else. It returns the message unchanged (and
// 0) if nothing is long or the message doesn't parse.
func abbreviateJSON(raw json.RawMessage) (json.RawMessage, int) {
	if len(raw) <= longString {
		return raw, 0
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	type frame struct {
		object bool
		n      int // keys + values (objects) or elements (arrays) written
	}
	var (
		out   bytes.Buffer
		stack []frame
		cut   int
	)
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return raw, 0
		}
		if d, ok := tok.(json.Delim); ok && (d == '}' || d == ']') {
			out.WriteByte(byte(d))
			stack = stack[:len(stack)-1]
			if len(stack) > 0 {
				stack[len(stack)-1].n++
			}
			continue
		}
		isKey := false
		if len(stack) > 0 {
			f := stack[len(stack)-1]
			switch {
			case f.object && f.n%2 == 1:
				out.WriteByte(':')
			case f.n > 0:
				out.WriteByte(',')
			}
			isKey = f.object && f.n%2 == 0
		}
		switch v := tok.(type) {
		case json.Delim:
			out.WriteByte(byte(v))
			stack = append(stack, frame{object: v == '{'})
			continue // the parent's count advances when this closes
		case string:
			if !isKey && len(v) > longString {
				v = abbreviate(v)
				cut++
			}
			out.Write(quote(v))
		case json.Number:
			out.WriteString(v.String())
		case bool:
			fmt.Fprint(&out, v)
		case nil:
			out.WriteString("null")
		}
		if len(stack) > 0 {
			stack[len(stack)-1].n++
		}
	}
	if cut == 0 {
		return raw, 0
	}
	return out.Bytes(), cut
}

// quote JSON-encodes a string without HTML escaping.
func quote(s string) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

func abbreviate(s string) string {
	if len(s) <= longString {
		return s
	}
	return fmt.Sprintf("%s…(%d bytes total)", strings.ToValidUTF8(s[:longString], ""), len(s))
}
