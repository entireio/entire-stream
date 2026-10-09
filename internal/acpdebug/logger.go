package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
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
	Who     string          `json:"who,omitempty"`  // the ACP party that said it
	Via     string          `json:"via,omitempty"`  // the authenticated client that posted it, when not Who
	Turn    int             `json:"turn,omitempty"` // the session turn an agent message belongs to
	Sub     string          `json:"sub,omitempty"`  // the subagent (task) a tool call belongs to
	Note    string          `json:"note,omitempty"`
	Events  []string        `json:"events,omitempty"`
	Msg     json.RawMessage `json:"msg,omitempty"`
	Raw     string          `json:"raw,omitempty"` // body that was not valid JSON
}

// longString is the length past which the pretty log abbreviates a JSON
// string value (base64 images, file contents, raw tool output).
const longString = 400

// logger writes a human-readable log and, optionally, a JSONL record per
// entry. Each entry is written with one Write under wmu so concurrent
// handlers never interleave; formatting happens before, outside any lock, so
// one huge message does not stall every other handler. Lines can therefore
// appear slightly out of #seq order under concurrency. Write errors are
// intentionally ignored: this is a debug tool and a broken log sink must not
// take the server down.
type logger struct {
	mu      sync.Mutex // guards seq and the stored messages
	wmu     sync.Mutex // serializes writes to out and jsonl
	out     io.Writer
	jsonl   io.Writer
	compact bool
	full    bool  // never abbreviate message bodies
	tail    *tail // recent lines for GET /debug/log; nil disables

	seq         int
	stored      map[int]json.RawMessage // recent messages, by seq
	order       []int                   // seqs in stored, oldest first
	storedBytes int                     // total size of stored messages
}

// Bounds on what /debug/messages can serve: at most storedMessages messages
// and storedBytesLimit bytes in total, evicting oldest first. Variables so
// tests can lower them.
var (
	storedMessages   = 10_000
	storedBytesLimit = 256 << 20
)

// store keeps m under seq, evicting the oldest messages to stay within both
// bounds. A single message larger than storedBytesLimit is not stored at all
// (and evicts nothing): keeping it would flush every other message for one
// that cannot fit anyway; the JSONL log still has it. Caller holds l.mu.
func (l *logger) store(seq int, m json.RawMessage) {
	if len(m) > storedBytesLimit {
		return
	}
	for len(l.order) > 0 && (len(l.order) >= storedMessages || l.storedBytes+len(m) > storedBytesLimit) {
		old := l.order[0]
		l.order = l.order[1:]
		l.storedBytes -= len(l.stored[old])
		delete(l.stored, old)
	}
	if storedMessages <= 0 {
		return
	}
	if l.stored == nil {
		l.stored = map[int]json.RawMessage{}
	}
	l.stored[seq] = m
	l.order = append(l.order, seq)
	l.storedBytes += len(m)
}

func (l *logger) log(e entry) {
	if len(e.Msg) > 0 {
		l.mu.Lock()
		l.seq++
		e.Seq = l.seq
		l.store(e.Seq, e.Msg)
		l.mu.Unlock()
	}
	var head, body string
	var record []byte
	if l.out != nil || l.tail != nil {
		head, body = prettyParts(e, l.full)
	}
	if l.jsonl != nil {
		record = append(marshalEntry(e), '\n')
	}
	l.wmu.Lock()
	defer l.wmu.Unlock()
	if l.out != nil {
		text := head
		if !l.compact {
			text += body
		}
		io.WriteString(l.out, text)
	}
	if l.jsonl != nil {
		l.jsonl.Write(record)
	}
	// Under wmu, so log views see lines in the terminal's order.
	if l.tail != nil {
		l.tail.add(logLine{Seq: e.Seq, Session: e.Session, Text: head, Body: body})
	}
}

// marshalEntry encodes e as one JSON record. If that fails (an invalid Msg is
// the only way), the message bytes move to Raw so the record is never lost.
func marshalEntry(e entry) []byte {
	b, err := json.Marshal(e)
	if err == nil {
		return b
	}
	e.Raw = string(e.Msg)
	e.Msg = nil
	if e.Note != "" {
		e.Note += "; "
	}
	e.Note += "invalid JSON message moved to raw"
	b, err = json.Marshal(e)
	if err != nil { // unreachable: every remaining field is plain data
		return []byte(fmt.Sprintf(`{"note":%q}`, err.Error()))
	}
	return b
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

// oneLine escapes characters that could break or spoof a log line: C0/C1
// control characters, DEL and the Unicode line/paragraph separators. Printable
// text, including quotes and non-ASCII letters, is unchanged.
func oneLine(s string) string {
	clean := true
	for _, r := range s {
		if needsEscape(r) {
			clean = false
			break
		}
	}
	if clean {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case !needsEscape(r):
			b.WriteRune(r)
		case r < 0x100:
			fmt.Fprintf(&b, `\x%02x`, r)
		default:
			fmt.Fprintf(&b, `\u%04x`, r)
		}
	}
	return b.String()
}

func needsEscape(r rune) bool {
	return r < 0x20 || (r >= 0x7f && r <= 0x9f) || r == 0x2028 || r == 0x2029
}

func pretty(e entry, compact, full bool) string {
	head, body := prettyParts(e, full)
	if compact {
		return head
	}
	return head + body
}

// prettyParts formats e as the pretty log does: head is the --compact form
// (header, summary, notes, events) and body the indented message body that
// follows it otherwise.
func prettyParts(e entry, full bool) (head, body string) {
	var b strings.Builder
	arrow := "←"
	if e.Dir == dirOut {
		arrow = "→"
	}
	fmt.Fprintf(&b, "%s %s %-4s", e.Time.Format("15:04:05.000"), arrow, oneLine(e.HTTP))
	if e.Seq > 0 {
		fmt.Fprintf(&b, " #%d", e.Seq)
	}
	if e.Conn != "" {
		fmt.Fprintf(&b, " conn=%s", oneLine(e.Conn))
	}
	if e.Session != "" {
		fmt.Fprintf(&b, " sess=%s", oneLine(e.Session))
	}
	if e.Turn > 0 {
		fmt.Fprintf(&b, " turn=%d", e.Turn)
	}
	if e.Sub != "" {
		fmt.Fprintf(&b, " sub=%s", oneLine(e.Sub))
	}
	if e.Who != "" {
		fmt.Fprintf(&b, " who=%s", oneLine(e.Who))
	}
	if e.Via != "" {
		fmt.Fprintf(&b, " via=%s", oneLine(e.Via))
	}
	if e.Proto != "" {
		fmt.Fprintf(&b, " (%s)", oneLine(e.Proto))
	}
	header := strings.TrimRight(b.String(), " ") // HTTP is padded; drop it if nothing follows
	b.Reset()
	b.WriteString(header)
	b.WriteString("\n")
	if len(e.Msg) > 0 {
		var m message
		_ = json.Unmarshal(e.Msg, &m)
		fmt.Fprintf(&b, "%s%s\n", indent, oneLine(summarize(m)))
	}
	if e.Raw != "" {
		raw := e.Raw
		if !full {
			raw = abbreviate(raw)
		}
		fmt.Fprintf(&b, "%snon-JSON body: %q\n", indent, raw)
	}
	if e.Note != "" {
		fmt.Fprintf(&b, "%s%s\n", indent, oneLine(e.Note))
	}
	for _, ev := range e.Events {
		fmt.Fprintf(&b, "%s%s\n", indent, oneLine(ev))
	}
	head = b.String()
	b.Reset()
	if len(e.Msg) > 0 {
		body, cut := displayJSON(e.Msg, !full)
		var buf bytes.Buffer
		if json.Indent(&buf, body, indent, "  ") == nil {
			fmt.Fprintf(&b, "%s%s\n", indent, buf.String())
		} else { // not valid JSON: show what we have rather than nothing
			raw := string(e.Msg)
			if !full {
				raw = abbreviate(raw)
			}
			fmt.Fprintf(&b, "%sinvalid JSON body: %q\n", indent, raw)
		}
		if cut > 0 {
			fmt.Fprintf(&b, "%s(%d long string(s) abbreviated; full message: GET /debug/messages/%d, or run with --full)\n", indent, cut, e.Seq)
		}
	}
	return head, b.String()
}

const redacted = "[redacted]"

// secretKey matches object keys whose values are redacted inside
// mcpServers entries.
var secretKey = regexp.MustCompile(`(?i)authorization|api[-_]?key|token|secret|password`)

// redactPath reports whether the value at path (object keys from the root;
// "[]" for array elements) is a secret in an MCP server list, wherever the
// list appears (params.mcpServers, or a session request a mirroring client
// forwards inside _meta): headers[*].value / env[*].value, or any value
// under a secret-looking key.
func redactPath(path []string) bool {
	for i := 0; i+2 < len(path); i++ {
		if path[i] != "mcpServers" || path[i+1] != "[]" {
			continue
		}
		rest := path[i+2:] // inside one server entry
		last := rest[len(rest)-1]
		if last != "[]" && secretKey.MatchString(last) {
			return true
		}
		if len(rest) == 3 && (rest[0] == "headers" || rest[0] == "env") && rest[1] == "[]" && last == "value" {
			return true
		}
	}
	return false
}

// displayJSON prepares a message body for the pretty log: it replaces secret
// values with "[redacted]" and, if shorten, shortens long strings (cut
// counts those). Field order, numbers and the rest are preserved. If neither
// applies, or the message doesn't parse, it returns raw and 0.
func displayJSON(raw json.RawMessage, shorten bool) (json.RawMessage, int) {
	if !(shorten && len(raw) > longString) && !bytes.Contains(raw, []byte("mcpServers")) {
		return raw, 0
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	type frame struct {
		object bool
		n      int    // keys + values (objects) or elements (arrays) written
		key    string // the object's current key
	}
	var (
		out      bytes.Buffer
		stack    []frame
		cut      int
		changed  bool
		done     bool // the first top-level value has closed
		skipping int  // depth inside a redacted subtree; its tokens are dropped
	)
	path := func() []string {
		p := make([]string, len(stack))
		for i, f := range stack {
			if f.object {
				p[i] = f.key
			} else {
				p[i] = "[]"
			}
		}
		return p
	}
	advance := func() {
		if len(stack) > 0 {
			stack[len(stack)-1].n++
		} else {
			done = true
		}
	}
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil || (done && skipping == 0) { // malformed, or more than one top-level value
			return raw, 0
		}
		d, isDelim := tok.(json.Delim)
		if skipping > 0 {
			if isDelim {
				if d == '{' || d == '[' {
					skipping++
				} else {
					skipping--
				}
			}
			if skipping == 0 {
				advance()
			}
			continue
		}
		if isDelim && (d == '}' || d == ']') {
			out.WriteByte(byte(d))
			stack = stack[:len(stack)-1]
			advance()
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
		if !isKey && redactPath(path()) {
			out.Write(quote(redacted))
			changed = true
			if isDelim {
				skipping = 1
			} else {
				advance()
			}
			continue
		}
		switch v := tok.(type) {
		case json.Delim:
			out.WriteByte(byte(v))
			stack = append(stack, frame{object: v == '{'})
			continue // the parent's count advances when this closes
		case string:
			if isKey {
				stack[len(stack)-1].key = v
			} else if shorten && len(v) > longString {
				v = abbreviate(v)
				cut++
				changed = true
			}
			out.Write(quote(v))
		case json.Number:
			out.WriteString(v.String())
		case bool:
			fmt.Fprint(&out, v)
		case nil:
			out.WriteString("null")
		}
		advance()
	}
	if !changed {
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
