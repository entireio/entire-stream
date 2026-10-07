package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

func TestAbbreviateJSONPreservesOrderAndValues(t *testing.T) {
	long := strings.Repeat("A", longString+50)
	raw := `{"z":1,"a":{"y":12345678901234567890,"b":[0.045,true,null,"<tag>&"],"x":"` + long + `"},"m":"short","` + long + `":"key stays"}`
	got, cut := abbreviateJSON(json.RawMessage(raw))
	if cut != 1 {
		t.Fatalf("cut = %d, want 1 (keys are never abbreviated)", cut)
	}
	if !json.Valid(got) {
		t.Fatalf("invalid JSON: %s", got)
	}
	want := `{"z":1,"a":{"y":12345678901234567890,"b":[0.045,true,null,"<tag>&"],"x":"` + long[:longString] + `…(` + "450" + ` bytes total)"},"m":"short","` + long + `":"key stays"}`
	if string(got) != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

func TestAbbreviateJSONLeavesShortMessagesAlone(t *testing.T) {
	raw := json.RawMessage(`{"b":1,"a":2}`)
	if got, cut := abbreviateJSON(raw); string(got) != string(raw) || cut != 0 {
		t.Fatalf("got %s cut=%d", got, cut)
	}
	long := json.RawMessage(`{"b":"` + strings.Repeat("x", 300) + `","a":"` + strings.Repeat("y", 300) + `"}`)
	if got, cut := abbreviateJSON(long); !bytes.Equal(got, long) || cut != 0 {
		t.Fatalf("message with no long string changed: cut=%d", cut)
	}
}

func TestFullOptionDisablesAbbreviation(t *testing.T) {
	var out syncBuffer
	l := &logger{out: &out, full: true}
	big := strings.Repeat("Z", 5000)
	l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(`{"jsonrpc":"2.0","method":"x","params":{"t":"` + big + `"}}`)})
	mustContain(t, out.String(), big)
	mustNotContain(t, out.String(), "abbreviated")
}

// syncBuffer is a goroutine-safe log sink for assertions.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

const testMsg = `{"jsonrpc":"2.0","method":"x"}`

func lines(s string) []string { return strings.Split(strings.TrimSuffix(s, "\n"), "\n") }

func TestSeqOnlyForEntriesWithMessages(t *testing.T) {
	var out, jl syncBuffer
	l := &logger{out: &out, jsonl: &jl}
	l.log(entry{Dir: dirIn, HTTP: "GET", Note: "no message"})
	l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(testMsg)})
	l.log(entry{Dir: dirIn, HTTP: "GET", Note: "again"})
	l.log(entry{Dir: dirOut, HTTP: "POST", Msg: json.RawMessage(testMsg)})
	hs := strings.Join(lines(out.String()), "\n")
	mustContain(t, hs, "POST #1", "POST #2")
	mustNotContain(t, hs, "#3", "GET  #", "GET #")
	jls := lines(jl.String())
	if len(jls) != 4 {
		t.Fatalf("jsonl lines = %d", len(jls))
	}
	mustNotContain(t, jls[0]+jls[2], `"seq"`)
	mustContain(t, jls[1], `"seq":1`)
	mustContain(t, jls[3], `"seq":2`)
}

func TestStoredMessagesEvictByCount(t *testing.T) {
	old := storedMessages
	storedMessages = 3
	defer func() { storedMessages = old }()
	l := &logger{}
	for i := 0; i < 5; i++ {
		l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(fmt.Sprintf(`{"id":%d}`, i))})
	}
	for seq, want := range map[int]bool{1: false, 2: false, 3: true, 4: true, 5: true} {
		if _, ok := l.message(seq); ok != want {
			t.Errorf("message(%d) ok=%v, want %v", seq, ok, want)
		}
	}
	if m, _ := l.message(5); string(m) != `{"id":4}` {
		t.Errorf("message(5) = %s", m)
	}
}

func TestStoredMessagesEvictByBytes(t *testing.T) {
	old := storedBytesLimit
	storedBytesLimit = 25
	defer func() { storedBytesLimit = old }()
	l := &logger{}
	mk := func(n int) json.RawMessage { return json.RawMessage(`"` + strings.Repeat("x", n-2) + `"`) }
	l.log(entry{Msg: mk(10)}) // 1
	l.log(entry{Msg: mk(10)}) // 2: 20 bytes
	l.log(entry{Msg: mk(10)}) // 3: evicts 1
	if _, ok := l.message(1); ok {
		t.Error("seq 1 should be evicted by bytes")
	}
	if _, ok := l.message(2); !ok {
		t.Error("seq 2 should be kept")
	}
	l.log(entry{Msg: mk(26)}) // 4: larger than the limit; stored nowhere, evicts nothing
	if _, ok := l.message(4); ok {
		t.Error("oversized message must not be stored")
	}
	if _, ok := l.message(2); !ok {
		t.Error("oversized message must not evict existing ones")
	}
	if _, ok := l.message(3); !ok {
		t.Error("seq 3 should be kept")
	}
	l.log(entry{Msg: mk(10)}) // 5: 30 > 25, evicts 2
	if _, ok := l.message(2); ok {
		t.Error("seq 2 should now be evicted")
	}
	if l.storedBytes != 20 {
		t.Errorf("storedBytes = %d, want 20", l.storedBytes)
	}
}

func TestPrettyEntriesStayOneLine(t *testing.T) {
	var out syncBuffer
	l := &logger{out: &out}
	l.log(entry{Dir: dirIn, HTTP: "PO\nST", Proto: "p\x1b[2J", Conn: "c\r1", Session: "s\n\x1b[2J", Who: "w\x00x\x7f",
		Note: "n\n\x1b[2J\u2028", Events: []string{"e1\nfake line", "e2\t\x1b"}})
	got := out.String()
	if n := strings.Count(got, "\n"); n != 4 { // header + note + 2 events
		t.Fatalf("got %d newlines:\n%q", n, got)
	}
	for _, ln := range lines(got) {
		for _, r := range ln {
			if r < 0x20 || r == 0x7f || r == 0x2028 {
				t.Fatalf("raw control char %q in line %q", r, ln)
			}
		}
	}
	mustContain(t, got, `\x1b[2J`, `e1\x0afake line`, `\u2028`)
}

func TestOneLineKeepsPrintableText(t *testing.T) {
	s := `sess=p1 › k1 "helper" é 日本 <&>`
	if got := oneLine(s); got != s {
		t.Fatalf("oneLine changed printable text: %q", got)
	}
}

func TestJSONLInvalidMsgMovedToRaw(t *testing.T) {
	var jl syncBuffer
	l := &logger{jsonl: &jl}
	l.log(entry{Dir: dirIn, HTTP: "POST", Note: "n", Msg: json.RawMessage(`{"broken`)})
	ls := lines(jl.String())
	if len(ls) != 1 || ls[0] == "" {
		t.Fatalf("want exactly one non-blank line, got %q", jl.String())
	}
	var rec entry
	if err := json.Unmarshal([]byte(ls[0]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Raw != `{"broken` || len(rec.Msg) != 0 || !strings.Contains(rec.Note, "invalid JSON message moved to raw") || !strings.Contains(rec.Note, "n") {
		t.Fatalf("record = %+v", rec)
	}
}

func TestPrettyInvalidMsgPrintsRaw(t *testing.T) {
	got := pretty(entry{Seq: 1, Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(`{"broken ` + strings.Repeat("a", 500))}, false, false)
	mustContain(t, got, `{\"broken aaa`)
	got = pretty(entry{Seq: 1, Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(`{"broken`)}, false, true)
	mustContain(t, got, `{\"broken`)
}

func TestAbbreviateJSONMultipleValuesUnchanged(t *testing.T) {
	long := strings.Repeat("A", longString+10)
	for _, raw := range []string{`{"a":"` + long + `"} {"b":1}`, `{"a":"` + long + `"}{"b":1}`, `"` + long + `" 7`, `{"a":"` + long + `"} x`} {
		if got, cut := abbreviateJSON(json.RawMessage(raw)); cut != 0 || string(got) != raw {
			t.Errorf("%.30q: cut=%d changed=%v", raw, cut, string(got) != raw)
		}
	}
}

func TestJSONLRecordShape(t *testing.T) {
	var jl syncBuffer
	l := &logger{jsonl: &jl}
	big := strings.Repeat("Q", 1000)
	msg := `{"jsonrpc":"2.0","method":"x","params":{"t":"` + big + `"}}`
	l.log(entry{Dir: dirOut, HTTP: "POST", Conn: "c1", Events: []string{"ev1", "ev2"}, Msg: json.RawMessage(msg)})
	l.log(entry{Dir: dirIn, HTTP: "GET"})
	ls := lines(jl.String())
	if len(ls) != 2 {
		t.Fatalf("lines = %d", len(ls))
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(ls[0]), &rec); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ls[0], big) {
		t.Error("JSONL must carry the complete message")
	}
	if rec["dir"] != "out" || rec["http"] != "POST" || rec["conn"] != "c1" || rec["seq"] != float64(1) {
		t.Errorf("record = %v", rec)
	}
	if ev, _ := rec["events"].([]any); len(ev) != 2 {
		t.Errorf("events = %v", rec["events"])
	}
	var bare map[string]any
	if err := json.Unmarshal([]byte(ls[1]), &bare); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"seq", "proto", "conn", "session", "who", "note", "events", "msg", "raw"} {
		if _, ok := bare[k]; ok {
			t.Errorf("empty field %q should be omitted: %s", k, ls[1])
		}
	}
}

func TestPrettyHeaderOrderAndHint(t *testing.T) {
	long := strings.Repeat("A", longString+100)
	l := &logger{}
	_ = l
	e := entry{Seq: 3, Dir: dirOut, HTTP: "POST", Proto: "acp", Conn: "c1", Session: "s1", Who: "w1",
		Msg: json.RawMessage(`{"jsonrpc":"2.0","method":"x","params":{"t":"` + long + `"}}`)}
	got := pretty(e, false, false)
	hdr := lines(got)[0]
	i := func(s string) int { return strings.Index(hdr, s) }
	if !(strings.Contains(hdr, "→ POST") && i("#3") > 0 && i("#3") < i("conn=c1") && i("conn=c1") < i("sess=s1") && i("sess=s1") < i("who=w1") && i("who=w1") < i("(acp)")) {
		t.Fatalf("header order: %q", hdr)
	}
	mustContain(t, got, "(1 long string(s) abbreviated; full message: GET /debug/messages/3, or run with --full)")
	mustNotContain(t, pretty(e, false, true), "abbreviated")
}

func TestPrettyHeaderHasNoTrailingSpaces(t *testing.T) {
	got := pretty(entry{Dir: dirIn, HTTP: "-", Note: "x"}, false, false)
	if h := lines(got)[0]; strings.HasSuffix(h, " ") {
		t.Fatalf("trailing space in %q", h)
	}
}

func TestCompactOmitsBody(t *testing.T) {
	e := entry{Seq: 1, Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(`{"jsonrpc":"2.0","method":"x","params":{"k":"v"}}`)}
	mustContain(t, pretty(e, false, false), `"params"`)
	got := pretty(e, true, false)
	mustNotContain(t, got, `"params"`)
	if len(lines(got)) != 2 {
		t.Fatalf("compact should be header + summary: %q", got)
	}
}

func TestRawBodyQuotedAndAbbreviatedUnlessFull(t *testing.T) {
	body := "line\n" + strings.Repeat("R", 1000)
	got := pretty(entry{Dir: dirIn, HTTP: "POST", Raw: body}, false, false)
	mustContain(t, got, `non-JSON body: "line\nRRR`, "bytes total")
	got = pretty(entry{Dir: dirIn, HTTP: "POST", Raw: body}, false, true)
	mustContain(t, got, strings.Repeat("R", 1000))
	mustNotContain(t, got, "bytes total")
}

func TestAbbreviateCutsMultibyteOnRuneBoundary(t *testing.T) {
	for name, s := range map[string]string{
		"2-byte": "a" + strings.Repeat("é", 400),
		"3-byte": strings.Repeat("日本", 200),
	} {
		got := abbreviate(s)
		if !utf8.ValidString(got) {
			t.Errorf("%s: invalid UTF-8 %q", name, got)
		}
		prefix, _, _ := strings.Cut(got, "…")
		if !strings.HasPrefix(s, prefix) || len(prefix) < longString-3 || len(prefix) > longString {
			t.Errorf("%s: prefix len %d", name, len(prefix))
		}
	}
	// "a"+é*: 400 bytes ends mid-rune, so exactly 399 bytes are kept.
	if p, _, _ := strings.Cut(abbreviate("a"+strings.Repeat("é", 400)), "…"); len(p) != 399 {
		t.Errorf("prefix len = %d, want 399", len(p))
	}
}

func TestConcurrentLogEntriesStayWhole(t *testing.T) {
	const goroutines, per = 8, 50
	var out, jl syncBuffer
	l := &logger{out: &out, jsonl: &jl}
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				l.log(entry{Dir: dirIn, HTTP: "POST", Conn: fmt.Sprintf("g%d", g), Note: fmt.Sprintf("n%d", i),
					Msg: json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","method":"m","params":{"g":%d,"i":%d}}`, g, i))})
			}
		}(g)
	}
	wg.Wait()
	headers := 0
	for _, ln := range lines(out.String()) {
		if strings.HasPrefix(ln, "00:00:00.000 ") {
			headers++
		}
	}
	if headers != goroutines*per {
		t.Fatalf("header lines = %d, want %d", headers, goroutines*per)
	}
	seen := map[int]bool{}
	jls := lines(jl.String())
	if len(jls) != goroutines*per {
		t.Fatalf("jsonl lines = %d", len(jls))
	}
	for _, ln := range jls {
		var rec entry
		if err := json.Unmarshal([]byte(ln), &rec); err != nil {
			t.Fatalf("bad JSONL line %q: %v", ln, err)
		}
		seen[rec.Seq] = true
	}
	if len(seen) != goroutines*per {
		t.Fatalf("distinct seqs = %d", len(seen))
	}
}

// The summary line is built from client-controlled fields (e.g. the method);
// it must not carry raw escape sequences either.
func TestPrettySummaryStaysOneLine(t *testing.T) {
	var out syncBuffer
	l := &logger{out: &out}
	l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(`{"jsonrpc":"2.0","method":"x\u001b[2J"}`)})
	got := out.String()
	if strings.ContainsRune(got, 0x1b) {
		t.Fatalf("raw ESC in log:\n%q", got)
	}
	mustContain(t, got, `notification x\x1b[2J`)
}

const mcpMsg = `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/x","mcpServers":[` +
	`{"name":"s","type":"http","url":"https://x","headers":[{"name":"Authorization","value":"Bearer SECRET123"}],` +
	`"env":[{"name":"OPENAI_API_KEY","value":"sk-SECRET"}],"api_key":"KEYSECRET","extra":{"Token":["TOKSECRET"]}}],` +
	`"rawInput":{"value":"keep"}}}`

func TestPrettyRedactsMCPSecrets(t *testing.T) {
	for _, full := range []bool{false, true} {
		var out syncBuffer
		l := &logger{out: &out, full: full}
		l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(mcpMsg)})
		got := out.String()
		mustContain(t, got, `[redacted]`, `"name": "Authorization"`, `"value": "keep"`, `"cwd": "/x"`)
		mustNotContain(t, got, "SECRET123", "sk-SECRET", "KEYSECRET", "TOKSECRET")
		if l.stored[1] == nil || string(l.stored[1]) != mcpMsg {
			t.Fatal("store must keep the original bytes")
		}
	}
}

func TestRedactionKeepsFieldOrderAndJSONLIntact(t *testing.T) {
	got, _ := displayJSON(json.RawMessage(mcpMsg), false)
	want := `{"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/x","mcpServers":[` +
		`{"name":"s","type":"http","url":"https://x","headers":[{"name":"Authorization","value":"[redacted]"}],` +
		`"env":[{"name":"OPENAI_API_KEY","value":"[redacted]"}],"api_key":"[redacted]","extra":{"Token":"[redacted]"}}],` +
		`"rawInput":{"value":"keep"}}}`
	if string(got) != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	var out, jsonl syncBuffer
	l := &logger{out: &out, jsonl: &jsonl}
	l.log(entry{Dir: dirIn, HTTP: "POST", Msg: json.RawMessage(mcpMsg)})
	mustContain(t, jsonl.String(), "SECRET123", "sk-SECRET")
}
