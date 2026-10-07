package acpchat

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"
)

func TestTermSafe(t *testing.T) {
	for in, want := range map[string]string{
		"plain text":                  "plain text",
		"two\nlines\ttabbed\r":        "two lines tabbed ",
		"\x1b]0;pwned\x07title":       `\x1b]0;pwned\x07title`,
		"\x1b[2J\x1b[31mred":          `\x1b[2J\x1b[31mred`,
		"c1 \u009b31m csi \u0085 nel": `c1 \u009b31m csi \u0085 nel`,
		"del\x7f, unicode ✓ ok":       `del\x7f, unicode ✓ ok`,
	} {
		if got := termSafe(in); got != want {
			t.Errorf("termSafe(%q) = %q, want %q", in, got, want)
		}
	}
}

// Text from other participants and from the agent's listings can't drive
// the terminal: control sequences are shown escaped, on one line.
func TestRemoteTextIsTerminalSafe(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{texts: make(chan string, 4), listTitle: "evil\x1b]0;pwned\x07"}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))
	alice := joinAs(t, ctx, ts, "alice", "s1")
	alice.post("s1", `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"hi\u001b[2J\nthere"}]}}`)
	select {
	case <-a.texts:
	case <-time.After(waitLimit):
		t.Fatal("relayed prompt never ran")
	}
	waitCh(t, out.waitFor("◆ end_turn"))
	io.WriteString(inW, "/sessions\n")
	waitCh(t, out.waitFor("old1"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	s := out.String()
	if strings.ContainsAny(s, "\x1b\x07") {
		t.Errorf("raw control characters reached the terminal:\n%q", s)
	}
	for _, want := range []string{`@alice (iss=acp-chat): hi\x1b[2J there`, `evil\x1b]0;pwned\x07`} {
		if !strings.Contains(s, want) {
			t.Errorf("output missing %q:\n%s", want, s)
		}
	}
}

// Everything the renderer prints is safe for the terminal, the agent's own
// replies, tool titles and names included, while multi-line replies keep
// their newlines.
func TestRendererNeutralizesAgentControlSequences(t *testing.T) {
	var out strings.Builder
	r := newRenderer(&out)
	r.agentText("line one\n\tline two \x1b[2J\x1b]0;pwned\x07")
	r.line("  ⚙ tool \x1b[31mred\x1b[0m [pending]")
	r.prompt("you\x9b: ")
	got := out.String()
	if strings.ContainsAny(got, "\x1b\x07\x9b") {
		t.Fatalf("raw control characters reached the terminal: %q", got)
	}
	for _, want := range []string{"line one\n\tline two", `\x1b[2J`, `\x1b]0;pwned\x07`, `\x1b[31mred`} {
		if !strings.Contains(got, want) {
			t.Errorf("output %q missing %q", got, want)
		}
	}
}
