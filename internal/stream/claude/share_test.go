package claude

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// waitLog is a fake claude's wait, up to 10 s, for text in the status logs.
func waitLog(text string) string {
	return `for i in $(seq 200); do grep -rqs '` + text + `' "$LOGS" && break; sleep 0.05; done
`
}

// With --share, once the server acked the session's session.open, the
// session is shared: its public link, on the web app's origin, and the
// warning are printed once to the terminal and to the session's log, while
// claude runs. The share's POST comes after the ingest has the session.
func TestShareLinkPrintedOnceTheSessionOpens(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
`+waitLog("Public link (anyone can watch)")+`echo END
`)
	t.Setenv("ENTIRE_WEB_BASE_URL", "https://web.example")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append([]string{"--share"}, r.Args...), strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	id := ids[0]
	if got := in.Shares(); len(got) != 1 || got[0] != (streamtest.ShareRequest{Method: http.MethodPost, SessionID: id, Opened: true}) {
		t.Fatalf("share requests %+v, want one POST after the session's open was stored", got)
	}
	link := "Public link (anyone can watch): https://web.example/live/" + streamtest.ShareCell + "/" + streamtest.ShareID(id)
	out := term.String()
	t.Logf("terminal:\n%s", out)
	if strings.Count(out, link) != 1 || strings.Count(out, "redaction is the only filter") != 1 {
		t.Errorf("terminal = %q, want the link and the warning once", out)
	}
	if i, j := strings.Index(out, link), strings.Index(out, "END"); i < 0 || j < i {
		t.Errorf("terminal = %q, want the link while claude ran", out)
	}
	if !strings.Contains(out, "entire stream share --off claude:"+id) {
		t.Errorf("terminal = %q, want how to revoke it", out)
	}
	logs := streamtest.StatusLogs(t, dir)
	if strings.Count(logs, link) != 1 {
		t.Errorf("status log = %q, want the link once", logs)
	}
	if got := in.Stored(id); len(got) == 0 || got[len(got)-1] != streamtest.KindClose {
		t.Errorf("stored %v, want the session closed", got)
	}
}

// A refused share (public sharing off for the repo) is told, and streaming
// goes on: claude's later lines are delivered and the session closes.
func TestRefusedShareKeepsStreaming(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	in.RefuseShare(http.StatusConflict, "public_sharing_disabled")
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"
`+waitLog("Not shared publicly")+`printf '%s\n' "$LINE" | sed 's/55d2b925/66d2b925/' >> "$TRANSCRIPT"
`)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append([]string{"--share"}, r.Args...), strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	out := term.String()
	t.Logf("terminal:\n%s", out)
	if !strings.Contains(out, "entire stream: Not shared publicly: public sharing is off for this repo") || strings.Contains(out, "Public link (anyone") {
		t.Errorf("terminal = %q, want the refusal and no link", out)
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, out)
	}
	got := in.Stored(ids[0])
	if records := slices.DeleteFunc(slices.Clone(got), func(k string) bool { return k != streamtest.KindRecords }); len(records) < 2 || got[len(got)-1] != streamtest.KindClose {
		t.Errorf("stored %v, want both lines' records after the refusal, then the close", got)
	}
	if !strings.Contains(out, "the stream is closed") {
		t.Errorf("terminal = %q, want the closing line", out)
	}
}

// Without --share nothing is shared.
func TestNoShareWithoutTheFlag(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	if got := in.Shares(); len(got) != 0 || strings.Contains(term.String(), "Public link") {
		t.Errorf("share requests %+v, terminal %q: want none", got, term.String())
	}
}
