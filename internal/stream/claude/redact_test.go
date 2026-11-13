package claude

import (
	"bytes"
	"strings"
	"testing"

	"github.com/entireio/cli/redact"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Fake secrets the CLI's built-in rules find: an AWS access key ID and a
// database URL with a password. Split so that scanners of this source don't.
var (
	fakeAWSKey   = "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	fakeDBSecret = "Tr0ub4dor" + "-x9q"
	fakeDBURL    = "postgres://stream:" + fakeDBSecret + "@db.internal:5432/app"
)

// secretLines is a Claude transcript with the fake secrets in a prompt, a
// tool call's input and its result.
func secretLines() string {
	return strings.Join([]string{
		`{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"deploy with ` + fakeAWSKey + ` please"},"uuid":"00000000-0000-4000-8000-000000000001","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000001","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_01","type":"message","role":"assistant","content":[{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"psql ` + fakeDBURL + `"}}]},"uuid":"00000000-0000-4000-8000-000000000002","timestamp":"2026-03-18T00:03:15.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000002","isSidechain":false,"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_01","type":"tool_result","content":"connected to ` + fakeDBURL + ` as ` + fakeAWSKey + `"}]},"uuid":"00000000-0000-4000-8000-000000000003","timestamp":"2026-03-18T00:03:16.992Z","cwd":"/repo","sessionId":"s1"}`,
	}, "\n") + "\n"
}

// A session whose transcript holds secrets is streamed with them redacted:
// no request to entire-api carries them, and the placeholder takes their
// place.
func TestSecretsNeverReachTheServer(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `cat > "$TRANSCRIPT" <<'EOF'
`+secretLines()+`EOF
`)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.Stored(ids[0]); len(got) != 5 || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want session.open, three records events and session.close\n%s", got, term.String())
	}
	sent := bytes.Join(in.Received(), []byte("\n"))
	for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
		if bytes.Contains(sent, []byte(secret)) {
			t.Errorf("a request carried the secret %q", secret)
		}
	}
	if n := bytes.Count(sent, []byte(redact.RedactedPlaceholder)); n < 4 {
		t.Errorf("the requests carry %d placeholders, want one per secret (4)", n)
	}
}

// When the redaction scanner fails, nothing of the transcript is sent: the
// stream stops before the line, and the summary says why.
func TestRedactionFailureStopsTheStream(t *testing.T) {
	redact.WithScannerDegradedSole(t) // process-wide: not parallel
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `cat > "$TRANSCRIPT" <<'EOF'
`+secretLines()+`EOF
`)
	var term streamtest.SyncBuffer
	_ = Run(t.Context(), r.Args, strings.NewReader(""), &term, &term) //nolint:errcheck // the summary is what is checked
	sent := bytes.Join(in.Received(), []byte("\n"))
	if bytes.Contains(sent, []byte(`"records"`)) || bytes.Contains(sent, []byte(fakeAWSKey)) {
		t.Fatalf("records were sent: %s", sent)
	}
	if out := term.String(); !strings.Contains(out, "stopped") || !strings.Contains(out, "redaction scanner degraded") {
		t.Fatalf("the summary does not say the stream stopped on redaction:\n%s", out)
	}
}
