package stream

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// shareArg is the commands' --share.
const shareArg = "--share"

// shareLink is the public link line of session id, on https://web.example.
func shareLink(id string) string {
	return "Public link (anyone can watch): https://web.example/live/" + streamtest.ShareCell + "/" + streamtest.ShareID(id)
}

// attachShared runs `entire stream attach --share claude:<id>` until the
// session's link is printed and its first event delivered, then stops it,
// and returns its stdout.
func attachShared(t *testing.T, id string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var out, errout streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, []string{attachCmd, shareArg, "claude:" + id}, strings.NewReader(""), &out, &errout)
	}()
	streamtest.WaitFor(t, "the public link", func() bool { return strings.Contains(out.String(), "Public link") })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("attach: %v (stderr=%q)", err, errout.String())
	}
	return out.String()
}

// attach --share prints the session's public link (and the warning) with
// its live link, after the server has the session's open; share
// re-creates it (the same link), share --off revokes it with a DELETE, and
// a session the checkout never streamed is refused before any request.
func TestAttachShareAndShareCommand(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	t.Setenv("ENTIRE_WEB_BASE_URL", "https://web.example")
	const id = "abababab-abab-4bab-8bab-abababababab"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))

	out := attachShared(t, id)
	t.Logf("attach --share stdout:\n%s", out)
	if !strings.Contains(out, "entire stream: "+shareLink(id)+"\n") || !strings.Contains(out, "redaction is the only filter") {
		t.Fatalf("stdout = %q, want the public link and the warning", out)
	}
	if got := e.in.Shares(); len(got) != 1 || got[0] != (streamtest.ShareRequest{Method: http.MethodPost, SessionID: id, Opened: true}) {
		t.Fatalf("share requests %+v, want one POST after the session's open", got)
	}

	var stdout streamtest.SyncBuffer
	if err := Run(t.Context(), []string{shareCmd, "claude:" + id}, strings.NewReader(""), &stdout, &stdout); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(stdout.String(), shareLink(id)+"\n") || !strings.Contains(stdout.String(), "entire stream share --off claude:"+id) {
		t.Errorf("share printed %q, want the link, the warning and how to revoke it", stdout.String())
	}
	var offOut streamtest.SyncBuffer
	if err := Run(t.Context(), []string{shareCmd, "--off", "claude:" + id}, strings.NewReader(""), &offOut, &offOut); err != nil {
		t.Fatal(err)
	}
	t.Logf("share / share --off stdout:\n%s%s", stdout.String(), offOut.String())
	if !strings.Contains(offOut.String(), "revoked") {
		t.Errorf("share --off printed %q, want it revoked", offOut.String())
	}
	got := e.in.Shares()
	if len(got) != 3 || got[1].Method != http.MethodPost || got[2] != (streamtest.ShareRequest{Method: http.MethodDelete, SessionID: id, Opened: true}) {
		t.Fatalf("share requests %+v, want a POST, then a DELETE of the session", got)
	}

	const never = "cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd"
	err := Run(t.Context(), []string{shareCmd, "claude:" + never}, strings.NewReader(""), &stdout, &stdout)
	if err == nil || !strings.Contains(err.Error(), "has not been streamed from this checkout") {
		t.Fatalf("share of a session never streamed: %v", err)
	}
	if got := e.in.Shares(); len(got) != 3 {
		t.Errorf("share requests %+v, want none for a session never streamed", got)
	}
}

// A refused share or revoke fails the share command with what the server
// said; a subagent is refused.
func TestShareCommandRefusals(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	const id = "efefefef-efef-4fef-8fef-efefefefefef"
	streamtest.AppendTo(t, e.transcript(e.repo, id), streamtest.ClaudeLine(e.repo, id, 1))
	attachShared(t, id)

	e.in.RefuseShare(http.StatusConflict, "public_sharing_disabled")
	var out streamtest.SyncBuffer
	err := Run(t.Context(), []string{shareCmd, "claude:" + id}, strings.NewReader(""), &out, &out)
	if err == nil || !strings.Contains(err.Error(), "public sharing is off for this repo") {
		t.Fatalf("share with public sharing off: %v", err)
	}
	e.in.RefuseShare(http.StatusNotFound, "not found")
	err = Run(t.Context(), []string{shareCmd, "claude:" + id}, strings.NewReader(""), &out, &out)
	if err == nil || !strings.Contains(err.Error(), "no live session "+id+" of yours") {
		t.Fatalf("share of an unknown session: %v", err)
	}
	err = Run(t.Context(), []string{shareCmd, "claude:" + id + ":agent:a1"}, strings.NewReader(""), &out, &out)
	if err == nil || !strings.Contains(err.Error(), "subagent") {
		t.Fatalf("share of a subagent: %v", err)
	}
	if err := Run(t.Context(), []string{shareCmd}, strings.NewReader(""), &out, &out); err == nil {
		t.Fatal("share without a reference succeeded")
	}
}
