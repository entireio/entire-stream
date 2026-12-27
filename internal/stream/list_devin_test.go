package stream

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A Devin Desktop session is listed as unstreamed, attached to by the
// reference listed, without devin on PATH, then listed as streamed.
func TestListAndAttachDevin(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	d := streamtest.NewFakeDevin(t, "cli-next")
	d.Store(t, streamtest.DevinID, e.repo, 1767225600, "first-turn.json")
	list := func(args ...string) string {
		var out, errout bytes.Buffer
		if err := Run(t.Context(), append([]string{listCmd}, args...), strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("list %q: %v\n%s", args, err, errout.String())
		}
		return out.String()
	}
	ref := "devin:" + streamtest.DevinID
	if refs := unstreamedRefs(t, list("--unstreamed")); len(refs) != 1 || refs[0] != ref {
		t.Fatalf("unstreamed: %v, want %s", refs, ref)
	}

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var term streamtest.SyncBuffer
	done := make(chan error, 1)
	go func() { done <- Run(ctx, []string{attachCmd, ref}, strings.NewReader(""), &term, &term) }()
	sent := func(text string) func() bool {
		return func() bool {
			for _, body := range e.in.Events(streamtest.DevinID) {
				if bytes.Contains(body, []byte(text)) {
					return true
				}
			}
			return false
		}
	}
	streamtest.WaitFor(t, "the history", sent("PROBE-DONE-ONE"))
	d.Store(t, streamtest.DevinID, e.repo, 1767225700, "resumed.json")
	streamtest.WaitFor(t, "the next turn", sent("PROBE-DONE-TWO"))
	stop()
	if err := <-done; err != nil {
		t.Fatalf("attach: %v\n%s", err, term.String())
	}
	if d.Ran() {
		t.Error("attach ran devin")
	}
	rows := listRows(t, list())
	if len(rows) != 1 || listCells(rows[0])[0] != ref || listCells(rows[0])[3] != streamerStopped || listCells(rows[0])[5] != transcriptAllSent {
		t.Errorf("listed %q, want %s, stopped, all sent", rows, ref)
	}
}

// A database that can't be read is said, and the other agents' sessions are
// still listed.
func TestListSaysDevinsDatabaseIsUnreadable(t *testing.T) {
	newListEnv(t)
	dir := t.TempDir()
	t.Setenv("DEVIN_SESSIONS_DIR", dir)
	if err := os.MkdirAll(filepath.Join(dir, "cli"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cli", "sessions.db"), []byte("not a database, just some text"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(errout.String(), "cannot list Devin sessions") {
		t.Errorf("said:\n%s", errout.String())
	}
}
