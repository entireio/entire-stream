package stream

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A Devin session never streamed is listed, attaching to it is refused with
// how to resume it, and once a run streamed it, it is listed as streamed.
func TestListAndResumeDevin(t *testing.T) {
	clearCallerSessionEnvs(t)
	e := newListEnv(t)
	d := streamtest.NewFakeDevin(t)
	t.Setenv("PATH", filepath.Dir(d.Bin)+string(os.PathListSeparator)+os.Getenv("PATH"))
	long := time.Unix(1767225600, 0)
	d.Store(t, streamtest.DevinID, e.repo, long.Unix(), "first-turn.json", long, long)
	run := func(args ...string) (string, error) {
		var out, errout bytes.Buffer
		err := Run(t.Context(), args, strings.NewReader(""), &out, &errout)
		return out.String(), err
	}
	ref := "devin:" + streamtest.DevinID
	out, err := run(listCmd, "--unstreamed")
	if err != nil {
		t.Fatal(err)
	}
	if refs := unstreamedRefs(t, out); len(refs) != 1 || refs[0] != ref {
		t.Fatalf("unstreamed: %v, want %s", refs, ref)
	}
	if _, err := run(attachCmd, ref); err == nil || !strings.Contains(err.Error(), "run: entire stream "+ref) {
		t.Errorf("attach: %v, want a refusal that says how to resume it", err)
	}
	if ids := e.in.IDs(); len(ids) != 0 {
		t.Fatalf("attach streamed %v", ids)
	}

	done := make(chan error, 1)
	go func() { _, err := run(ref); done <- err }()
	streamtest.WaitFor(t, "devin to run", d.Ran)
	d.Store(t, streamtest.DevinID, e.repo, long.Unix()+1, "resumed.json", long, time.Now())
	d.Quit(t, "0")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if out, err = run(listCmd); err != nil {
		t.Fatal(err)
	}
	rows := listRows(t, out)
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
