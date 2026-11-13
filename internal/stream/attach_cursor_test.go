package stream

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Cursor sessions, as cursor's tests name them.
const (
	cursorID    = "11111111-1111-4111-8111-111111111111"
	cursorNewID = "22222222-2222-4222-8222-222222222222"
)

// attach cursor:<id> streams the session until Ctrl-C, which leaves the
// stream open; list then shows it as a cursor: reference, its streamer
// stopped and all sent, and not the checkout's never-streamed Claude
// session.
func TestAttachAndListCursor(t *testing.T) {
	e := newAttachEnv(t)
	streamtest.CursorEnv(t)
	home := filepath.Join(os.Getenv("HOME"), ".cursor")
	sub := filepath.Join(e.repo, "sub")
	file := streamtest.CursorChat(t, home, sub, cursorID, 5, streamtest.CursorU1, streamtest.CursorA1, streamtest.CursorEnd)
	streamtest.CursorChat(t, home, "/elsewhere", cursorNewID, 5, streamtest.CursorU1)
	claudeFile := e.transcript(e.repo, attachedID)
	streamtest.AppendTo(t, claudeFile, streamtest.ClaudeLine(e.repo, attachedID, 1))
	old := mustStat(t, file).ModTime().Add(-3600e9)
	if err := os.Chtimes(claudeFile, old, old); err != nil {
		t.Fatal(err)
	}

	stop := e.attach(t, "cursor:"+cursorID)
	streamtest.WaitFor(t, "the Cursor session's records", func() bool { return len(e.in.Stored(cursorID)) == 3 })
	streamtest.AppendTo(t, file, streamtest.CursorU2+"\n")
	streamtest.WaitFor(t, "the new line", func() bool { return len(e.in.Stored(cursorID)) == 4 })
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.Stored(cursorID); slices.Contains(got, streamtest.KindClose) {
		t.Errorf("stored %v, want the stream left open", got)
	}
	// list shows the attached Cursor session (it ran in sub), not the
	// never-streamed Claude one.
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if rows := listRows(t, out.String()); len(rows) != 1 || strings.Fields(rows[0])[0] != "cursor:"+cursorID || listCells(rows[0])[3] != streamerStopped || listCells(rows[0])[5] != transcriptAllSent {
		t.Fatalf("list printed\n%s\nwant only cursor:%s, stopped, all sent\n%s", out.String(), cursorID, errout.String())
	}
	if log := streamtest.StatusLogs(t, e.repo); !strings.Contains(log, "attached to Cursor session "+cursorID) {
		t.Errorf("attach does not say which session it attached:\n%s", log)
	}
	if _, err := os.Stat(filepath.Join(e.repo, "sub", ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("state written in the session's folder: %v", err)
	}
	if err := Run(t.Context(), []string{attachCmd, "cursor:" + cursorNewID}, strings.NewReader(""), io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "not in this checkout") {
		t.Errorf("attach of another checkout's session: %v", err)
	}
}

func mustStat(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info
}
