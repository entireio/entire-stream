package stream

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/devin"
	"github.com/entireio/entire-stream/internal/stream/opencode"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

const streamedID = "44444444-4444-4444-8444-444444444444"

// listEnv is a checkout with a Claude home, a Pi home and a fake ingest;
// the environment is streamtest.LiveEnv's, in the checkout.
type listEnv struct {
	repo, home, piHome, api string
	in                      *streamtest.Ingest
}

func newListEnv(t *testing.T) *listEnv {
	t.Helper()
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	e := &listEnv{repo: repo, home: filepath.Join(t.TempDir(), "claude-home"), piHome: filepath.Join(t.TempDir(), "pi-home"), api: api, in: in}
	streamtest.LiveEnv(t, repo, "", api, e.home)
	t.Setenv(streamtest.PiHomeEnv, e.piHome)
	return e
}

// transcript is session id's transcript, launched in dir.
func (e *listEnv) transcript(dir, id string) string {
	return filepath.Join(e.home, "projects", streamtest.ClaudeProjectDir(dir), id+".jsonl")
}

// list prints only the sessions streamed from the checkout: none before
// one is streamed, then a header and the streamed session, newest first, as
// a claude:<id> reference, with its last write, size, its
// streamer (running, then stopped), its events sent and acked, and whether
// its transcript has unsent changes (not its folder), while the checkout's
// never-streamed session stays out. It writes nothing and needs no login. Written to a
// buffer, not a terminal, it is plain columns: no escapes, no trailing
// spaces.
func TestListPrintsStreamedSessions(t *testing.T) {
	e := newListEnv(t)
	sub := filepath.Join(e.repo, "sub")
	const (
		oldID  = "77777777-7777-4777-8777-777777777777"
		farID  = "88888888-8888-4888-8888-888888888888"
		listed = "list"
	)
	now := time.Now()
	for _, s := range []struct {
		dir, id string
		age     time.Duration
	}{{e.repo, oldID, 0}, {sub, streamedID, time.Minute}, {"/elsewhere", farID, 0}} {
		path := e.transcript(s.dir, s.id)
		streamtest.AppendTo(t, path, streamtest.ClaudeLine(s.dir, s.id, 1))
		if err := os.Chtimes(path, now.Add(-s.age), now.Add(-s.age)); err != nil {
			t.Fatal(err)
		}
	}
	var hint string // list's stderr
	list := func(flags ...string) string {
		var out, errout bytes.Buffer
		if err := Run(t.Context(), append([]string{listed}, flags...), strings.NewReader(""), &out, &errout); err != nil {
			t.Fatalf("list: %v\n%s", err, errout.String())
		}
		hint = errout.String()
		return out.String()
	}
	if out := list(); !strings.HasPrefix(out, "no sessions streamed from ("+e.repo+")") {
		t.Fatalf("list before any stream = %q, want no sessions streamed", out)
	}
	// With --unstreamed, the checkout's never-streamed sessions, newest
	// first, by session, last write and size only; the one elsewhere isn't.
	if got, want := unstreamedRefs(t, list("--unstreamed")), []string{"claude:" + oldID, "claude:" + streamedID}; !slices.Equal(got, want) {
		t.Errorf("list --unstreamed before any stream = %q, want %q", got, want)
	}
	if hint != "\n"+listHint+"\n" {
		t.Errorf("list --unstreamed hints %q, want %q on stderr", hint, listHint)
	}
	if _, err := os.Stat(filepath.Join(e.repo, ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("list wrote .entire: %v", err)
	}

	// Claimed by a run, its streamer shows as running; then, stopped, with
	// its two events (open, records) acked to its whole transcript. The
	// newer, never-streamed oldID stays out.
	held := livestream.NewClient(livestream.Config{StateDir: filepath.Join(e.repo, agentrun.StreamsDir)})
	if err := held.Claim(streamedID); err != nil {
		t.Fatal(err)
	}
	if rows := listRows(t, list()); len(rows) != 1 || listCells(rows[0])[3] != fmt.Sprintf("running (pid %d)", os.Getpid()) {
		t.Errorf("list while streaming:\n%s\nwant the streamed session, its streamer running", strings.Join(rows, "\n"))
	}
	if hint != "" {
		t.Errorf("list hints at resuming a session streaming now: %q", hint)
	}
	held.Close()
	info, err := os.Stat(e.transcript(sub, streamedID))
	if err != nil {
		t.Fatal(err)
	}
	saveStream(t, e.repo, streamedID, 2, 2, info.Size(), false)
	out := list()
	if strings.Contains(out, "\x1b") || strings.Contains(out, " \n") {
		t.Errorf("list to a buffer has escapes or trailing spaces:\n%q", out)
	}
	rows := listRows(t, out)
	if len(rows) != 1 {
		t.Fatalf("list after the stream stopped:\n%s\nwant only the streamed session", out)
	}
	if hint != "\n"+listHint+"\n" {
		t.Errorf("list of a stopped session hints %q, want %q on stderr", hint, listHint)
	}
	c := listCells(rows[0])
	if len(c) != 6 || c[0] != "claude:"+streamedID || !strings.HasSuffix(c[2], " B") || c[3] != streamerStopped || c[4] != "2/2" || c[5] != transcriptAllSent {
		t.Fatalf("row = %q, want claude:%s, its last write, its size, stopped, 2/2, %s", rows[0], streamedID, transcriptAllSent)
	}
	if want := now.Add(-time.Minute).Local().Format("2006-01-02 15:04:05"); c[1] != want {
		t.Errorf("row's last write %q, want %q", c[1], want)
	}
	// Streamed, it leaves --unstreamed.
	if got, want := unstreamedRefs(t, list("--unstreamed")), []string{"claude:" + oldID}; !slices.Equal(got, want) {
		t.Errorf("list --unstreamed after the stream = %q, want %q", got, want)
	}
	var errout bytes.Buffer
	if err := Run(t.Context(), []string{listed, "--unstreamed", "--live"}, strings.NewReader(""), io.Discard, &errout); err == nil || !strings.Contains(err.Error(), "--unstreamed") {
		t.Errorf("list --unstreamed --live = %v, want refused", err)
	}

	// Claude goes on after the stream stopped: the bytes it wrote since
	// are what the server lacks.
	more := streamtest.ClaudeLine(sub, streamedID, 2)
	streamtest.AppendTo(t, e.transcript(sub, streamedID), more)
	if c := listCells(listRows(t, list())[0]); c[5] != byteSize(int64(len(more)))+" "+transcriptOutOfDate {
		t.Errorf("TRANSCRIPT after Claude went on = %q, want the %d bytes written since out of date", c[5], len(more))
	}
}

// With no session, list says so.
func TestListEmpty(t *testing.T) {
	dir := streamtest.Checkout(t)
	t.Setenv(streamtest.ClaudeHomeEnv, filepath.Join(t.TempDir(), "none"))
	t.Setenv(streamtest.PiHomeEnv, filepath.Join(t.TempDir(), "none"))
	t.Setenv(streamtest.DroidHomeEnv, filepath.Join(t.TempDir(), "none"))
	t.Setenv(streamtest.CodexHomeEnv, filepath.Join(t.TempDir(), "none"))
	streamtest.CursorEnv(t)
	t.Chdir(dir)
	var out bytes.Buffer
	if err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &out, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(out.String(), "no Claude, Pi, Droid, Cursor, Codex, OpenCode or Devin sessions in this checkout") {
		t.Fatalf("list = %q", out.String())
	}
}

// list shows streamed Claude and Pi sessions together, newest first, each
// with its events sent and acked as saved and how much of its transcript
// the server lacks: Pi's acked to its whole transcript (all sent), Claude's
// saved by an earlier build without a source position, its transcript
// written after it, though its stream was closed (out of date, no size).
func TestListBothAgents(t *testing.T) {
	e := newListEnv(t)
	now := time.Now()
	claudeFile := e.transcript(e.repo, streamedID)
	streamtest.AppendTo(t, claudeFile, streamtest.ClaudeLine(e.repo, streamedID, 1))
	piFile := streamtest.WritePiSession(t, e.piHome, e.repo)
	piInfo, err := os.Stat(piFile)
	if err != nil {
		t.Fatal(err)
	}
	claudeState := saveStream(t, e.repo, streamedID, 9, 9, -1, true)
	piState := saveStream(t, e.repo, streamtest.FakePiID, 5, 3, piInfo.Size(), false)
	for file, age := range map[string]time.Duration{claudeFile: time.Hour, piFile: time.Minute, claudeState: 2 * time.Hour, piState: time.Minute} {
		if err := os.Chtimes(file, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	rows := listRows(t, out.String())
	if len(rows) != 2 {
		t.Fatalf("list printed\n%s\nwant pi:%s, then claude:%s\n%s", out.String(), streamtest.FakePiID, streamedID, errout.String())
	}
	for i, want := range [][]string{
		{"pi:" + streamtest.FakePiID, streamerStopped, "5/3", transcriptAllSent},
		{"claude:" + streamedID, streamerStopped, "9/9", transcriptOutOfDate},
	} {
		if c := listCells(rows[i]); len(c) != 6 || c[0] != want[0] || c[3] != want[1] || c[4] != want[2] || c[5] != want[3] {
			t.Errorf("row %d = %q, want %s, %s, %s, %s", i, rows[i], want[0], want[1], want[2], want[3])
		}
	}
}

// The server lacks the transcript's bytes past the saved source position
// (all of them when it is 0: nothing acked); a state saved without one (an earlier build) is out of date, the size
// not told, only when written more than changedAfter after it.
func TestTranscriptStatus(t *testing.T) {
	stopped := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name     string
		saved    livestream.Saved
		size     int64
		modified time.Time
		want     string
	}{
		{"acked to its end", livestream.Saved{SourcePos: 4096, SourcePosKnown: true, Written: stopped}, 4096, stopped.Add(time.Hour), transcriptAllSent},
		{"bytes past it", livestream.Saved{SourcePos: 4096, SourcePosKnown: true, Written: stopped}, 4096 + 3<<20, stopped, "3.0 MiB " + transcriptOutOfDate},
		{"shorter than it (rewritten)", livestream.Saved{SourcePos: 4096, SourcePosKnown: true, Written: stopped}, 100, stopped, transcriptAllSent},
		{"nothing acked", livestream.Saved{SourcePosKnown: true, Written: stopped}, 702, stopped.Add(-time.Hour), "702 B " + transcriptOutOfDate},
		{"no position, nothing acked", livestream.Saved{Written: stopped}, 702, stopped.Add(-time.Hour), "702 B " + transcriptOutOfDate},
		{"no position, nothing since", livestream.Saved{LastAck: 3, Written: stopped}, 4096, stopped.Add(-time.Minute), transcriptAllSent},
		{"no position, written within the margin", livestream.Saved{LastAck: 3, Written: stopped}, 4096, stopped.Add(changedAfter), transcriptAllSent},
		{"no position, written after", livestream.Saved{LastAck: 3, Written: stopped}, 4096, stopped.Add(changedAfter + time.Second), transcriptOutOfDate},
		{"no position nor time", livestream.Saved{LastAck: 3}, 4096, stopped, transcriptAllSent},
	} {
		if got := transcriptStatus(c.saved, c.size, c.modified); got != c.want {
			t.Errorf("%s: transcriptStatus = %q, want %q", c.name, got, c.want)
		}
	}
}

// saveStream writes a stream state for session id in the checkout repo, as
// a run that streamed it would have left it, and returns its path. A pos
// below 0 leaves sourcePos out, as an earlier build did.
func saveStream(t *testing.T, repo, id string, seq, ack int, pos int64, closed bool) string {
	t.Helper()
	dir := filepath.Join(repo, agentrun.StreamsDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sourcePos := ""
	if pos >= 0 {
		sourcePos = fmt.Sprintf(`"sourcePos":%d,`, pos)
	}
	state := fmt.Sprintf(`{"sessionId":%q,"streamId":"01M6RDTW2WN493HWHRB3QPXHW4","lastSeq":%d,"lastAck":%d,"format":"sessionsource/5",%s"closed":%t}`, id, seq, ack, sourcePos, closed)
	path := filepath.Join(dir, id+".json")
	if err := os.WriteFile(path, []byte(state), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// listCells is a row's cells: its columns are two or more spaces apart,
// and no cell has two spaces in a row.
func listCells(row string) []string {
	return regexp.MustCompile(` {2,}`).Split(row, -1)
}

// listRows is list's output without its header row, which it checks.
func listRows(t *testing.T, out string) []string {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if got := strings.Fields(lines[0]); !slices.Equal(got, []string{"SESSION", "LAST", "ACTIVITY", "SIZE", "STREAMER", "SENT/ACKED", "TRANSCRIPT"}) {
		t.Fatalf("list's header = %q, want SESSION LAST ACTIVITY SIZE STREAMER SENT/ACKED TRANSCRIPT\n%s", lines[0], out)
	}
	return lines[1:]
}

// unstreamedRefs is list --unstreamed's sessions, its header (SESSION,
// LAST ACTIVITY, SIZE) checked, and each row's three cells.
func unstreamedRefs(t *testing.T, out string) (refs []string) {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if got := strings.Fields(lines[0]); !slices.Equal(got, []string{"SESSION", "LAST", "ACTIVITY", "SIZE"}) {
		t.Fatalf("list --unstreamed's header = %q, want SESSION LAST ACTIVITY SIZE\n%s", lines[0], out)
	}
	for _, r := range lines[1:] {
		c := listCells(r)
		if len(c) != 3 || !strings.HasSuffix(c[2], " B") && c[2] != "-" {
			t.Errorf("list --unstreamed row %q, want a session, its last write and its size (or -)", r)
		}
		refs = append(refs, c[0])
	}
	return refs
}

// The list flags the parse tests name.
const (
	contextFlagArg = "--context"
	jsonFlagArg    = "--json"
)

// The list flags come before or after the paths; -- ends them, unless
// it is --context's value.
func TestParseInterleaved(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		args, paths []string
		context     string
		json        bool
	}{
		{[]string{"--live", "--touching", "notes.txt", contextFlagArg, "ctx-a"}, []string{"notes.txt"}, "ctx-a", false},
		{[]string{"a", jsonFlagArg, "b", "--context=c", "d"}, []string{"a", "b", "d"}, "c", true},
		{[]string{"a", "--", jsonFlagArg, "-"}, []string{"a", jsonFlagArg, "-"}, "", false},
		{[]string{"-", "a"}, []string{"-", "a"}, "", false},
		// -- as --context's value doesn't end the flags.
		{[]string{"a", contextFlagArg, "--", jsonFlagArg, "b"}, []string{"a", "b"}, "--", true},
		{[]string{"a", jsonFlagArg, "--", contextFlagArg}, []string{"a", contextFlagArg}, "", true},
	} {
		var o listOptions
		flags := listFlags(&o, io.Discard)
		paths, err := parseInterleaved(flags, c.args)
		if err != nil || !slices.Equal(paths, c.paths) || o.Context != c.context || o.JSON != c.json {
			t.Errorf("%q: paths %q, context %q, json %v, %v", c.args, paths, o.Context, o.JSON, err)
		}
	}
}

// A streamed Codex session is listed from its saved rollout, with no codex
// on PATH (nothing of Codex runs): its size and what the server lacks
// aren't known, so both show "-". One never streamed stays out.
func TestListCodexSessions(t *testing.T) {
	e := newListEnv(t)
	const (
		streamed = "01a17007-99aa-7952-9f6d-f9d9cd82e9d0"
		never    = "01a17007-99aa-7952-9f6d-f9d9cd82e9d1"
	)
	for _, id := range []string{streamed, never} {
		streamtest.WriteCodexRollout(t, filepath.Join(e.home, "codex-home"), id, e.repo)
	}
	saveStream(t, e.repo, streamed, 4, 4, 100, false)
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	rows := listRows(t, out.String())
	if len(rows) != 1 {
		t.Fatalf("list printed\n%s\nwant only codex:%s\n%s", out.String(), streamed, errout.String())
	}
	if c := listCells(rows[0]); len(c) != 6 || c[0] != "codex:"+streamed || c[2] != "-" || c[4] != "4/4" || c[5] != "-" {
		t.Fatalf("row = %q, want codex:%s, its size -, 4/4 and its transcript -", rows[0], streamed)
	}
}

// fileHome makes an agent's home a regular file: listing it fails.
func fileHome(t *testing.T, env string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "home")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(env, path)
}

// One agent failing: reported, the others listed, and no "no sessions",
// which would mislead.
func TestListOneAgentFails(t *testing.T) {
	newListEnv(t)
	fileHome(t, streamtest.ClaudeHomeEnv)
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	if !strings.Contains(errout.String(), "cannot list Claude sessions") || strings.Contains(out.String(), "no Claude, Pi, Droid, Cursor, Codex, OpenCode or Devin sessions") {
		t.Fatalf("out:\n%s\nerr:\n%s", out.String(), errout.String())
	}
}

// Every agent failing is an error.
func TestListEveryAgentFails(t *testing.T) {
	e := newListEnv(t)
	for _, env := range []string{streamtest.ClaudeHomeEnv, streamtest.PiHomeEnv, streamtest.DroidHomeEnv, streamtest.CodexHomeEnv} {
		fileHome(t, env)
	}
	t.Setenv("CURSOR_DATA_DIR", t.TempDir()) // refused: listing Cursor fails
	// OpenCode's and Devin's session logs' folders are files: listing them fails.
	if err := os.MkdirAll(filepath.Join(e.repo, ".entire", "tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, agent := range []string{opencode.Name, devin.Name} {
		if err := os.WriteFile(filepath.Join(e.repo, ".entire", "tmp", agent), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var errout bytes.Buffer
	err := Run(t.Context(), []string{"list"}, strings.NewReader(""), &bytes.Buffer{}, &errout)
	if err == nil || !strings.Contains(err.Error(), "cannot list the checkout's sessions") {
		t.Fatalf("err = %v\n%s", err, errout.String())
	}
}
