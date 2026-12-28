package devin

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

const testID = "snapdragon-layer"

// Streams of the prompt "one", and of it and "two".
const (
	saidOne = "user: one"
	saidTwo = saidOne + "\nuser: two"
)

// schema is the part of Devin CLI 3000.18.13's database this package reads.
const schema = `
CREATE TABLE sessions (id TEXT PRIMARY KEY, working_directory TEXT NOT NULL, created_at INTEGER NOT NULL,
	last_activity_at INTEGER NOT NULL, main_chain_id INTEGER, hidden INTEGER NOT NULL DEFAULT 0);
CREATE TABLE message_nodes (row_id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, node_id INTEGER NOT NULL,
	parent_node_id INTEGER, chat_message TEXT NOT NULL, created_at INTEGER NOT NULL, metadata TEXT, UNIQUE(session_id, node_id));
CREATE INDEX idx_message_nodes_session ON message_nodes(session_id);`

// fakeDevin writes a session database as Devin does, in WAL mode.
type fakeDevin struct {
	t       *testing.T
	cfg     Config
	db      *sql.DB
	reports *lines
}

func newFakeDevin(t *testing.T) *fakeDevin {
	t.Helper()
	folder := filepath.Join(t.TempDir(), "a %20 folder?", "cli")
	if runtime.GOOS == "windows" {
		folder = filepath.Join(t.TempDir(), "a %20 folder", "cli")
	}
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	d := &fakeDevin{t: t, reports: &lines{}}
	d.cfg = Config{Repo: t.TempDir(), Database: filepath.Join(folder, "sessions.db"), Report: d.reports.add}
	d.open()
	d.exec(schema)
	return d
}

func (d *fakeDevin) open() {
	d.t.Helper()
	// Escaped here by hand: the package's own URI is what is tested.
	root := filepath.Dir(d.cfg.Database)
	uri := "file:" + strings.NewReplacer("%", "%25", "?", "%3f").Replace(filepath.ToSlash(root)) + "/sessions.db?_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		d.t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	d.db = db
	d.t.Cleanup(func() { _ = db.Close() })
}

func (d *fakeDevin) exec(query string, args ...any) {
	d.t.Helper()
	if _, err := d.db.ExecContext(context.Background(), query, args...); err != nil {
		d.t.Fatal(err)
	}
}

// store writes a session's rows so far and its newest message.
func (d *fakeDevin) store(id string, rows []row, head *int64) {
	d.t.Helper()
	d.exec(`INSERT INTO sessions (id, working_directory, created_at, last_activity_at) VALUES (?, ?, 1, 1) ON CONFLICT DO NOTHING`, id, d.cfg.Repo)
	for _, r := range rows {
		var metadata any
		if r.summarizedFrom != nil {
			metadata = `{"summarized_from":` + itoa(*r.summarizedFrom) + `}`
		}
		d.exec(`INSERT INTO message_nodes (session_id, node_id, parent_node_id, chat_message, created_at, metadata) VALUES (?, ?, ?, ?, 1, ?)
			ON CONFLICT DO NOTHING`, id, r.id, r.parent, string(r.message), metadata)
	}
	d.exec(`UPDATE sessions SET main_chain_id = ? WHERE id = ?`, head, id)
}

type lines struct {
	mu  sync.Mutex
	all []string
}

func (l *lines) add(s string) { l.mu.Lock(); l.all = append(l.all, s); l.mu.Unlock() }

func (l *lines) String() string { l.mu.Lock(); defer l.mu.Unlock(); return strings.Join(l.all, "\n") }

// fakeSession and fakeStarter record what Follow asks of its stream.
type fakeSession struct{ calls lines }

func (s *fakeSession) Changed()                    {}
func (s *fakeSession) Ended()                      { s.calls.add("ended") }
func (s *fakeSession) Stop()                       { s.calls.add("stop") }
func (s *fakeSession) Flush(context.Context) error { s.calls.add("flush"); return nil }

type fakeStarter struct {
	mu      sync.Mutex
	starts  []sessionsource.Transcript
	session fakeSession
}

func (f *fakeStarter) Start(_ context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts = append(f.starts, t)
	return &f.session, nil
}

// log is what the stream reads of the one session started, "" before.
func (f *fakeStarter) log(t *testing.T) []byte {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.starts) == 0 {
		return nil
	}
	file, err := f.starts[0].Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func (f *fakeStarter) says(t *testing.T) string {
	t.Helper()
	log := f.log(t)
	return say(fold(t, newAdapter().Feed(log[:bytes.LastIndexByte(log, '\n')+1])))
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// follow runs Follow until the returned function ends it.
func (d *fakeDevin) follow(s Session) (st *fakeStarter, end func()) {
	d.t.Helper()
	if s.Launched.IsZero() {
		s.Launched = time.Unix(1, 0) // before every message here
	}
	st = &fakeStarter{}
	closed, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- Follow(d.t.Context(), d.cfg, s, st, closed) }()
	return st, sync.OnceFunc(func() {
		close(closed)
		if err := <-done; err != nil {
			d.t.Error(err)
		}
	})
}

func TestFollowStreamsASessionAsItGrows(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	first, resumed := fixture(t, "first-turn.json"), fixture(t, "resumed.json")
	d.store(testID, first.rows(), first.Head)
	st, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	defer end()
	waitFor(t, "the first turn", func() bool { return st.says(t) == firstTurn })
	d.store(testID, resumed.rows(), resumed.Head)
	waitFor(t, "the second turn", func() bool { return st.says(t) == firstTurn+secondTurn })
	end()
	if got := st.session.calls.String(); got != "ended\nflush\nstop" {
		t.Errorf("the stream was %q", got)
	}
	if n := bytes.Count(st.log(t), []byte("\n")); n != 9 {
		t.Errorf("%d lines logged, want one a message: 9", n)
	}
	if tr := st.starts[0]; tr.SessionID != testID || tr.Agent != "Devin" || tr.CWD != d.cfg.Repo {
		t.Errorf("started %+v", tr)
	}

	// Another run streams the same log on: nothing is written twice.
	before := st.log(t)
	again, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	waitFor(t, "the restart", func() bool { return again.log(t) != nil })
	end()
	if !bytes.Equal(again.log(t), before) {
		t.Errorf("the restart changed the log")
	}
}

// What was written just before the end is still sent, and Devin's database
// stays as it was.
func TestFollowReadsALastTime(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	head := int64(1)
	d.store(testID, []row{msg(1, -1, userMessage("u", "one"))}, &head)
	st, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	waitFor(t, "the start", func() bool { return st.says(t) == saidOne })
	head = 2
	d.store(testID, []row{msg(2, 1, userMessage("v", "two"))}, &head)
	end()
	if s := st.says(t); s != saidTwo {
		t.Errorf("streamed:\n%s", s)
	}
}

// SQLite changes the files before readers see the commit. A read in between
// finds nothing new, and the files don't change again.
func TestFollowReadsAChangeItSawTooEarly(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	head := int64(1)
	d.store(testID, []row{msg(1, -1, userMessage("u", "one"))}, &head)
	st := &fakeStarter{}
	f := &follower{
		ctx: t.Context(), cfg: d.cfg, starter: st, s: Session{ID: testID, Dir: d.cfg.Repo, Launched: time.Unix(1, 0)},
		files: []string{"files"}, reported: map[string]bool{},
	}
	defer f.stop()
	files := filepath.Join(filepath.Dir(d.cfg.Database), "files")
	if err := os.WriteFile(files, []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	f.look(false)
	head = 2
	d.store(testID, []row{msg(2, 1, userMessage("v", "two"))}, &head)
	f.look(false)
	if s := st.says(t); s != saidTwo {
		t.Errorf("streamed:\n%s", s)
	}
	// Twice is enough: files that stay as they are aren't read for good.
	last := f.last
	if f.look(false); f.last != last {
		t.Error("read a third time")
	}
}

// A message that can't be read for a moment is not taken back.
func TestFollowKeepsAMessageItCannotRead(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	head := int64(2)
	d.store(testID, []row{msg(1, -1, userMessage("u", "one")), msg(2, 1, userMessage("v", "two"))}, &head)
	st, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	waitFor(t, "both", func() bool { return st.says(t) == saidTwo })
	d.exec(`UPDATE message_nodes SET chat_message = '{' WHERE node_id = 2`)
	waitFor(t, "the notice", func() bool { return strings.Contains(d.reports.String(), "can't be read from Devin's database") })
	end()
	if s := st.says(t); s != saidTwo {
		t.Errorf("streamed:\n%s", s)
	}
}

// The files are compared now and then too: no notification comes for a change
// made through another folder (a second link to the database).
func TestFollowFindsAChangeNobodyNotified(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	head := int64(1)
	d.store(testID, []row{msg(1, -1, userMessage("u", "one"))}, &head)
	d.exec(`PRAGMA journal_mode = DELETE`)
	if err := d.db.Close(); err != nil {
		t.Fatal(err)
	}
	linked := filepath.Join(t.TempDir(), "sessions.db")
	if err := os.Link(d.cfg.Database, linked); err != nil {
		t.Skip(err)
	}
	st, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	defer end()
	waitFor(t, "the first", func() bool { return st.says(t) == saidOne })
	time.Sleep(2*minGap + poll) // for the reads that follow the first
	db, err := sql.Open("sqlite", linked)
	if err != nil {
		t.Fatal(err)
	}
	d.db = db
	head = 2
	d.store(testID, []row{msg(2, 1, userMessage("v", "two"))}, &head)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the second", func() bool { return st.says(t) == saidTwo })
}

func TestFollowRetriesUntilTheSessionIsThere(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	st, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	defer end()
	waitFor(t, "the failed read", func() bool { return strings.Contains(d.reports.String(), "no such session") })
	head := int64(1)
	d.store(testID, []row{msg(1, -1, userMessage("u", "one"))}, &head)
	waitFor(t, "the session", func() bool { return st.says(t) == saidOne })
	end()
	if strings.Contains(d.reports.String(), NotStreaming) {
		t.Errorf("reports a failure since repaired:\n%s", d.reports)
	}
}

func TestFollowRefusesPathsAsIDs(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	for _, id := range []string{"", "../x", "a/b", "-r", ".x", "a\x1b[2J", strings.Repeat("a", 129)} {
		if err := Follow(t.Context(), d.cfg, Session{ID: id, Launched: time.Unix(1, 0)}, &fakeStarter{}, nil); err == nil {
			t.Errorf("%q was followed", id)
		}
	}
}

// conversation reads the test session as Follow does.
func (d *fakeDevin) conversation(seen *seenRows) ([]snapshot, bool) {
	d.t.Helper()
	db, err := openDatabase(d.t.Context(), d.cfg.Database)
	if err != nil {
		d.t.Fatal(err)
	}
	defer db.close()
	messages, whole, err := db.conversation(d.t.Context(), testID, seen)
	if err != nil {
		d.t.Fatal(err)
	}
	s, missing := snapshots(messages)
	return s, whole && !missing
}

func ids(shown []snapshot) (out []string) {
	for _, s := range shown {
		out = append(out, s.ID)
	}
	return out
}

func TestDatabaseFollowsCompactions(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	seen := &seenRows{}
	head, from := int64(2), int64(2)
	d.store("other", []row{msg(1, -1, userMessage("not-mine", "x"))}, &from)
	d.store(testID, []row{msg(1, -1, userMessage("a", "1")), msg(2, 1, userMessage("b", "2"))}, &head)
	if got, whole := d.conversation(seen); !slices.Equal(ids(got), []string{"a", "b"}) || !whole {
		t.Errorf("before: %v, whole %v", ids(got), whole)
	}
	const summary = `{"message_id":"sum","role":"user","content":"what happened"}`
	s := msg(3, -1, summary)
	s.summarizedFrom = &from
	head = 4
	d.store(testID, []row{s, msg(4, 3, userMessage("c", "3"))}, &head)
	if got, whole := d.conversation(seen); !slices.Equal(ids(got), []string{"a", "b", "c"}) || !whole {
		t.Errorf("compacted: %v, whole %v", ids(got), whole)
	}
	// Stored again by a resume, without the note of what it was made from.
	head = 6
	d.store(testID, []row{msg(5, -1, summary), msg(6, 5, userMessage("d", "4"))}, &head)
	if got, whole := d.conversation(seen); !slices.Equal(ids(got), []string{"a", "b", "d"}) || !whole {
		t.Errorf("stored again: %v, whole %v", ids(got), whole)
	}
	if got, whole := d.conversation(&seenRows{}); !slices.Equal(ids(got), []string{"a", "b", "d"}) || !whole {
		t.Errorf("stored again, first look: %v, whole %v", ids(got), whole)
	}
}

func TestOpenDatabaseChangesNothing(t *testing.T) {
	t.Parallel()
	missing := filepath.Join(t.TempDir(), "sessions.db")
	if db, err := openDatabase(t.Context(), missing); err == nil {
		db.close()
		t.Error("a missing database opened")
	}
	if _, err := os.Lstat(missing); err == nil {
		t.Error("the database was created")
	}
	d := newFakeDevin(t)
	db, err := openDatabase(t.Context(), d.cfg.Database)
	if err != nil {
		t.Fatal(err)
	}
	defer db.close()
	if _, err := db.tx.ExecContext(t.Context(), `DELETE FROM sessions`); err == nil {
		t.Error("the database could be written")
	}
}
