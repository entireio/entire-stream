package devin

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// session writes a session that ran in dir, last active at active, with one
// message unless empty.
func (d *fakeDevin) session(id, dir string, active int64, empty bool) {
	d.t.Helper()
	d.exec(`INSERT INTO sessions (id, working_directory, created_at, last_activity_at) VALUES (?, ?, 1, ?)`, id, dir, active)
	if !empty {
		d.message(id)
	}
}

func (d *fakeDevin) message(id string) {
	d.t.Helper()
	d.exec(`INSERT INTO message_nodes (session_id, node_id, chat_message, created_at) VALUES (?, 1, ?, 1)`, id, userMessage("m-"+id, "hello from "+id))
	d.exec(`UPDATE sessions SET main_chain_id = 1 WHERE id = ?`, id)
}

func (d *fakeDevin) subfolder() string {
	d.t.Helper()
	dir := filepath.Join(d.cfg.Repo, "sub")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		d.t.Fatal(err)
	}
	return dir
}

func (d *fakeDevin) expect(dir string) Session {
	d.t.Helper()
	s, err := Expect(d.t.Context(), d.cfg, dir)
	if err != nil {
		d.t.Fatal(err)
	}
	return s
}

func (f *fakeStarter) started() (ids []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.starts {
		ids = append(ids, s.SessionID)
	}
	return ids
}

func TestLocate(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	sub := d.subfolder()
	d.session("in-root", d.cfg.Repo, 1, false)
	d.session("in-sub", sub, 1, false)
	d.session("elsewhere", filepath.Dir(d.cfg.Repo), 1, false)
	d.session("beside", d.cfg.Repo+"-two", 1, false)
	d.session("climbs", d.cfg.Repo+string(filepath.Separator)+"..", 1, false)
	d.session("relative", "sub", 1, false)
	for _, c := range []struct {
		id, dir string
		err     error
	}{
		{"in-root", d.cfg.Repo, nil},
		{"in-sub", sub, nil},
		{"elsewhere", "", ErrOutsideCheckout},
		{"beside", "", ErrOutsideCheckout},
		{"climbs", "", ErrOutsideCheckout},
		{"relative", "", ErrOutsideCheckout},
		{"in_root", "", ErrUnknownSession}, // no wildcard
		{"nowhere", "", ErrUnknownSession},
		{"", "", ErrInvalidID},
		{"../in-root", "", ErrInvalidID},
		{"--help", "", ErrInvalidID},
	} {
		s, err := Locate(t.Context(), d.cfg, c.id)
		if !errors.Is(err, c.err) || err == nil && s.ID != c.id || s.Dir != c.dir {
			t.Errorf("Locate(%q) = %+v, %v; want folder %q, error %v", c.id, s, err, c.dir, c.err)
		}
	}
}

func TestLatest(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	sub := d.subfolder()
	latest := func(dir string) (string, error) {
		s, err := Latest(t.Context(), d.cfg, dir)
		return s.ID, err
	}
	if _, err := latest(d.cfg.Repo); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("no session: %v", err)
	}
	d.session("older", d.cfg.Repo, 5, false)
	d.session("newer", d.cfg.Repo, 7, false)
	d.session("of-sub", sub, 9, false)
	d.session("empty", d.cfg.Repo, 9, true)
	d.session("hidden", d.cfg.Repo, 9, false)
	d.exec(`UPDATE sessions SET hidden = 1 WHERE id = 'hidden'`)
	if id, err := latest(d.cfg.Repo); id != "newer" || err != nil {
		t.Errorf("Latest = %q, %v; want newer", id, err)
	}
	if id, err := latest(sub); id != "of-sub" || err != nil {
		t.Errorf("Latest in the subfolder = %q, %v; want of-sub", id, err)
	}
	d.session("twin", d.cfg.Repo, 7, false)
	if id, err := latest(d.cfg.Repo); !errors.Is(err, ErrAmbiguous) || !strings.Contains(err.Error(), "newer and twin") {
		t.Errorf("two equally new: %q, %v", id, err)
	}
	if _, err := latest(filepath.Dir(d.cfg.Repo)); !errors.Is(err, ErrOutsideCheckout) {
		t.Errorf("outside the checkout: %v", err)
	}
}

// A folder reached through a link is the folder: Devin may record either.
func TestLatestThroughALink(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	resolved, err := filepath.EvalSymlinks(d.cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(resolved, link); err != nil {
		t.Skip(err)
	}
	d.session("here", resolved, 1, false)
	d.cfg.Repo = link
	if s, err := Latest(t.Context(), d.cfg, link); s.ID != "here" || err != nil {
		t.Errorf("Latest = %+v, %v", s, err)
	}
	if _, err := Locate(t.Context(), d.cfg, "here"); err != nil {
		t.Error(err)
	}
}

// Before Devin's first run there is no database, nor its folder.
func TestNoDatabaseYet(t *testing.T) {
	t.Parallel()
	cfg := Config{Repo: t.TempDir(), Database: filepath.Join(t.TempDir(), "devin", "cli", "sessions.db")}
	if _, err := Expect(t.Context(), cfg, cfg.Repo); err != nil {
		t.Errorf("Expect: %v", err)
	}
	if _, err := Locate(t.Context(), cfg, "x"); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("Locate: %v", err)
	}
	if got, err := Unstreamed(t.Context(), cfg); len(got) != 0 || err != nil {
		t.Errorf("Unstreamed = %v, %v", got, err)
	}
	if got, err := List(cfg.Repo); len(got) != 0 || err != nil {
		t.Errorf("List = %v, %v", got, err)
	}
	if _, err := os.Lstat(filepath.Join(cfg.Repo, ".entire")); err == nil {
		t.Error("listing created the state folder")
	}
}

func TestListAndUnstreamed(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.session("streamed", d.cfg.Repo, 1767225600, false)
	d.session("older", d.cfg.Repo, 1767225601, false)
	d.session("newer", d.subfolder(), 1767225602, false)
	d.session("empty", d.cfg.Repo, 1767225603, true)
	d.session("elsewhere", filepath.Dir(d.cfg.Repo), 1767225604, false)
	d.session("bad\x1b[2J", d.cfg.Repo, 1767225605, false)
	if err := createLog(d.cfg.Repo, "streamed"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"notes.txt", "-x.redacted.jsonl"} {
		if err := os.WriteFile(filepath.Join(d.cfg.Repo, filepath.FromSlash(LogFolder), name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	names := func(l []Listed) (out []string) {
		for _, s := range l {
			out = append(out, s.ID)
		}
		return out
	}
	got, err := List(d.cfg.Repo)
	if err != nil || !slices.Equal(names(got), []string{"streamed"}) || got[0].Size != 0 {
		t.Errorf("List = %v, %v", got, err)
	}
	got, err = Unstreamed(t.Context(), d.cfg)
	if err != nil || !slices.Equal(names(got), []string{"newer", "older"}) || got[0].Size != -1 {
		t.Fatalf("Unstreamed = %v, %v", got, err)
	}
	want := time.Date(2026, 1, 1, 0, 0, 2, 0, time.UTC)
	if !got[0].Modified.Equal(want) || !timeOf(1767225602000).Equal(want) {
		t.Errorf("last active %v, in milliseconds %v, want %v", got[0].Modified, timeOf(1767225602000), want)
	}
}

func TestFollowTakesTheNewSession(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.session("before", d.cfg.Repo, 1, false)
	st, end := d.follow(d.expect(d.cfg.Repo))
	defer end()
	d.session("elsewhere", filepath.Dir(d.cfg.Repo), 2, false)
	d.session("in-sub", d.subfolder(), 2, false)
	d.session("mine", d.cfg.Repo, 2, true)
	waitFor(t, "the skipped session", func() bool { return strings.Contains(d.reports.String(), "Skipping new Devin session in-sub") })
	if got := st.started(); len(got) != 0 {
		t.Fatalf("streams %v before the session has a message", got)
	}
	d.message("mine")
	waitFor(t, "the session", func() bool { return st.says(t) == "user: hello from mine" })
	// One started later in the same terminal is said, not streamed.
	d.session("second", d.cfg.Repo, 3, false)
	waitFor(t, "the second session", func() bool { return strings.Contains(d.reports.String(), "entire stream devin:second") })
	// So is one from before, once it is used again.
	d.exec(`UPDATE sessions SET last_activity_at = 9 WHERE id = 'before'`)
	waitFor(t, "the session used again", func() bool { return strings.Contains(d.reports.String(), "entire stream devin:before") })
	d.exec(`UPDATE sessions SET last_activity_at = 10 WHERE id IN ('before', 'second')`)
	end()
	if n := strings.Count(d.reports.String(), NotStreaming); n != 2 {
		t.Errorf("said %d times, want once each:\n%s", n, d.reports)
	}
	if got := st.started(); !slices.Equal(got, []string{"mine"}) {
		t.Errorf("streamed %v, want mine", got)
	}
	if strings.Contains(d.reports.String(), "devin:elsewhere") {
		t.Errorf("names sessions that are none of this run's:\n%s", d.reports)
	}
}

// Two new sessions in the folder: neither is streamed, whichever got its
// message first, also once only one is left.
func TestFollowRefusesTwoNewSessions(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	expected := d.expect(d.cfg.Repo)
	d.session("one", d.cfg.Repo, 1, true)
	d.session("two", d.cfg.Repo, 1, false)
	st, end := d.follow(expected)
	defer end()
	waitFor(t, "the refusal", func() bool { return strings.Contains(d.reports.String(), `"one" and "two" appeared together`) })
	d.exec(`DELETE FROM sessions WHERE id = 'one'`)
	end()
	if got := st.started(); len(got) != 0 {
		t.Errorf("streamed %v", got)
	}
	if n := strings.Count(d.reports.String(), NotStreaming); n != 1 {
		t.Errorf("refused %d times:\n%s", n, d.reports)
	}
}

// Devin hides sessions of its own: they aren't this run's.
func TestFollowPassesOverAHiddenSession(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	st, end := d.follow(d.expect(d.cfg.Repo))
	d.exec(`BEGIN`) // seen at once
	d.session("hidden", d.cfg.Repo, 1, false)
	d.exec(`UPDATE sessions SET hidden = 1`)
	d.session("shown", d.cfg.Repo, 1, false)
	d.exec(`COMMIT`)
	waitFor(t, "the session", func() bool { return st.says(t) == "user: hello from shown" })
	end()
	if strings.Contains(d.reports.String(), NotStreaming) {
		t.Errorf("reported:\n%s", d.reports)
	}
}

func TestFollowRefusesANewSessionItCannotName(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	st, end := d.follow(d.expect(d.cfg.Repo))
	d.session("../../x\x1b[2J", d.cfg.Repo, 1, false)
	waitFor(t, "the refusal", func() bool { return strings.Contains(d.reports.String(), NotStreaming) })
	end()
	if len(st.started()) != 0 || strings.Contains(d.reports.String(), "\x1b") {
		t.Errorf("streamed %v, reported %q", st.started(), d.reports)
	}
}

// Reading a database Devin is creating would make its switch to write-ahead
// mode fail. One that stays in another mode is read all the same.
func TestBeingCreated(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	if beingCreated(d.cfg.Database) {
		t.Error("a database in write-ahead mode is taken for a new one")
	}
	path := filepath.Join(t.TempDir(), "sessions.db")
	if !beingCreated(path) {
		t.Error("a missing database is not taken for a new one")
	}
	old := time.Now().Add(-time.Minute)
	for _, content := range [][]byte{nil, append([]byte("SQLite format 3\x00\x10\x00\x01\x01"), make([]byte, 80)...)} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		if !beingCreated(path) {
			t.Errorf("%d bytes written just now are not taken for a new database", len(content))
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
		if beingCreated(path) {
			t.Errorf("%d bytes left alone are still waited for", len(content))
		}
	}
}

func TestWaitingForTheDatabaseIsNoFailure(t *testing.T) {
	t.Parallel()
	reports := &lines{}
	f := &follower{
		ctx: t.Context(), reported: map[string]bool{},
		cfg: Config{Repo: t.TempDir(), Database: filepath.Join(t.TempDir(), "sessions.db"), Report: reports.add},
	}
	if f.look(true); f.failed || reports.String() != "" {
		t.Errorf("failed %v, reported:\n%s", f.failed, reports)
	}
}

func TestFollowSaysSubagentsAreLeftOut(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	head := int64(2)
	d.store(testID, []row{msg(1, -1, userMessage("u", "go")), msg(2, 1,
		`{"message_id":"a","role":"assistant","content":"","tool_calls":[{"id":"c","name":"run_subagent","arguments":{}}]}`)}, &head)
	_, end := d.follow(Session{ID: testID, Dir: d.cfg.Repo})
	waitFor(t, "the line", func() bool { return strings.Contains(d.reports.String(), testID+"'s subagents") })
	end()
}

func TestFollowSaysWhenNoSessionAppeared(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	st, end := d.follow(d.expect(d.cfg.Repo))
	end()
	if len(st.started()) != 0 || !strings.Contains(d.reports.String(), "no new one appeared in") {
		t.Errorf("streamed %v, reported:\n%s", st.started(), d.reports)
	}
}

// A repository can hold a folder whose name is an escape sequence, and these
// lines reach the terminal.
func TestFollowQuotesTheFolder(t *testing.T) {
	t.Parallel()
	if filepath.Separator != '/' {
		t.Skip("no such name on Windows")
	}
	for name, sessions := range map[string][]string{"none": nil, "two": {"one", "two"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := newFakeDevin(t)
			dir := filepath.Join(d.cfg.Repo, "a\x1b[2Jb")
			if err := os.Mkdir(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			s := d.expect(dir)
			for _, id := range sessions {
				d.session(id, dir, 5, false)
			}
			_, end := d.follow(s)
			end()
			if out := d.reports.String(); strings.Contains(out, "\x1b") || !strings.Contains(out, `a\x1b[2Jb"`) {
				t.Errorf("reported:\n%q", out)
			}
		})
	}
}

// Devin's first run creates its folder and database after the launch.
func TestFollowWaitsForTheDatabase(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.cfg.Database = filepath.Join(t.TempDir(), "devin", "cli", "sessions.db")
	st, end := d.follow(d.expect(d.cfg.Repo))
	defer end()
	if err := os.MkdirAll(filepath.Dir(d.cfg.Database), 0o700); err != nil {
		t.Fatal(err)
	}
	d.open()
	d.exec(schema)
	d.session("first", d.cfg.Repo, 1, false)
	waitFor(t, "the session", func() bool { return st.says(t) == "user: hello from first" })
	end()
}
