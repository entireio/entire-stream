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

// saidOurs is a stream of the prompt "ours" alone.
const saidOurs = "user: ours"

// clock is a time n seconds into the test's day, as Devin writes it.
func clock(n int) time.Time { return time.Date(2026, 12, 27, 0, 0, n, 0, time.UTC) }

func said(role, id string, at int) string {
	return `{"message_id":"` + id + `","role":"` + role + `","content":"` + id +
		`","metadata":{"is_user_input":true,"created_at":"` + clock(at).Format(time.RFC3339Nano) + `"}}`
}

func prompt(id string, at int) string { return said("user", id, at) }
func answer(id string, at int) string { return said("assistant", id, at) }

// say stores messages, one after the other, as all of the session's so far.
func (d *fakeDevin) say(messages ...string) {
	d.t.Helper()
	rows := make([]row, 0, len(messages))
	for i, m := range messages {
		rows = append(rows, msg(int64(i+1), int64(i), m))
	}
	rows[0].parent = nil
	head := int64(len(messages))
	d.store(testID, rows, &head)
}

func (d *fakeDevin) moveTo(dir string) {
	d.t.Helper()
	d.exec(`UPDATE sessions SET working_directory = ? WHERE id = ?`, dir, testID)
}

// resume follows the session as a run that started devin at launched.
func (d *fakeDevin) resume(launched time.Time) (*fakeStarter, func()) {
	d.t.Helper()
	s, err := Locate(d.t.Context(), d.cfg, testID)
	if err != nil {
		d.t.Fatal(err)
	}
	s.Launched = launched
	return d.follow(s)
}

func (d *fakeDevin) reported(what string) func() bool {
	return func() bool { return strings.Contains(d.reports.String(), what) }
}

func TestBelonging(t *testing.T) {
	t.Parallel()
	shown := func(role, id string, at int) snapshot {
		return snapshot{ID: id, Role: role, TS: clock(at).Format(time.RFC3339Nano)}
	}
	all := []snapshot{
		shown(roleAssistant, "before-any-prompt", 11),
		shown(roleUser, "old", 1),
		shown(roleAssistant, "late-answer-to-old", 12), // of a turn begun elsewhere
		shown(roleUser, "logged", 2),
		shown(roleAssistant, "after-logged", 12), // maybe continued elsewhere
		shown(roleUser, "ours", 10),
		shown(roleAssistant, "skewed-answer", 9), // the turn counts, not its clock
		{ID: "undated", Role: roleUser},
		shown(roleAssistant, "after-undated", 13),
		{Role: roleUser, TS: clock(14).Format(time.RFC3339Nano), hidden: true},
		shown(roleAssistant, "answer-to-our-image", 15),
		{Role: roleUser, TS: clock(3).Format(time.RFC3339Nano), hidden: true},
		shown(roleAssistant, "answer-to-an-old-image", 16),
		shown(roleUser, "last", 20),
		shown(roleAssistant, "last-answer", 22),
		shown(roleUser, "after-exit", 21),
		shown(roleAssistant, "after-exit-answer", 21),
	}
	ours, others := belonging(all, func(id string) bool { return id == "logged" }, clock(10), clock(20))
	want := []string{"logged", "ours", "skewed-answer", "answer-to-our-image", "last", "last-answer"}
	if !slices.Equal(ids(ours), want) || others != len(all)-len(want)-2 {
		t.Errorf("belong: %v, %d left out; want %v", ids(ours), others, want)
	}
	if ours, _ := belonging(all, func(string) bool { return false }, clock(10), time.Time{}); !slices.Contains(ids(ours), "after-exit") {
		t.Errorf("a prompt while devin runs is left out: %v", ids(ours))
	}
}

// Begun in another repository and resumed here: only what is said here is
// written, also by the runs after.
func TestFollowASessionBegunElsewhere(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	elsewhere := []string{prompt("theirs", 1), answer("their-answer", 2)}
	d.say(elsewhere...)
	here := append(slices.Clone(elsewhere), prompt("ours", 11), answer("our-answer", 12))
	st, end := d.resume(clock(10))
	waitFor(t, "the notice", d.reported("so it is left out"))
	d.say(here...)
	waitFor(t, "our turn", func() bool { return st.says(t) == "user: ours\nassistant: our-answer" })
	end()

	// Between the runs it went on elsewhere again.
	d.say(append(here, prompt("theirs-again", 21), answer("their-second", 22), prompt("ours-again", 31))...)
	st, end = d.resume(clock(30))
	waitFor(t, "the second run", func() bool {
		return st.says(t) == "user: ours\nassistant: our-answer\nuser: ours-again"
	})
	end()
	if strings.Contains(string(st.log(t)), "their") {
		t.Errorf("the log has the other repository's messages:\n%s", st.log(t))
	}
}

// Moving to another repository ends the stream before anything said there is
// written, and coming back during the run doesn't start it again.
func TestFollowASessionThatMovesAwayAndBack(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.say(prompt("ours", 11))
	st, end := d.resume(clock(10))
	waitFor(t, "our turn", func() bool { return st.says(t) == saidOurs })
	d.exec(`BEGIN`) // Devin's two writes, seen at once
	d.moveTo(filepath.Join(filepath.Dir(d.cfg.Repo), "other"))
	d.say(prompt("ours", 11), prompt("theirs", 12))
	d.exec(`COMMIT`)
	waitFor(t, "the stop", d.reported("isn't a folder of this checkout"))
	d.moveTo(d.cfg.Repo)
	d.say(prompt("ours", 11), prompt("theirs", 12), prompt("back", 13))
	time.Sleep(minGap + poll)
	end()
	if s := st.says(t); s != saidOurs {
		t.Errorf("streamed:\n%s", s)
	}
	if got := st.session.calls.String(); got != "ended\nflush\nstop" {
		t.Errorf("the stream was %q, want it ended", got)
	}
}

// Open in both places: whichever folder Devin noted at a look decides, and
// the first look that finds the other one is the last.
func TestFollowASessionOpenInTwoRepositories(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.say(prompt("ours", 11))
	d.moveTo(d.subfolder()) // inside this checkout: still ours
	st, end := d.resume(clock(10))
	waitFor(t, "our turn", func() bool { return st.says(t) == saidOurs })
	d.moveTo("/other/repository")
	for i := range 3 {
		d.say([]string{prompt("ours", 11), answer("theirs-1", 12), prompt("theirs-2", 13), prompt("theirs-3", 14)}[:i+2]...)
		time.Sleep(minGap / 2)
	}
	end()
	if s := string(st.log(t)); strings.Contains(s, "theirs") {
		t.Errorf("logged:\n%s", s)
	}
}

// The report of a move names a command and where to run it: it works there,
// and not in the checkout the session left.
func TestFollowSaysWhereToStreamAMovedSession(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.say(prompt("ours", 11))
	st, end := d.resume(clock(10))
	waitFor(t, "our turn", func() bool { return st.says(t) == saidOurs })
	other := t.TempDir()
	d.moveTo(other)
	waitFor(t, "the move to be reported", d.reported("run this in that folder: entire stream devin:"+testID))
	end()
	if _, err := Locate(t.Context(), d.cfg, testID); !errors.Is(err, ErrOutsideCheckout) {
		t.Errorf("in the checkout it left: %v", err)
	}
	there := d.cfg
	there.Repo = other
	if _, err := Locate(t.Context(), there, testID); err != nil {
		t.Errorf("in the folder it moved to: %v", err)
	}
}

// Found in another folder at the first look, nothing starts.
func TestFollowASessionThatMovedBeforeTheFirstLook(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.say(prompt("ours", 11))
	s, err := Locate(t.Context(), d.cfg, testID)
	if err != nil {
		t.Fatal(err)
	}
	s.Launched = clock(10)
	d.moveTo("/other/repository")
	st, end := d.follow(s)
	end()
	if got := st.started(); len(got) != 0 {
		t.Errorf("streamed %v", got)
	}
}

// A new session that Devin filled with an older one's messages (a fork).
func TestFollowANewSessionWithOldMessages(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	s := d.expect(d.cfg.Repo)
	s.Launched = clock(10)
	st, end := d.follow(s)
	d.say(prompt("copied", 1), answer("copied-answer", 2), prompt("ours", 11))
	waitFor(t, "our turn", func() bool { return st.says(t) == saidOurs })
	end()
}

// A prompt that is an image alone isn't shown, but begins its turn: ours, and
// after ours one from before the launch.
func TestFollowAnImageAlone(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	image := func(id string, at int) string {
		return strings.Replace(prompt(id, at), `"content":"`+id+`"`, `"content":[{"type":"image"}]`, 1)
	}
	d.say(image("image", 11), answer("seen", 12), prompt("ours", 13), image("old-image", 1), answer("theirs", 14))
	st, end := d.resume(clock(10))
	waitFor(t, "our turns", func() bool { return st.says(t) == "assistant: seen\nuser: ours" })
	end()
	if s := string(st.log(t)); strings.Contains(s, "theirs") {
		t.Errorf("logged:\n%s", s)
	}
}

// What an earlier run wrote stays as it is: the result Devin stored since, or
// the message gone since, may be another repository's doing.
func TestFollowLeavesEarlierRunsMessages(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	call := strings.Replace(answer("call", 12), `"metadata"`, `"tool_calls":[{"id":"c1","name":"read","arguments":{}}],"metadata"`, 1)
	d.say(prompt("ours", 11), call, prompt("gone", 13))
	st, end := d.resume(clock(10))
	waitFor(t, "the first run", func() bool { return strings.Contains(st.says(t), "gone") })
	end()
	before := string(st.log(t))

	result := `{"message_id":"r","role":"tool","tool_call_id":"c1","content":"their secret"}`
	d.exec(`DELETE FROM message_nodes`)
	d.say(prompt("ours", 11), call, result, prompt("again", 21))
	st, end = d.resume(clock(20))
	waitFor(t, "the second run", func() bool { return strings.Contains(st.says(t), "again") })
	end()
	if added, ok := strings.CutPrefix(string(st.log(t)), before); !ok || strings.Count(added, "\n") != 1 || strings.Contains(added, "secret") {
		t.Errorf("the second run logged, after\n%s:\n%s", before, added)
	}
}

// Sent once this run's devin exited, before the last read: another devin's.
func TestFollowLeavesOutWhatIsSentAfterTheExit(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	d.say(prompt("ours", 11))
	s, err := Locate(t.Context(), d.cfg, testID)
	if err != nil {
		t.Fatal(err)
	}
	s.Launched = clock(10)
	st, exited, done := &fakeStarter{}, make(chan struct{}), make(chan error, 1)
	go func() { done <- Follow(t.Context(), d.cfg, s, st, exited) }()
	waitFor(t, "our turn", func() bool { return st.says(t) == saidOurs })
	close(exited)
	time.Sleep(50 * time.Millisecond) // for Follow to note it
	late := strings.Replace(prompt("late", 0), clock(0).Format(time.RFC3339Nano), time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano), 1)
	d.say(prompt("ours", 11), late)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !d.reported("so it is left out")() || strings.Contains(string(st.log(t)), "late") {
		t.Errorf("logged:\n%s\nreported:\n%s", st.log(t), d.reports)
	}
}

func TestFollowNeedsALaunch(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	if err := Follow(t.Context(), d.cfg, Session{ID: testID, Dir: d.cfg.Repo}, &fakeStarter{}, nil); err == nil {
		t.Error("followed a session no run started")
	}
}

// Another repository inside the checkout is not the checkout.
func TestNestedRepositories(t *testing.T) {
	t.Parallel()
	for _, nested := range []struct {
		name string
		git  func(path string) error
	}{
		{"repository", func(p string) error { return os.Mkdir(p, 0o700) }},
		{"submodule or worktree", func(p string) error { return os.WriteFile(p, []byte("gitdir: elsewhere\n"), 0o600) }},
	} {
		t.Run(nested.name, func(t *testing.T) {
			t.Parallel()
			d := newFakeDevin(t)
			top := d.subfolder()
			deep := filepath.Join(top, "pkg")
			if err := errors.Join(os.Mkdir(deep, 0o700), os.Mkdir(filepath.Join(d.cfg.Repo, gitEntry), 0o700)); err != nil {
				t.Fatal(err)
			}
			d.say(prompt("ours", 11))
			st, end := d.resume(clock(10))
			waitFor(t, "our turn", func() bool { return st.says(t) == saidOurs })
			if err := nested.git(filepath.Join(top, gitEntry)); err != nil {
				t.Fatal(err)
			}
			for _, dir := range []string{top, deep} {
				d.moveTo(dir)
				if _, err := Locate(t.Context(), d.cfg, testID); !errors.Is(err, ErrOutsideCheckout) {
					t.Errorf("Locate in %s: %v", dir, err)
				}
				if _, err := Latest(t.Context(), d.cfg, dir); !errors.Is(err, ErrOutsideCheckout) {
					t.Errorf("Latest in %s: %v", dir, err)
				}
				if _, err := Expect(t.Context(), d.cfg, dir); !errors.Is(err, ErrOutsideCheckout) {
					t.Errorf("Expect in %s: %v", dir, err)
				}
			}
			d.session("listed", deep, 1, false)
			if got, err := Unstreamed(t.Context(), d.cfg); len(got) != 0 || err != nil {
				t.Errorf("listed %v, %v", got, err)
			}
			d.say(prompt("ours", 11), prompt("theirs", 12))
			end()
			if s := st.says(t); s != saidOurs {
				t.Errorf("streamed:\n%s", s)
			}
		})
	}
}

// A folder that is gone, or a link that leads out, can't be told ours.
func TestFoldersThatCannotBeTold(t *testing.T) {
	t.Parallel()
	d := newFakeDevin(t)
	link := filepath.Join(d.cfg.Repo, "link")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Skip(err)
	}
	d.say(prompt("ours", 11))
	for _, dir := range []string{link, filepath.Join(d.cfg.Repo, "gone")} {
		d.moveTo(dir)
		if _, err := Locate(t.Context(), d.cfg, testID); !errors.Is(err, ErrOutsideCheckout) {
			t.Errorf("Locate in %s: %v", dir, err)
		}
	}
}

func TestListRefusesLogsOfAnotherRepository(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	if err := createLog(repo, testID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".entire", "tmp", gitEntry), []byte("gitdir: elsewhere\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := List(repo); err == nil {
		t.Errorf("listed %v", got)
	}
}
