package claude

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// Locate finds a session in the store of a folder inside the checkout
// (reading past a first line without cwd), and refuses an invalid ID, a
// subagent ID, an unknown session, one that ran outside the checkout (in a
// sibling sharing its prefix too), and a symlinked transcript or store, each
// with its own error.
func TestLocate(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	sub := filepath.Join(e.repo, "sub dir")
	write(t, e.transcript(sub, sessionID), snapshotLine, userLine(sub, sessionID))
	s, err := Locate(e.cfg, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != sessionID || s.Dir != sub || s.Transcript != e.transcript(sub, sessionID) {
		t.Fatalf("session = %+v", s)
	}
	// It is followed from that store.
	f := follow(t, e.cfg, s, &fakeStarter{})
	f.startedOnce(sessionID)

	_, err = Locate(e.cfg, "../etc/passwd")
	errorIs(t, "an invalid ID", err, ErrInvalidID)
	_, err = Locate(e.cfg, sessionID+":agent:a1")
	errorIs(t, "a subagent ID", err, ErrSubagentID)
	if err == nil || !strings.Contains(err.Error(), `"`+sessionID+`"`) {
		t.Errorf("the subagent refusal does not name its root: %v", err)
	}
	_, err = Locate(e.cfg, "0d4c8a7e-0000-4000-8000-000000000000")
	errorIs(t, "an unknown session", err, ErrUnknownSession)
	_, err = Locate(Config{Repo: e.repo, ClaudeHome: filepath.Join(t.TempDir(), "none")}, sessionID)
	errorIs(t, "no projects directory", err, ErrUnknownSession)

	const elsewhere, sibling, linked, linkedStore = "e1", "e2", "l1", "l2"
	write(t, e.transcript("/elsewhere", elsewhere), userLine("/elsewhere", elsewhere))
	_, err = Locate(e.cfg, elsewhere)
	errorIs(t, "outside the checkout", err, ErrOutsideCheckout)
	if err == nil || !strings.Contains(err.Error(), "/elsewhere") {
		t.Errorf("the refusal does not say where the session ran: %v", err)
	}
	other := e.repo + "-other"
	write(t, e.transcript(other, sibling), userLine(other, sibling))
	_, err = Locate(e.cfg, sibling)
	errorIs(t, "a sibling sharing the prefix", err, ErrOutsideCheckout)

	target := filepath.Join(t.TempDir(), "real.jsonl")
	write(t, target, userLine(e.repo, linked))
	if err := os.MkdirAll(e.store(e.repo), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, e.transcript(e.repo, linked)); err != nil {
		t.Fatal(err)
	}
	_, err = Locate(e.cfg, linked)
	errorIs(t, "a symlinked transcript", err, ErrNotRegular)

	realStore := t.TempDir()
	write(t, filepath.Join(realStore, linkedStore+".jsonl"), userLine(e.repo, linkedStore))
	if err := os.Symlink(realStore, e.store(filepath.Join(e.repo, "linked"))); err != nil {
		t.Fatal(err)
	}
	_, err = Locate(e.cfg, linkedStore)
	errorIs(t, "a symlinked store", err, ErrNotRegular)
}

// Expect refuses a launch folder outside the checkout and an invalid ID.
func TestExpectRefuses(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	_, err := Expect(e.cfg, e.repo+"-other", sessionID)
	errorIs(t, "a sibling folder", err, ErrOutsideCheckout)
	_, err = Expect(e.cfg, filepath.Join(e.repo, ".."), sessionID)
	errorIs(t, "a parent folder", err, ErrOutsideCheckout)
	_, err = Expect(e.cfg, e.repo, "a/b")
	errorIs(t, "an invalid ID", err, ErrInvalidID)
	_, err = Expect(e.cfg, e.repo, sessionID+":agent:x")
	errorIs(t, "a subagent ID", err, ErrSubagentID)
}

// List returns the sessions of the checkout root and its folders, newest
// first, with the folder each ran in, its last write and size; a sibling
// sharing the checkout's encoded prefix, other projects and links are left
// out.
func TestList(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	sub := filepath.Join(e.repo, "sub")
	other := e.repo + "-other"
	now := time.Now().Truncate(time.Second)
	sessions := []struct {
		dir, id string
		age     time.Duration
	}{
		{e.repo, "old", 3 * time.Hour},
		{sub, "new", time.Minute},
		{e.repo, "mid", time.Hour},
		{other, "sibling", 0},    // shares the prefix, ran outside
		{"/elsewhere", "far", 0}, // another project
	}
	for _, s := range sessions {
		path := e.transcript(s.dir, s.id)
		write(t, path, snapshotLine, userLine(s.dir, s.id))
		if err := os.Chtimes(path, now.Add(-s.age), now.Add(-s.age)); err != nil {
			t.Fatal(err)
		}
	}
	write(t, filepath.Join(e.store(e.repo), "old", "subagents", "agent-a1.jsonl"), userLine(e.repo, "old"))
	target := filepath.Join(t.TempDir(), "x.jsonl")
	write(t, target, userLine(e.repo, "linked"))
	if err := os.Symlink(target, e.transcript(e.repo, "linked")); err != nil {
		t.Fatal(err)
	}

	listed, err := List(e.cfg)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, l := range listed {
		ids = append(ids, l.ID)
	}
	if want := []string{"new", "mid", "old"}; !slices.Equal(ids, want) {
		t.Fatalf("listed %v, want %v", ids, want)
	}
	size := int64(len(snapshotLine) + len(userLine(sub, "new")))
	if l := listed[0]; l.Dir != sub || !l.Modified.Equal(now.Add(-time.Minute)) || l.Size != size {
		t.Fatalf("listed[0] = %+v, want dir %s, size %d", l, sub, size)
	}

	// No Claude home yet: nothing.
	if listed, err := List(Config{Repo: e.repo, ClaudeHome: filepath.Join(t.TempDir(), "none")}); err != nil || len(listed) != 0 {
		t.Fatalf("listed %v, %v", listed, err)
	}
}

// A busy sibling whose store shares the checkout's prefix (/repo-other
// for /repo) doesn't hide the checkout's older sessions from List.
func TestListPastABusySibling(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	t0 := time.Now().Add(-time.Hour).Truncate(time.Second)
	session := func(dir, id string, at time.Time) {
		path := e.transcript(dir, id)
		write(t, path, userLine(dir, id))
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	session(e.repo, "mine", t0)
	for i := range sessionfiles.MaxListed + 10 {
		session(e.repo+"-other", fmt.Sprintf("o%d", i), t0.Add(time.Duration(i+1)*time.Second))
	}
	listed, err := List(e.cfg)
	if err != nil || len(listed) != 1 || listed[0].ID != "mine" {
		t.Fatalf("List = %+v, %v; want only mine", listed, err)
	}
}

// Latest is the newest transcript of the folder's own store (what claude
// --continue continues there): not a subfolder's, not a link; none is
// ErrUnknownSession.
func TestLatest(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	_, err := Latest(e.cfg, e.repo)
	errorIs(t, "no store yet", err, ErrUnknownSession)
	_, err = Latest(e.cfg, e.repo+"-other")
	errorIs(t, "a sibling folder", err, ErrOutsideCheckout)
	now := time.Now().Truncate(time.Second)
	for _, s := range []struct {
		dir, id string
		age     time.Duration
	}{{e.repo, "l-old", time.Hour}, {e.repo, "l-new", time.Minute}, {filepath.Join(e.repo, "sub"), "l-sub", 0}} {
		path := e.transcript(s.dir, s.id)
		write(t, path, userLine(s.dir, s.id))
		if err := os.Chtimes(path, now.Add(-s.age), now.Add(-s.age)); err != nil {
			t.Fatal(err)
		}
	}
	target := filepath.Join(t.TempDir(), "x.jsonl")
	write(t, target, userLine(e.repo, "linked"))
	if err := os.Symlink(target, e.transcript(e.repo, "linked")); err != nil {
		t.Fatal(err)
	}
	l, err := Latest(e.cfg, e.repo)
	if err != nil || l.ID != "l-new" || l.Dir != e.repo {
		t.Fatalf("latest = %+v, %v; want l-new in %s", l, err, e.repo)
	}
}

// A copy of the session whose cwd can't be read (no cwd in its first lines,
// or a first line over the read limit) is skipped like one outside the
// checkout; when it is the only copy, its read problem is the refusal.
func TestLocateSkipsAnUnreadableCopy(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	good := filepath.Join(e.repo, "good")
	write(t, e.transcript(filepath.Join(e.repo, "a"), sessionID), snapshotLine)
	write(t, e.transcript(good, sessionID), userLine(good, sessionID))
	write(t, e.transcript(filepath.Join(e.repo, "z"), sessionID), strings.Repeat("x", maxCWDBytes+1))
	s, err := Locate(e.cfg, sessionID)
	if err != nil {
		t.Fatalf("Locate: %v", err)
	}
	if s.Dir != good {
		t.Fatalf("located %+v, want the copy in %s", s, good)
	}

	const only = "0d4c8a7e-0000-4000-8000-00000000000a"
	write(t, e.transcript(e.repo, only), snapshotLine)
	_, err = Locate(e.cfg, only)
	if err == nil || !strings.Contains(err.Error(), "no working directory") || !strings.Contains(err.Error(), e.transcript(e.repo, only)) {
		t.Fatalf("err = %v, want the read problem with the transcript's path", err)
	}
}
