package agentrun

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// checksDir is an empty edit-checks folder.
func checksDir(t *testing.T) *os.Root {
	t.Helper()
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return dir
}

// session is a live session owned by account.
func session(id, account string) EditSession {
	s := livestream.LiveSession{SessionID: id, Owner: &livestream.LiveOwner{}}
	s.Owner.Identity.AccountID = account
	return EditSession{LiveSession: s}
}

// fGo is the file of the tests; bobOnF, bob alone on it as ids spells it;
// meSub, a subagent's stream of the caller's session.
const (
	fGo    = "f.go"
	bobOnF = fGo + ":bob"
	meSub  = "me/sub"
)

// onFile is fGo with sessions on it, as CheckEdit groups them: one
// overlap, its families' keys beside it.
func onFile(m marks, sessions ...EditSession) ([]EditOverlap, [][]string) {
	ov := EditOverlap{File: fGo}
	var fams []string
	for _, s := range sessions {
		m.addFamily(&ov, &fams, s)
	}
	return []EditOverlap{ov}, [][]string{fams}
}

// ids is the session IDs of overlaps, file by file.
func ids(overlaps []EditOverlap) string {
	var out []string
	for _, ov := range overlaps {
		var s []string
		for _, x := range ov.Sessions {
			s = append(s, x.SessionID)
		}
		out = append(out, ov.File+":"+strings.Join(s, ","))
	}
	return strings.Join(out, ";")
}

// decide is decideEditCheck's answer; it must not fail.
func decide(t *testing.T, dir *os.Root, c EditCheck, ov []EditOverlap, fams [][]string) []EditOverlap {
	t.Helper()
	got, err := decideEditCheck(dir, c, ov, fams)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// subagents is a family rule: an ID's root is what precedes "/".
func subagents(id string) string { root, _, _ := strings.Cut(id, "/"); return root }

// Pause once (an agent that can only deny): the first call about a family
// on a file pauses; every later call goes through and is the go-ahead; a
// new family pauses about itself alone; a family leaving the file pauses
// nothing again.
func TestDecidePausesOncePerFamily(t *testing.T) {
	t.Parallel()
	dir := checksDir(t)
	c := EditCheck{Agent: "a", SessionID: "me", Stage: EditPauseOnce}
	m := marks{}
	ov, fams := onFile(m, session("bob", "B"))
	if got, err := decideEditCheck(dir, c, ov, fams); err != nil || ids(got) != bobOnF {
		t.Fatalf("first: %q %v", ids(got), err)
	}
	for i := range 2 {
		if got, err := decideEditCheck(dir, c, ov, fams); err != nil || got != nil {
			t.Fatalf("call %d after the pause: %q %v", i, ids(got), err)
		}
	}
	if !remembered(dir, editCheckKey(throughCheck, c, fGo, fams[0][0])) {
		t.Error("the call after the pause isn't the go-ahead")
	}
	ov, fams = onFile(m, session("bob", "B"), session("carol", "C"))
	if got := decide(t, dir, c, ov, fams); ids(got) != "f.go:carol" {
		t.Errorf("a new family: %q, want carol alone", ids(got))
	}
	ov, fams = onFile(m, session("bob", "B"))
	if got := decide(t, dir, c, ov, fams); got != nil {
		t.Errorf("after carol left: %q", ids(got))
	}
	// Another agent session, or another file, is paused on its own.
	c2 := c
	c2.SessionID = "me-2"
	if got := decide(t, dir, c2, ov, fams); ids(got) != bobOnF {
		t.Errorf("another agent session: %q", ids(got))
	}
}

// A command whose files are only an inline script's candidates goes ahead
// after a pause without being taken for the go-ahead (it may only read
// them).
func TestDecideCandidateIsNoGoAhead(t *testing.T) {
	t.Parallel()
	dir := checksDir(t)
	c := EditCheck{Agent: "a", SessionID: "me", Stage: EditPauseOnce, Candidate: true}
	ov, fams := onFile(marks{}, session("bob", "B"))
	if got := decide(t, dir, c, ov, fams); ids(got) != bobOnF {
		t.Fatalf("first: %q", ids(got))
	}
	if got := decide(t, dir, c, ov, fams); got != nil {
		t.Fatalf("second: %q", ids(got))
	}
	if remembered(dir, editCheckKey(throughCheck, c, fGo, fams[0][0])) {
		t.Error("a candidate recorded the go-ahead")
	}
}

// An agent that asks: asked at every call until the edit of the call that
// asked ran (that call's EditRan); another call's edit (one that failed
// open after a No) isn't the go-ahead. A script candidate the user allowed
// is: the user said yes.
func TestDecideAsksUntilItsCallRan(t *testing.T) {
	t.Parallel()
	for _, candidate := range []bool{false, true} {
		dir := checksDir(t)
		ov, fams := onFile(marks{}, session("bob", "B"))
		at := func(stage EditStage, call string) []EditOverlap {
			t.Helper()
			got, err := decideEditCheck(dir, EditCheck{Agent: "a", SessionID: "me", Stage: stage, CallID: call, Candidate: candidate}, ov, fams)
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		if ids(at(EditAsk, "c1")) != bobOnF {
			t.Fatal("not asked")
		}
		at(EditRan, "c2") // another call's edit ran
		if ids(at(EditAsk, "c3")) != bobOnF {
			t.Errorf("candidate %v: another call's edit was taken for the go-ahead", candidate)
		}
		at(EditRan, "c3")
		if got := at(EditAsk, "c4"); got != nil {
			t.Errorf("candidate %v: asked again after its call ran: %q", candidate, ids(got))
		}
	}
}

// Without a call ID the question is remembered for the agent session.
func TestDecideAskWithoutACallID(t *testing.T) {
	t.Parallel()
	dir := checksDir(t)
	ov, fams := onFile(marks{}, session("bob", "B"))
	c := EditCheck{Agent: "a", SessionID: "me", Stage: EditAsk}
	if got := decide(t, dir, c, ov, fams); got == nil {
		t.Fatal("not asked")
	}
	c.Stage = EditRan
	if _, err := decideEditCheck(dir, c, ov, fams); err != nil {
		t.Fatal(err)
	}
	c.Stage = EditAsk
	if got := decide(t, dir, c, ov, fams); got != nil {
		t.Errorf("asked again: %q", ids(got))
	}
}

// A family (Options.Family) is one entry, named by its root's when listed,
// keyed by its root and owner: a teammate's subagents with the teammate's
// session, the same ID under another owner apart.
func TestFamiliesGroup(t *testing.T) {
	t.Parallel()
	m := marks{family: subagents}
	ov, fams := onFile(m, session("bob/x1", "B"), session("bob", "B"), session("bob/x2", "B"), session("bob/x3", "M"))
	if got := ids(ov); got != "f.go:bob,bob/x3" {
		t.Errorf("grouped %q", got)
	}
	if len(fams[0]) != 2 || fams[0][0] != "bob\x00B" || fams[0][1] != "bob\x00M" {
		t.Errorf("keys %q", fams[0])
	}
	// Without a family rule each ID is its own.
	ov, _ = onFile(marks{}, session("bob/x1", "B"), session("bob", "B"))
	if got := ids(ov); got != "f.go:bob/x1,bob" {
		t.Errorf("no rule: %q", got)
	}
}

// own: the sessions self marks; the hook's session's family and its
// parents' (an agent that started this one), each only the caller's
// account's when it is known; nothing for a hook without a session.
func TestOwn(t *testing.T) {
	t.Parallel()
	m := marks{self: map[string]bool{"run": true}, account: "ME", family: subagents}
	for _, c := range []struct {
		s       EditSession
		session string
		parents []string
		want    bool
	}{
		{session("run", "ME"), "", nil, true},
		{session("run", "B"), "", nil, false}, // self, but another's
		{session("me", "ME"), "me", nil, true},
		{session(meSub, "ME"), "me", nil, true},
		{session("me", "ME"), meSub, nil, true}, // a subagent's hook: its parent
		{session("me/other", "ME"), meSub, nil, true},
		{session(meSub, "B"), "me", nil, false}, // a teammate's ID of that shape
		{session("mem", "ME"), "me", nil, false},
		{session("codex-top", "ME"), "me", []string{"codex-top"}, true},
		{session("codex-top", "ME"), "", nil, false},
	} {
		if got := m.own(c.s.LiveSession, c.session, c.parents...); got != c.want {
			t.Errorf("own(%s of %s, %q, %q) = %v", c.s.SessionID, c.s.Owner.Identity.AccountID, c.session, c.parents, got)
		}
	}
	// With no account known, the family alone.
	if !(marks{family: subagents}).own(session(meSub, "B").LiveSession, "me") {
		t.Error("no account: the family isn't own")
	}
}

// Of calls racing to record a family's pause, exactly one makes it.
func TestRememberNewRace(t *testing.T) {
	t.Parallel()
	dir := checksDir(t)
	var made sync.Map
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			if ok, err := rememberNew(dir, "p"); err == nil && ok {
				made.Store(i, true)
			}
		})
	}
	wg.Wait()
	n := 0
	made.Range(func(any, any) bool { n++; return true })
	if n != 1 {
		t.Errorf("%d made the record, want one", n)
	}
}

// The memory keeps what is in use: past maxEditCheckAge unused, a record
// goes; past maxEditChecks, the least recently used (a record found is
// touched) go first.
func TestPruneEditChecksLeastRecentlyUsed(t *testing.T) {
	t.Parallel()
	dir := checksDir(t)
	now := time.Now()
	for i := range maxEditChecks + 10 {
		name := fmt.Sprintf("r%04d", i)
		if err := remember(dir, name); err != nil {
			t.Fatal(err)
		}
		when := now.Add(-time.Duration(maxEditChecks+10-i) * time.Minute)
		if err := dir.Chtimes(name, when, when); err != nil {
			t.Fatal(err)
		}
	}
	old := now.Add(-maxEditCheckAge - time.Hour)
	if err := remember(dir, "stale"); err != nil {
		t.Fatal(err)
	}
	if err := dir.Chtimes("stale", old, old); err != nil {
		t.Fatal(err)
	}
	if !remembered(dir, "r0000") { // the oldest, used now
		t.Fatal("r0000 not there")
	}
	pruneEditChecks(dir)
	entries, err := os.ReadDir(dir.Name())
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if len(names) != maxEditChecks || slices.Contains(names, "stale") || !slices.Contains(names, "r0000") || slices.Contains(names, "r0001") {
		t.Errorf("kept %d records (stale %v, r0000 %v, r0001 %v)", len(names), slices.Contains(names, "stale"), slices.Contains(names, "r0000"), slices.Contains(names, "r0001"))
	}
}
