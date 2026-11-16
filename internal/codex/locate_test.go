package codex

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// rolloutAt writes session id's first file, run in cwd, in day, changed
// at mod.
func rolloutAt(t *testing.T, cfg Config, day, id, cwd, extra string, mod time.Time) {
	t.Helper()
	path := writeRollout(t, cfg, day, "rollout-2030-01-02T03-04-05-"+id+".jsonl", strings.Replace(metaLine(cwd, extra), rolloutID, id, 1))
	if err := os.Chtimes(path, mod, mod); err != nil {
		t.Fatal(err)
	}
}

// List reads the saved sessions: the checkout's
// sessions, newest change first (a continuation's included), not other
// folders', sub-agents' or continuations as sessions of their own.
func TestList(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	sub := filepath.Join(cfg.Repo, "sub")
	base := time.Unix(1_900_000_000, 0)
	rolloutAt(t, cfg, "2030/01/02", threadA, cfg.Repo, "", base.Add(10*time.Second))
	rolloutAt(t, cfg, "2030/01/02", threadB, sub, "", base.Add(30*time.Second))
	rolloutAt(t, cfg, "2030/01/02", threadC, t.TempDir(), "", base.Add(40*time.Second))
	rolloutAt(t, cfg, "2030/01/03", threadD, cfg.Repo, "", base.Add(20*time.Second))
	rolloutAt(t, cfg, "2030/01/03", threadF, cfg.Repo, `"source":{"subagent":{"thread_spawn":{}}}`, base.Add(50*time.Second))
	cont := writeRollout(t, cfg, "2030/01/04", "rollout-2030-01-04T03-04-05-"+threadA+"_"+threadE+".jsonl", metaLine(cfg.Repo, ""))
	if err := os.Chtimes(cont, base.Add(60*time.Second), base.Add(60*time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := List(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, l := range got {
		ids = append(ids, l.ID)
	}
	if want := []string{threadA, threadB, threadD}; !slices.Equal(ids, want) {
		t.Fatalf("List = %v, want %v", ids, want)
	}
	if got[1].Dir != sub || !got[1].Updated.Equal(base.Add(30*time.Second)) || !got[0].Updated.Equal(base.Add(60*time.Second)) {
		t.Fatalf("listed = %+v", got)
	}
}

// List shows at most 200 of the checkout's sessions, the newest.
func TestListTrimsTo200(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	base := time.Unix(1_900_000_000, 0)
	for i := range 250 {
		rolloutAt(t, cfg, "2030/01/02", fmt.Sprintf("01a17007-0000-7000-8001-%012d", i+100), cfg.Repo, "", base.Add(time.Duration(i)*time.Second))
	}
	got, err := List(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != listLimit || !got[0].Updated.Equal(base.Add(249*time.Second)) || !got[listLimit-1].Updated.Equal(base.Add(50*time.Second)) {
		t.Fatalf("listed %d, newest %v, last %v; want the newest 200", len(got), got[0].Updated, got[len(got)-1].Updated)
	}
}

// symlinkedCheckout is cfg with Repo replaced by a link to it.
func symlinkedCheckout(t *testing.T, cfg Config) Config {
	t.Helper()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(cfg.Repo, link); err != nil {
		t.Fatal(err)
	}
	cfg.Repo = link
	return cfg
}

// A day folder of more than 65,536 entries is left out of the listing,
// with a note; the other folders' sessions are listed.
func TestListSkipsAnOverfullFolder(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	r := &reports{}
	cfg.Report = r.report
	base := time.Unix(1_900_000_000, 0)
	rolloutAt(t, cfg, "2030/01/02", threadA, cfg.Repo, "", base)
	full := filepath.Join(cfg.CodexHome, "sessions", "2030", "01", "03")
	if err := os.MkdirAll(full, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := range maxRolloutEntries + 1 {
		f, err := os.Create(filepath.Join(full, strconv.Itoa(i)))
		if err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	got, err := List(t.Context(), cfg)
	if err != nil || len(got) != 1 || got[0].ID != threadA {
		t.Fatalf("List = %+v, %v", got, err)
	}
	if r.count("more than 65536 entries") != 1 {
		t.Fatalf("reports %q", r.all())
	}
}

// Latest is resume --last's session: the newest interactive session run in
// the folder, by its files' newest change (a continuation's included), not
// a sub-agent's, a headless one's or another folder's; through a linked
// checkout too.
func TestLatest(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	sub := filepath.Join(cfg.Repo, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	base := time.Unix(1_900_000_000, 0)
	rolloutAt(t, cfg, "2030/01/02", threadA, cfg.Repo, "", base.Add(10*time.Second))
	rolloutAt(t, cfg, "2030/01/02", threadB, cfg.Repo, `"source":"vscode"`, base.Add(20*time.Second))
	rolloutAt(t, cfg, "2030/01/02", threadC, sub, "", base.Add(50*time.Second))
	rolloutAt(t, cfg, "2030/01/03", threadD, cfg.Repo, `"source":"exec"`, base.Add(60*time.Second))
	rolloutAt(t, cfg, "2030/01/03", threadF, cfg.Repo, `"source":{"subagent":{"thread_spawn":{}}}`, base.Add(70*time.Second))
	linked := symlinkedCheckout(t, cfg)
	for _, c := range []struct {
		cfg  Config
		dir  string
		want string
	}{
		{cfg, cfg.Repo, threadB},
		{cfg, sub, threadC},
		{linked, filepath.Join(linked.Repo, "sub"), threadC},
	} {
		got, err := Latest(c.cfg, c.dir)
		if err != nil || got.ID != c.want {
			t.Errorf("Latest(%s) = %+v, %v; want %s", c.dir, got, err, c.want)
		}
	}
	// A continuation makes its session the newest.
	cont := writeRollout(t, cfg, "2030/01/04", "rollout-2030-01-04T03-04-05-"+threadA+"_"+threadE+".jsonl", metaLine(cfg.Repo, ""))
	if err := os.Chtimes(cont, base.Add(90*time.Second), base.Add(90*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got, err := Latest(cfg, cfg.Repo); err != nil || got.ID != threadA {
		t.Errorf("Latest after a continuation = %+v, %v; want %s", got, err, threadA)
	}
	empty := filepath.Join(cfg.Repo, "empty")
	if err := os.Mkdir(empty, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := Latest(cfg, empty); !errors.Is(err, ErrUnknownSession) {
		t.Errorf("Latest of a folder without sessions: %v, want ErrUnknownSession", err)
	}
	if _, err := Latest(cfg, t.TempDir()); !errors.Is(err, ErrOutsideCheckout) {
		t.Errorf("Latest outside the checkout: %v, want ErrOutsideCheckout", err)
	}
}

// Resume is the session's first file, run in its cwd; Expect refuses a
// folder outside the checkout and notes today's and tomorrow's rollouts.
func TestResumeAndExpect(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	sub := filepath.Join(cfg.Repo, "sub")
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), metaLine(sub, "")+rolloutTurns)
	s, err := Resume(cfg, rolloutID)
	if err != nil || s.ID != rolloutID || s.Dir != sub || s.rollout.Path != path {
		t.Fatalf("Resume = %+v, %v", s, err)
	}
	if _, err := Resume(cfg, threadA); !errors.Is(err, ErrUnknownSession) {
		t.Fatalf("Resume of an unknown session: %v", err)
	}
	if _, err := Expect(cfg, t.TempDir()); !errors.Is(err, ErrOutsideCheckout) {
		t.Fatalf("Expect outside the checkout: %v", err)
	}
	now := time.Now()
	today := writeRollout(t, cfg, dayFolder(now), rolloutName(threadA), metaLine(cfg.Repo, ""))
	tomorrow := writeRollout(t, cfg, dayFolder(now.AddDate(0, 0, 1)), rolloutName(threadB), metaLine(cfg.Repo, ""))
	e, err := Expect(cfg, cfg.Repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{today, tomorrow} {
		rel, err := filepath.Rel(filepath.Join(cfg.CodexHome, "sessions"), p)
		if err != nil {
			t.Fatal(err)
		}
		if !e.before[filepath.ToSlash(rel)] {
			t.Errorf("Expect did not note %s: %v", rel, e.before)
		}
	}
	if e.ID != "" || e.Dir != cfg.Repo {
		t.Fatalf("Expect = %+v", e)
	}
}

func TestFirstFileID(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]string{
		rolloutName(threadA): threadA,
		"rollout-2030-01-02T03-04-05-" + threadA + "_" + threadB + ".jsonl": "",
		rolloutName(threadA) + ".zst":                                       "",
		"rollout-2030-01-02T03-04-05-not-an-id.jsonl":                       "",
		"history.jsonl": "",
	} {
		if got := firstFileID(name); got != want {
			t.Errorf("firstFileID(%q) = %q, want %q", name, got, want)
		}
	}
}

// Latest skips sessions Codex compressed: a newer compressed one gives way
// to the newest plain one, and List leaves compressed ones out too.
func TestLatestSkipsCompressed(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	base := time.Unix(1_900_000_000, 0)
	rolloutAt(t, cfg, "2030/01/02", threadA, cfg.Repo, "", base)
	writeRollout(t, cfg, "2030/01/02", rolloutName(threadB)+".zst", "compressed")
	newer := base.Add(10 * time.Second)
	if err := os.Chtimes(filepath.Join(cfg.CodexHome, rolloutsFolder, "2030/01/02", rolloutName(threadB)+".zst"), newer, newer); err != nil {
		t.Fatal(err)
	}
	if got, err := Latest(cfg, cfg.Repo); err != nil || got.ID != threadA {
		t.Fatalf("Latest = %+v, %v; want %s", got, err, threadA)
	}
	if got, err := List(t.Context(), cfg); err != nil || len(got) != 1 || got[0].ID != threadA {
		t.Fatalf("List = %+v, %v", got, err)
	}
}

// List shows the sessions users started, from any client, not Codex's
// internal work or custom sources.
func TestListLeavesOutInternalSessions(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	base := time.Unix(1_900_000_000, 0)
	ids := map[string]string{
		threadA: `"source":"cli"`, threadB: `"source":"exec","originator":"codex_exec"`, threadC: liveTUI,
		threadD: `"source":{"internal":"guardian"}`, threadE: `"source":{"internal":"memory_consolidation"}`, threadF: `"source":{"custom":"x"}`,
	}
	i := 0
	for id, extra := range ids {
		rolloutAt(t, cfg, "2030/01/02", id, cfg.Repo, extra, base.Add(time.Duration(i)*time.Second))
		i++
	}
	got, err := List(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	var listed []string
	for _, l := range got {
		listed = append(listed, l.ID)
	}
	slices.Sort(listed)
	if want := []string{threadA, threadB, threadC}; !slices.Equal(listed, want) {
		t.Fatalf("List = %v, want %v", listed, want)
	}
}

// A rescan for continuations starts at the last file's day folder, or at
// yesterday's for an old session.
func TestScanFrom(t *testing.T) {
	t.Parallel()
	now := time.Date(2030, 1, 10, 12, 0, 0, 0, time.Local)
	const today, yesterday = "2030/01/10", "2030/01/09"
	for last, want := range map[string]string{today: today, yesterday: yesterday, "2029/03/01": yesterday} {
		if got := scanFrom(last, now); got != want {
			t.Errorf("scanFrom(%s) = %s, want %s", last, got, want)
		}
	}
}
