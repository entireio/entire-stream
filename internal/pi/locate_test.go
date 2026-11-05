package pi

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// writeSession writes a Pi session file for cwd into folder (a session
// folder name; "" for cwd's own), with header id, modified at mod, and
// returns its path.
func writeSession(t *testing.T, home, folder, cwd, name, id string, mod time.Time) string {
	t.Helper()
	if folder == "" {
		folder = folderName(cwd)
	}
	dir := filepath.Join(home, sessionsFolder, folder)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	h := fmt.Sprintf(`{"type":"session","version":3,"id":%q,"timestamp":"t","cwd":%q}`, id, cwd)
	if err := os.WriteFile(path, []byte(h+"\n"+userEntry("u1", "", "hi")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mod, mod); err != nil {
		t.Fatal(err)
	}
	return path
}

func errorIs(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s: %v, want %v", what, err, want)
	}
}

func TestExpectNewFile(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	s, err := Expect(cfg, repo, "")
	if err != nil {
		t.Fatal(err)
	}
	if s.ID != "" || s.Dir != repo || filepath.Dir(s.File) != filepath.Join(home, "sessions", folderName(repo)) {
		t.Fatalf("session = %+v", s)
	}
	if !regexp.MustCompile(`^[0-9T-]+Z_[0-9a-f-]{36}\.jsonl$`).MatchString(filepath.Base(s.File)) {
		t.Fatalf("file name %q is not Pi's", filepath.Base(s.File))
	}
	_, err = Expect(cfg, "/elsewhere", "")
	errorIs(t, "outside the checkout", err, ErrOutsideCheckout)
}

func TestExpectGivenFile(t *testing.T) {
	t.Parallel()
	repo, home := t.TempDir(), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	t0 := time.Now().Add(-time.Hour)

	s, err := Expect(cfg, repo, filepath.Join(home, "sessions", "f", "new.jsonl"))
	if err != nil || s.ID != "" || s.Dir != repo {
		t.Fatalf("a new file: %+v, %v", s, err)
	}
	path := writeSession(t, home, "", repo, "a.jsonl", "0199-aaaa", t0)
	s, err = Expect(cfg, repo, path)
	if err != nil || s.ID != "0199-aaaa" || s.CWD != repo || s.File != path {
		t.Fatalf("an existing file: %+v, %v", s, err)
	}
	_, err = Expect(cfg, repo, writeSession(t, home, "", "/other", "o.jsonl", "0199-oooo", t0))
	errorIs(t, "a session of /other", err, ErrOutsideCheckout)
	for _, file := range []string{
		"/tmp/x.jsonl",
		filepath.Join(home, "sessions", "a", "b", "c.jsonl"),
		filepath.Join(home, "sessions", "a", "x.txt"),
	} {
		_, err = Expect(cfg, repo, file)
		errorIs(t, file, err, ErrOutsideSessions)
	}
	bad := filepath.Join(home, "sessions", folderName(repo), "bad.jsonl")
	if err := os.WriteFile(bad, []byte(`{"type":"message"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = Expect(cfg, repo, bad)
	errorIs(t, "not a header", err, errBadHeader)
}

// A session file given through a link to Pi's home, or by its resolved
// path when Pi's home is a link, is the same session, named as Pi's home
// names it.
func TestExpectGivenFileThroughALink(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), realDir(t)
	link := filepath.Join(t.TempDir(), "pi-home")
	if err := os.Symlink(home, link); err != nil {
		t.Fatal(err)
	}
	path := writeSession(t, home, "", repo, "a.jsonl", "0199-aaaa", time.Now())
	viaLink := filepath.Join(link, "sessions", filepath.Base(filepath.Dir(path)), "a.jsonl")
	for _, tt := range []struct {
		home, file string
	}{{link, path}, {home, viaLink}} {
		s, err := Expect(Config{Repo: repo, PiHome: tt.home}, repo, tt.file)
		want := filepath.Join(tt.home, "sessions", filepath.Base(filepath.Dir(path)), "a.jsonl")
		if err != nil || s.ID != "0199-aaaa" || s.File != want {
			t.Errorf("home %s, file %s: %+v, %v; want ID 0199-aaaa in %s", tt.home, tt.file, s, err, want)
		}
	}
}

func TestLocate(t *testing.T) {
	t.Parallel()
	repo, home := t.TempDir(), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	t0 := time.Now().Add(-time.Hour)
	sub := filepath.Join(repo, "sub")
	aaaa := writeSession(t, home, "", repo, "1_0199-aaaa.jsonl", "0199-aaaa", t0)
	writeSession(t, home, "", repo, "2_0199-aabb.jsonl", "0199-aabb", t0.Add(time.Minute))
	writeSession(t, home, "", sub, "3_0199-cccc.jsonl", "0199-cccc", t0)
	writeSession(t, home, "", "/other", "4_0199-dddd.jsonl", "0199-dddd", t0)
	writeSession(t, home, folderName(repo), "/other", "5_0199-eeee.jsonl", "0199-eeee", t0)

	s, err := Locate(cfg, "0199-cccc")
	if err != nil || s.ID != "0199-cccc" || s.Dir != sub || s.CWD != sub {
		t.Fatalf("Locate(0199-cccc) = %+v, %v", s, err)
	}
	_, err = Locate(cfg, "0199-aa")
	errorIs(t, "a prefix of two", err, ErrAmbiguousID)
	if err == nil || !strings.Contains(err.Error(), "0199-aaaa") || !strings.Contains(err.Error(), "0199-aabb") {
		t.Errorf("the refusal does not name the matches: %v", err)
	}
	if s, err := Locate(cfg, "0199-aaaa"); err != nil || s.File != aaaa {
		t.Fatalf("Locate(0199-aaaa) = %+v, %v", s, err)
	}
	if s, err := Locate(cfg, "0199-cc"); err != nil || s.ID != "0199-cccc" {
		t.Fatalf("Locate(0199-cc) = %+v, %v", s, err)
	}
	_, err = Locate(cfg, "0199-dddd")
	errorIs(t, "another folder's session", err, ErrUnknownSession)
	_, err = Locate(cfg, "0199-eeee")
	errorIs(t, "a session of /other in the checkout's folder", err, ErrUnknownSession)
	_, err = Locate(cfg, "../x")
	errorIs(t, "an invalid ID", err, ErrInvalidID)
	_, err = Locate(Config{Repo: repo, PiHome: filepath.Join(home, "none")}, "0199-aaaa")
	errorIs(t, "a missing home", err, ErrUnknownSession)

	writeSession(t, home, "", repo, "6_0199-ffff.jsonl", "0199-ffff", t0)
	newer := writeSession(t, home, "", sub, "7_0199-ffff.jsonl", "0199-ffff", t0.Add(2*time.Minute))
	if s, err := Locate(cfg, "0199-ffff"); err != nil || s.File != newer {
		t.Fatalf("Locate(0199-ffff) = %+v, %v; want the newest copy", s, err)
	}
	if s, err := Locate(cfg, "0199-ff"); err != nil || s.File != newer {
		t.Fatalf("Locate(0199-ff) = %+v, %v; want the newest copy", s, err)
	}
}

func TestListNewestFirst(t *testing.T) {
	t.Parallel()
	repo, home := t.TempDir(), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	t0 := time.Now().Add(-time.Hour)
	sub := filepath.Join(repo, "sub")
	writeSession(t, home, "", repo, "a.jsonl", "0199-aaaa", t0)
	writeSession(t, home, "", sub, "b.jsonl", "0199-bbbb", t0.Add(time.Minute))
	writeSession(t, home, "", repo, "c.jsonl", "0199-cccc", t0.Add(2*time.Minute))
	writeSession(t, home, "", "/other", "d.jsonl", "0199-dddd", t0.Add(3*time.Minute))

	listed, err := List(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, l := range listed {
		got = append(got, l.ID+" "+l.Dir)
	}
	want := []string{"0199-cccc " + repo, "0199-bbbb " + sub, "0199-aaaa " + repo}
	if !slices.Equal(got, want) {
		t.Fatalf("List = %q, want %q", got, want)
	}
	if listed, err := List(Config{Repo: repo, PiHome: t.TempDir()}); listed != nil || err != nil {
		t.Fatalf("List of an empty home = %v, %v", listed, err)
	}
}

// A busy sibling whose folder shares the checkout's prefix (/repo-other
// for /repo) doesn't hide the checkout's older sessions from List.
func TestListPastABusySibling(t *testing.T) {
	t.Parallel()
	repo, home := t.TempDir(), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	t0 := time.Now().Add(-time.Hour)
	writeSession(t, home, "", repo, "mine.jsonl", "0199-mine", t0)
	for i := range sessionfiles.MaxListed + 10 {
		writeSession(t, home, "", repo+"-other", fmt.Sprintf("o%d.jsonl", i), fmt.Sprintf("0199-o%d", i), t0.Add(time.Duration(i+1)*time.Second))
	}
	listed, err := List(cfg)
	if err != nil || len(listed) != 1 || listed[0].ID != "0199-mine" {
		t.Fatalf("List = %+v, %v; want only 0199-mine", listed, err)
	}
}

// Latest is Pi's --continue: the newest file of dir's own folder whose
// header ends within its first MiB.
func TestLatest(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	t0 := time.Now().Add(-time.Hour)
	writeSession(t, home, "", repo, "a.jsonl", "0199-aaaa", t0)
	b := writeSession(t, home, "", repo, "b.jsonl", "0199-bbbb", t0.Add(time.Minute))
	writeSession(t, home, "", filepath.Join(repo, "sub"), "c.jsonl", "0199-cccc", t0.Add(5*time.Minute))
	writeSession(t, home, folderName(repo), filepath.Join(repo, strings.Repeat("x", maxHeader)), "d.jsonl", "0199-dddd", t0.Add(9*time.Minute))

	l, err := Latest(cfg, repo)
	if err != nil || l.ID != "0199-bbbb" || l.File != b || l.Dir != repo {
		t.Fatalf("Latest = %+v, %v", l, err)
	}
	_, err = Latest(cfg, repo+"/empty")
	errorIs(t, "a folder without sessions", err, ErrUnknownSession)
	_, err = Latest(Config{Repo: repo, PiHome: t.TempDir()}, repo)
	errorIs(t, "an empty home", err, ErrUnknownSession)
	_, err = Latest(cfg, "/elsewhere")
	errorIs(t, "outside the checkout", err, ErrOutsideCheckout)

	// Pi continues a session whose header ID is any string; one the stream
	// can't take is refused by name, not skipped for an older one Pi would
	// not continue.
	odd := writeSession(t, home, "", repo, "e.jsonl", "a.b", t0.Add(10*time.Minute))
	_, err = Latest(cfg, repo)
	errorIs(t, "the newest session's ID is not valid", err, ErrInvalidID)
	if err == nil || !strings.Contains(err.Error(), odd) || !strings.Contains(err.Error(), `"a.b"`) {
		t.Errorf("Latest's error does not name the file and its ID: %v", err)
	}
}

func TestCheckSessionDir(t *testing.T) {
	t.Parallel()
	repo, home := t.TempDir(), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	if err := CheckSessionDir(cfg, repo); err != nil {
		t.Fatal(err)
	}
	write := func(path, data string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	global, project := filepath.Join(home, "settings.json"), filepath.Join(repo, ".pi", "settings.json")
	for _, data := range []string{`{"sessionDir":""}`, "not json"} {
		write(global, data)
		write(project, data)
		if err := CheckSessionDir(cfg, repo); err != nil {
			t.Fatalf("settings %q: %v", data, err)
		}
	}
	write(global, `{"sessionDir":"/x"}`)
	err := CheckSessionDir(cfg, repo)
	errorIs(t, "a global sessionDir", err, ErrSessionDirSet)
	if err == nil || !strings.Contains(err.Error(), global) {
		t.Errorf("the refusal does not name %s: %v", global, err)
	}
	write(global, "{}")
	write(project, `{"sessionDir":"/x"}`)
	errorIs(t, "a project sessionDir", CheckSessionDir(cfg, repo), ErrSessionDirSet)
}

func TestSymlinkedSessionIsRefused(t *testing.T) {
	t.Parallel()
	repo, home := t.TempDir(), t.TempDir()
	cfg := Config{Repo: repo, PiHome: home}
	target := writeSession(t, home, "", repo, "real.jsonl", "0199-aaaa", time.Now().Add(-time.Hour))
	elsewhere := filepath.Join(t.TempDir(), "x.jsonl")
	if err := os.Rename(target, elsewhere); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(home, sessionsFolder, folderName(repo), "link.jsonl")
	if err := os.Symlink(elsewhere, link); err != nil {
		t.Fatal(err)
	}
	_, err := Locate(cfg, "0199-aaaa")
	errorIs(t, "Locate of a link", err, ErrUnknownSession)
	if listed, err := List(cfg); len(listed) != 0 || err != nil {
		t.Fatalf("List = %v, %v; want no sessions", listed, err)
	}
	_, err = Expect(cfg, repo, link)
	errorIs(t, "Expect of a link", err, ErrNotRegular)

	linkedFolder := filepath.Join(home, sessionsFolder, "linked")
	if err := os.Symlink(filepath.Dir(link), linkedFolder); err != nil {
		t.Fatal(err)
	}
	_, err = Expect(cfg, repo, filepath.Join(linkedFolder, "new.jsonl"))
	errorIs(t, "Expect in a linked folder", err, ErrNotRegular)
}

// realDir is a new temporary folder with its links resolved (on macOS,
// t.TempDir is under /var, a link to /private/var), as Pi's process.cwd()
// reports it.
func realDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// Pi names a session folder after process.cwd(), with links resolved: run
// from a checkout reached through a link, a new session and --continue use
// the resolved folder's name.
func TestExpectAndLatestUseTheResolvedFolder(t *testing.T) {
	t.Parallel()
	resolved, home := realDir(t), t.TempDir()
	if err := os.Mkdir(filepath.Join(resolved, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(resolved, repo); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Repo: repo, PiHome: home}
	for _, sub := range []string{"", "sub"} {
		s, err := Expect(cfg, filepath.Join(repo, sub), "")
		if want := filepath.Join(home, sessionsFolder, folderName(filepath.Join(resolved, sub))); err != nil || filepath.Dir(s.File) != want {
			t.Fatalf("Expect in %q: %+v, %v; want a file in %s", sub, s, err, want)
		}
	}
	b := writeSession(t, home, "", resolved, "b.jsonl", "0199-bbbb", time.Now().Add(-time.Hour))
	l, err := Latest(cfg, repo)
	if err != nil || l.File != b || l.ID != "0199-bbbb" {
		t.Fatalf("Latest = %+v, %v; want %s", l, err, b)
	}
}
