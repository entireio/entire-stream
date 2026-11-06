package droid

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// realDir is a new temporary folder, its links resolved (as git and Droid
// report the checkout).
func realDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func errorIs(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s: %v, want %v", what, err, want)
	}
}

// headerLine is a session_start line for id that ran in cwd; calling makes
// it a Worker's, launched by that session.
func headerLine(id, cwd, calling string) string {
	extra := ""
	if calling != "" {
		extra = fmt.Sprintf(`,"callingSessionId":%q,"callingToolUseId":"tu-9"`, calling)
	}
	return fmt.Sprintf(`{"type":"session_start","id":%q,"title":"t","owner":"o","version":2,"cwd":%q%s}`, id, cwd, extra)
}

// userLine is a Droid message line the adapter turns into a record.
func userLine(id, text string) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"timestamp":"2026-10-27T10:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":%q}]}}`, id, text)
}

// writeSession writes session id's file, <id>.jsonl, into folder (a
// session folder name; "" for cwd's own) of the Factory home, with its
// header (a Worker's when calling is set) and a message, modified at mod,
// and returns its path.
func writeSession(t *testing.T, home, folder, cwd, id, calling string, mod time.Time) string {
	t.Helper()
	if folder == "" {
		folder = folderName(cwd)
	}
	dir := filepath.Join(home, factoryFolder, sessionsFolder, folder)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, id+".jsonl")
	if err := os.WriteFile(path, []byte(headerLine(id, cwd, calling)+"\n"+userLine("m1", "hi")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mod, mod); err != nil {
		t.Fatal(err)
	}
	return path
}

// windows is the GOOS whose folder names Droid's Windows build writes.
const windows = "windows"

func TestFolderNames(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ goos, dir, droid, cli string }{
		{"darwin", "/Users/me/repo", "-Users-me-repo", "-Users-me-repo"},
		{"linux", "/Users/me/my.repo_x", "-Users-me-my.repo_x", "-Users-me-my-repo-x"},
		{"linux", "//a//b/", "-a-b", "--a--b-"},
		// What Droid 1.5.0 wrote on Windows Server 2025 for a checkout in
		// the temp folder.
		{
			windows, `C:\Users\victor\AppData\Local\Temp\2\claude-1\checkout-droid`,
			"-C-Users-victor-AppData-Local-Temp-2-claude-1-checkout-droid",
			"C--Users-victor-AppData-Local-Temp-2-claude-1-checkout-droid",
		},
		{windows, `c:\my.repo_x\`, "-c-my.repo_x", "c--my-repo-x-"},
		{windows, `D:/a//b\c`, "-D-a-b-c", "D--a--b-c"},
		{windows, `\\server\share\repo`, "--server-share-repo", "--server-share-repo"},
	} {
		if got := folderNameOn(tt.goos, tt.dir); got != tt.droid {
			t.Errorf("folderNameOn(%s, %q) = %q, want %q", tt.goos, tt.dir, got, tt.droid)
		}
		if got := cliFolderName(tt.dir); got != tt.cli {
			t.Errorf("cliFolderName(%q) = %q, want %q", tt.dir, got, tt.cli)
		}
	}
}

func TestReadHeader(t *testing.T) {
	t.Parallel()
	st := newStore(t.TempDir(), "-work-repo")
	if err := os.MkdirAll(st.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"ok":      headerLine("s1", "/w", "") + "\n" + userLine("m1", "hi") + "\n",
		"worker":  headerLine("s2", "/w", "s1") + "\n",
		"partial": `{"type":"session_start","id":"s1"`,
		"empty":   "",
		"message": userLine("m1", "hi") + "\n",
		"badid":   headerLine("../x", "/w", "") + "\n",
		"huge":    `{"type":"session_start","id":"s1","cwd":"` + strings.Repeat("x", maxHeader) + `"}` + "\n",
	} {
		if err := os.WriteFile(filepath.Join(st.dir, name+".jsonl"), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := st.openRoot()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for name, want := range map[string]error{"partial": errNoHeader, "empty": errNoHeader, "message": errBadHeader, "badid": errBadHeader, "huge": errBadHeader} {
		_, err := readHeader(root, name+".jsonl")
		errorIs(t, name, err, want)
	}
	if h, err := readHeader(root, "ok.jsonl"); err != nil || h.ID != "s1" || h.CWD != "/w" || h.worker() {
		t.Errorf("ok: %+v, %v", h, err)
	}
	if h, err := readHeader(root, "worker.jsonl"); err != nil || !h.worker() {
		t.Errorf("worker: %+v, %v", h, err)
	}
}

func TestLocate(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	cfg := Config{Repo: repo, Home: home}
	sub := filepath.Join(repo, "sub")
	t0 := time.Now().Add(-time.Hour)
	writeSession(t, home, "", repo, "aaaa-1111", "", t0)
	subFile := writeSession(t, home, "", sub, "aaaa-2222", "", t0)
	writeSession(t, home, "", repo, "bbbb-wkr", "aaaa-1111", t0)
	writeSession(t, home, "", repo+"-other", "cccc-1111", "", t0)
	// A folder named by the CLI's rule, and a session of another checkout
	// filed in the checkout's folder.
	writeSession(t, home, cliFolderName(repo)+"-x-y", filepath.Join(repo, "x.y"), "dddd-1111", "", t0)
	writeSession(t, home, folderName(repo), "/elsewhere", "eeee-1111", "", t0)

	s, err := Locate(cfg, "aaaa-2")
	if err != nil || s.ID != "aaaa-2222" || s.Dir != sub || s.CWD != sub || s.File != subFile {
		t.Fatalf("a prefix: %+v, %v", s, err)
	}
	if s, err := Locate(cfg, "dddd-1111"); err != nil || s.Dir != filepath.Join(repo, "x.y") {
		t.Errorf("a session in a CLI-named folder: %+v, %v", s, err)
	}
	_, err = Locate(cfg, "aaaa")
	errorIs(t, "a prefix of two", err, ErrAmbiguousID)
	for _, id := range []string{"bbbb-wkr", "cccc-1111", "eeee-1111", "ffff"} {
		_, err = Locate(cfg, id)
		errorIs(t, id, err, ErrUnknownSession)
	}
	for _, id := range []string{"", "../x", "https://app.factory.ai/sessions/aaaa-1111"} {
		_, err = Locate(cfg, id)
		errorIs(t, id, err, ErrInvalidID)
	}
}

// A folder whose name only starts with the checkout's (another checkout
// whose path continues it: /a/repo2 for /a/repo) is not scanned, so a
// short checkout path doesn't match every folder up to maxFolders.
func TestLocateScansOnlyTheCheckoutsFolders(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	cfg := Config{Repo: repo, Home: home}
	writeSession(t, home, "", repo, "aaaa-1111", "", time.Now())
	for i := range maxFolders + 1 {
		if err := os.Mkdir(filepath.Join(home, factoryFolder, sessionsFolder, fmt.Sprintf("%s%d", folderName(repo), i)), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if s, err := Locate(cfg, "aaaa"); err != nil || s.ID != "aaaa-1111" {
		t.Fatalf("Locate = %+v, %v", s, err)
	}
}

func TestList(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	cfg := Config{Repo: repo, Home: home}
	now := time.Now()
	writeSession(t, home, "", repo, "old", "", now.Add(-time.Hour))
	writeSession(t, home, "", filepath.Join(repo, "sub"), "new", "", now.Add(-time.Minute))
	writeSession(t, home, "", repo, "worker", "new", now)
	writeSession(t, home, "", repo+"-other", "other", "", now)
	if got, err := List(Config{Repo: repo, Home: filepath.Join(home, "none")}); err != nil || len(got) != 0 {
		t.Fatalf("no Factory home: %v, %v", got, err)
	}
	got, err := List(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, l := range got {
		ids = append(ids, l.ID)
	}
	if !slices.Equal(ids, []string{"new", "old"}) || got[0].Dir != filepath.Join(repo, "sub") || got[0].Size == 0 {
		t.Fatalf("List = %+v, want new (in sub), then old; no Worker, no other checkout", got)
	}
}

func TestLatest(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	cfg := Config{Repo: repo, Home: home}
	_, err := Latest(cfg, repo)
	errorIs(t, "no sessions", err, ErrUnknownSession)
	now := time.Now()
	writeSession(t, home, "", repo, "older", "", now.Add(-time.Hour))
	want := writeSession(t, home, "", repo, "newer", "", now.Add(-time.Minute))
	writeSession(t, home, "", repo, "worker", "newer", now)
	writeSession(t, home, "", filepath.Join(repo, "sub"), "in-sub", "", now)
	s, err := Latest(cfg, repo)
	if err != nil || s.ID != "newer" || s.File != want || s.Dir != repo {
		t.Fatalf("Latest = %+v, %v; want newer, not the Worker or sub's", s, err)
	}
	_, err = Latest(cfg, "/elsewhere")
	errorIs(t, "outside", err, ErrOutsideCheckout)
}

// Expect notes the files of the launch folder's session folder, through a
// link to the checkout as Droid names it, and refuses a folder outside the
// checkout.
func TestExpect(t *testing.T) {
	t.Parallel()
	repo, home := realDir(t), t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(repo, link); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Repo: link, Home: home}
	s, err := Expect(cfg, link)
	if err != nil || s.ID != "" || s.File != "" || s.store.folder != folderName(repo) || len(s.before) != 0 {
		t.Fatalf("no folder yet: %+v, %v", s, err)
	}
	writeSession(t, home, "", repo, "before", "", time.Now())
	if s, err := Expect(cfg, link); err != nil || !s.before["before.jsonl"] {
		t.Fatalf("with a session: %+v, %v", s, err)
	}
	_, err = Expect(cfg, "/elsewhere")
	errorIs(t, "outside", err, ErrOutsideCheckout)
}
