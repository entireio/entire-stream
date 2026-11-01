package pi

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

const hdr = `{"type":"session","version":3,"id":"s1","timestamp":"2026-01-01T00:00:00Z","cwd":"/w"}`

func par(p string) string {
	if p == "" {
		return "null"
	}
	return fmt.Sprintf("%q", p)
}

func userEntry(id, p, text string) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%s,"timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":%q}]}}`, id, par(p), text)
}

func TestFolderName(t *testing.T) {
	t.Parallel()
	for dir, want := range map[string]string{
		"/Users/me/repo":     "--Users-me-repo--",
		"/Users/me/repo/sub": "--Users-me-repo-sub--",
		"/a:b\\c":            "--a-b-c--",
		"//net/share":        "---net-share--",
	} {
		if got := folderName(dir); got != want {
			t.Errorf("folderName(%q) = %q, want %q", dir, got, want)
		}
	}
}

func TestNewSessionFile(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 10, 23, 18, 5, 7, 123_000_000, time.UTC)
	name, err := newSessionFile(at)
	if err != nil {
		t.Fatal(err)
	}
	want := regexp.MustCompile(`^2026-10-23T18-05-07-123Z_[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.jsonl$`)
	if !want.MatchString(name) {
		t.Fatalf("newSessionFile = %q, want Pi's <timestamp>_<uuidv7>.jsonl", name)
	}
}

// testStore is a session folder for /work/repo in a new Pi home, with
// files written by write.
func testStore(t *testing.T) (st *store, write func(name, data string)) {
	t.Helper()
	st = newStore(t.TempDir(), folderName("/work/repo"))
	if err := os.MkdirAll(st.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return st, func(name, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(st.dir, name), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadHeader(t *testing.T) {
	t.Parallel()
	st, write := testStore(t)
	write("ok.jsonl", hdr+"\n"+userEntry("u1", "", "hi")+"\n")
	write("partial.jsonl", `{"type":"session","id":"s1"`)
	write("other.jsonl", `{"type":"message","id":"x"}`+"\n")
	write("badid.jsonl", `{"type":"session","id":"../x"}`+"\n")
	write("huge.jsonl", `{"type":"session","id":"s1","cwd":"`+strings.Repeat("x", maxHeader)+`"}`+"\n")
	write("skipped.jsonl", "\n{not json\n"+hdr+"\n")
	write("large.jsonl", `{"type":"session","id":"s1","cwd":"/w","meta":"`+strings.Repeat("m", 200<<10)+`"}`+"\n")
	headerOf := func(name string) (header, error) {
		_, h, err := st.present(name)
		return h, err
	}
	for _, name := range []string{"ok.jsonl", "skipped.jsonl", "large.jsonl"} {
		if h, err := headerOf(name); err != nil || h.ID != "s1" || h.CWD != "/w" {
			t.Errorf("header(%s) = %+v, %v", name, h, err)
		}
	}
	h, err := headerOf("ok.jsonl")
	if err != nil || h.ID != "s1" || h.CWD != "/w" {
		t.Fatalf("header = %+v, %v", h, err)
	}
	if _, err := headerOf("partial.jsonl"); !errors.Is(err, errNoHeader) {
		t.Fatalf("partial header: %v, want errNoHeader", err)
	}
	for _, name := range []string{"other.jsonl", "badid.jsonl", "huge.jsonl"} {
		if _, err := headerOf(name); !errors.Is(err, errBadHeader) {
			t.Fatalf("header(%s): %v, want errBadHeader", name, err)
		}
	}
	if err := os.Symlink(filepath.Join(st.dir, "ok.jsonl"), filepath.Join(st.dir, "link.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, err := headerOf("link.jsonl"); err == nil {
		t.Fatal("a symbolic link was read")
	}
}

func TestPresent(t *testing.T) {
	t.Parallel()
	st, write := testStore(t)
	write("ok.jsonl", hdr+"\n")
	if ok, h, err := st.present("ok.jsonl"); !ok || h.ID != "s1" || err != nil {
		t.Fatalf("present(ok) = %v, %+v, %v", ok, h, err)
	}
	if ok, _, err := st.present("missing.jsonl"); ok || err != nil {
		t.Fatalf("present(missing) = %v, %v", ok, err)
	}
	if err := os.Symlink(filepath.Join(st.dir, "ok.jsonl"), filepath.Join(st.dir, "link.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.present("link.jsonl"); !errors.Is(err, ErrNotRegular) {
		t.Fatalf("present(link) = %v, want ErrNotRegular", err)
	}
	if ok, _, err := newStore(t.TempDir(), "none").present("x.jsonl"); ok || err != nil {
		t.Fatalf("present in a missing folder = %v, %v", ok, err)
	}
}

// --continue's rule is Pi 1.1's: the first JSON line, blank and malformed
// ones skipped, ends within the first MiB (or at the end of the file) and
// is a session header with a string ID.
func TestContinuable(t *testing.T) {
	t.Parallel()
	st, write := testStore(t)
	long := `{"type":"session","id":"s1","cwd":"` + strings.Repeat("x", 600) + `"}`
	write("ok.jsonl", hdr+"\n")
	write("unterminated.jsonl", hdr)
	write("long.jsonl", long+"\n")
	write("skipped.jsonl", "\n  \n{not json\n"+hdr+"\n")
	write("huge.jsonl", `{"type":"session","id":"s1","cwd":"`+strings.Repeat("x", maxHeader)+`"}`+"\n")
	write("message.jsonl", userEntry("u1", "", "hi")+"\n"+hdr+"\n")
	write("number.jsonl", `{"type":"session","id":7}`+"\n")
	root, err := st.openRoot()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for name, want := range map[string]bool{
		"ok.jsonl": true, "unterminated.jsonl": true, "long.jsonl": true, "skipped.jsonl": true,
		"huge.jsonl": false, "message.jsonl": false, "number.jsonl": false,
	} {
		if _, got := continuableIn(root, name); got != want {
			t.Errorf("continuable(%s) = %v, want %v", name, got, want)
		}
	}
}
