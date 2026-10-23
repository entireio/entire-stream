package pi

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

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
	h, err := st.header("ok.jsonl")
	if err != nil || h.ID != "s1" || h.CWD != "/w" {
		t.Fatalf("header = %+v, %v", h, err)
	}
	if _, err := st.header("partial.jsonl"); !errors.Is(err, errNoHeader) {
		t.Fatalf("partial header: %v, want errNoHeader", err)
	}
	for _, name := range []string{"other.jsonl", "badid.jsonl", "huge.jsonl"} {
		if _, err := st.header(name); !errors.Is(err, errBadHeader) {
			t.Fatalf("header(%s): %v, want errBadHeader", name, err)
		}
	}
	if err := os.Symlink(filepath.Join(st.dir, "ok.jsonl"), filepath.Join(st.dir, "link.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.header("link.jsonl"); err == nil {
		t.Fatal("a symbolic link was read")
	}
}

func TestPresent(t *testing.T) {
	t.Parallel()
	st, write := testStore(t)
	write("ok.jsonl", hdr+"\n")
	if ok, err := st.present("ok.jsonl"); !ok || err != nil {
		t.Fatalf("present(ok) = %v, %v", ok, err)
	}
	if ok, err := st.present("missing.jsonl"); ok || err != nil {
		t.Fatalf("present(missing) = %v, %v", ok, err)
	}
	if err := os.Symlink(filepath.Join(st.dir, "ok.jsonl"), filepath.Join(st.dir, "link.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.present("link.jsonl"); !errors.Is(err, ErrNotRegular) {
		t.Fatalf("present(link) = %v, want ErrNotRegular", err)
	}
	if ok, err := newStore(t.TempDir(), "none").present("x.jsonl"); ok || err != nil {
		t.Fatalf("present in a missing folder = %v, %v", ok, err)
	}
}

// --continue's rule is Pi's: the header must fit in the first 512 bytes.
func TestContinuable(t *testing.T) {
	t.Parallel()
	st, write := testStore(t)
	write("ok.jsonl", hdr+"\n")
	write("unterminated.jsonl", hdr)
	write("long.jsonl", `{"type":"session","id":"s1","cwd":"`+strings.Repeat("x", 600)+`"}`+"\n")
	write("number.jsonl", `{"type":"session","id":7}`+"\n")
	for name, want := range map[string]bool{"ok.jsonl": true, "unterminated.jsonl": true, "long.jsonl": false, "number.jsonl": false} {
		if got := st.continuable(name); got != want {
			t.Errorf("continuable(%s) = %v, want %v", name, got, want)
		}
	}
}

func TestLineModel(t *testing.T) {
	t.Parallel()
	for line, want := range map[string]string{
		assistantEntry("a1", "u1", "x"): "m1",
		userEntry("u1", "", "x"):        "",
		`{"type":"model_change","id":"m","parentId":"a","timestamp":"t","provider":"p","modelId":"m2"}`: "m2",
		`{"type":"thinking_level_change","id":"k","parentId":null,"timestamp":"t"}`:                     "",
		`not json "model"`: "",
	} {
		if got := lineModel([]byte(line + "\n")); got != want {
			t.Errorf("lineModel(%s) = %q, want %q", line, got, want)
		}
	}
}
