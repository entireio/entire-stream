package livestream_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

func newStateClient(t *testing.T, dir string) *livestream.Client {
	t.Helper()
	c := livestream.NewClient(livestream.Config{Credentials: &fakeCreds{token: goodToken}, StateDir: dir})
	t.Cleanup(c.Close)
	return c
}

func TestHeadsUpSurvivesARestart(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	const id = "root:agent:a1" // a subagent's ID: its file name is escaped
	c := newStateClient(t, dir)
	if err := c.Claim(id); err != nil {
		t.Fatal(err)
	}
	if h, err := c.LoadHeadsUp(id); err != nil || len(h.Seen)+len(h.Given) != 0 {
		t.Fatalf("a new session's heads-up: %+v, %v", h, err)
	}
	want := livestream.HeadsUp{
		Seen:  []livestream.OverlapKey{{Session: "o1", Path: "a.go"}, {Session: "o2", Path: "b.go"}},
		Given: []livestream.OverlapKey{{Session: "o1", Path: "a.go"}},
	}
	if err := c.SaveHeadsUp(id, want); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "root%3Aagent%3Aa1.heads-up.json")); err != nil {
		t.Fatalf("the heads-up file is not beside the state file: %v", err)
	}
	c.Close()
	again := newStateClient(t, dir)
	if err := again.Claim(id); err != nil {
		t.Fatal(err)
	}
	got, err := again.LoadHeadsUp(id)
	if err != nil || !slices.Equal(got.Seen, want.Seen) || !slices.Equal(got.Given, want.Given) {
		t.Fatalf("after a restart: %+v, %v; want %+v", got, err, want)
	}
	// It is no stream state: listing the saved streams skips it.
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	saved, err := livestream.ReadSaved(root)
	if err != nil || len(saved) != 0 {
		t.Fatalf("ReadSaved = %v, %v; want nothing", saved, err)
	}
}

func TestHeadsUpNeedsTheSessionsLock(t *testing.T) {
	t.Parallel()
	c := newStateClient(t, stateDir(t))
	if _, err := c.LoadHeadsUp("s1"); err == nil || errors.Is(err, livestream.ErrHeadsUpUnreadable) {
		t.Fatalf("LoadHeadsUp of an unclaimed session = %v, want a refusal that says nothing of the file", err)
	}
	if err := c.SaveHeadsUp("s1", livestream.HeadsUp{}); err == nil {
		t.Fatal("wrote an unclaimed session's heads-up")
	}
}

func TestHeadsUpRefusesALink(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	target := filepath.Join(t.TempDir(), "elsewhere.json")
	if err := os.WriteFile(target, []byte(`{"sessionId":"s1","seen":[],"given":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "s1.heads-up.json")); err != nil {
		t.Fatal(err)
	}
	c := newStateClient(t, dir)
	if err := c.Claim("s1"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.LoadHeadsUp("s1"); !errors.Is(err, livestream.ErrHeadsUpUnreadable) {
		t.Fatalf("LoadHeadsUp through a symbolic link = %v, want ErrHeadsUpUnreadable", err)
	}
	// A save replaces the link itself, never its target.
	if err := c.SaveHeadsUp("s1", livestream.HeadsUp{Seen: []livestream.OverlapKey{{Session: "o", Path: "p"}}}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != `{"sessionId":"s1","seen":[],"given":[]}` {
		t.Fatalf("the link's target changed: %s, %v", data, err)
	}
	if _, err := c.LoadHeadsUp("s1"); err != nil {
		t.Fatalf("after the save: %v", err)
	}
}

func TestHeadsUpWithoutAStateDirectoryIsEmpty(t *testing.T) {
	t.Parallel()
	c := newStateClient(t, "")
	if err := c.Claim("s1"); err != nil {
		t.Fatal(err)
	}
	if err := c.SaveHeadsUp("s1", livestream.HeadsUp{Seen: []livestream.OverlapKey{{Session: "o", Path: "p"}}}); err != nil {
		t.Fatal(err)
	}
	if h, err := c.LoadHeadsUp("s1"); err != nil || len(h.Seen) != 0 {
		t.Fatalf("LoadHeadsUp = %+v, %v; want empty", h, err)
	}
}

func TestHeadsUpKeepsTheNewestKeys(t *testing.T) {
	t.Parallel()
	c := newStateClient(t, stateDir(t))
	if err := c.Claim("s1"); err != nil {
		t.Fatal(err)
	}
	var keys []livestream.OverlapKey
	for i := range 1030 {
		keys = append(keys, livestream.OverlapKey{Session: "o", Path: fmt.Sprintf("f%d.go", i)})
	}
	if err := c.SaveHeadsUp("s1", livestream.HeadsUp{Seen: keys, Given: keys[:3]}); err != nil {
		t.Fatal(err)
	}
	got, err := c.LoadHeadsUp("s1")
	if err != nil || !slices.Equal(got.Seen, keys[6:]) || !slices.Equal(got.Given, keys[:3]) {
		t.Fatalf("LoadHeadsUp kept %d seen (first %v) and %v, %v; want the newest 1024", len(got.Seen), got.Seen[:1], got.Given, err)
	}
}

func TestAnUnreadableHeadsUpIsReplaced(t *testing.T) {
	t.Parallel()
	for name, content := range map[string]string{
		"truncated":         `{"sessionId":`,
		"another session's": `{"sessionId":"s2","seen":[{"session":"o","path":"p"}],"given":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := stateDir(t)
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "s1.heads-up.json"), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			c := newStateClient(t, dir)
			if err := c.Claim("s1"); err != nil {
				t.Fatal(err)
			}
			if h, err := c.LoadHeadsUp("s1"); !errors.Is(err, livestream.ErrHeadsUpUnreadable) {
				t.Fatalf("LoadHeadsUp = %+v, %v; want ErrHeadsUpUnreadable", h, err)
			}
			want := livestream.HeadsUp{Seen: []livestream.OverlapKey{{Session: "o1", Path: "c.go"}}}
			if err := c.SaveHeadsUp("s1", want); err != nil {
				t.Fatal(err)
			}
			if got, err := c.LoadHeadsUp("s1"); err != nil || !slices.Equal(got.Seen, want.Seen) {
				t.Fatalf("after the save: %+v, %v", got, err)
			}
		})
	}
}

func TestHeadsUpSaveAlwaysLoads(t *testing.T) {
	t.Parallel()
	keys := func(n, size int) []livestream.OverlapKey {
		out := make([]livestream.OverlapKey, n)
		for i := range out {
			out[i] = livestream.OverlapKey{Session: fmt.Sprintf("o%d", i), Path: strings.Repeat("&", size)}
		}
		return out
	}
	for name, tc := range map[string]struct {
		seen, given []livestream.OverlapKey
		keepAll     bool
	}{
		// 2 MiB as written, 12 MiB if & were escaped as &.
		"fits unescaped": {seen: keys(1024, 1000), given: keys(1024, 1000), keepAll: true},
		// 5 MiB even unescaped: the oldest keys go.
		"too large": {seen: keys(1024, 4000), given: keys(1024, 1000)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := stateDir(t)
			c := newStateClient(t, dir)
			if err := c.Claim("s1"); err != nil {
				t.Fatal(err)
			}
			if err := c.SaveHeadsUp("s1", livestream.HeadsUp{Seen: tc.seen, Given: tc.given}); err != nil {
				t.Fatal(err)
			}
			got, err := c.LoadHeadsUp("s1")
			if err != nil {
				t.Fatalf("the saved heads-up doesn't load: %v", err)
			}
			kept := slices.Equal(got.Seen, tc.seen) && slices.Equal(got.Given, tc.given)
			if kept != tc.keepAll || len(got.Seen) == 0 || len(got.Given) == 0 ||
				!slices.Equal(got.Seen, tc.seen[len(tc.seen)-len(got.Seen):]) || !slices.Equal(got.Given, tc.given[len(tc.given)-len(got.Given):]) {
				t.Fatalf("kept %d seen and %d given (all: %v), want the newest of each", len(got.Seen), len(got.Given), kept)
			}
		})
	}
}

// A heads-up without given keys is written without the field, and one
// written with them loads them back: builds that give the agent notes and
// builds that don't read each other's files.
func TestHeadsUpGivenRoundTrip(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	c := newStateClient(t, dir)
	if err := c.Claim("s1"); err != nil {
		t.Fatal(err)
	}
	seen := []livestream.OverlapKey{{Session: "o", Path: "p"}}
	if err := c.SaveHeadsUp("s1", livestream.HeadsUp{Seen: seen}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "s1.heads-up.json")); err != nil || strings.Contains(string(data), "given") {
		t.Fatalf("file %s, %v", data, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "s1.heads-up.json"), []byte(`{"sessionId":"s1","seen":[],"given":[{"session":"o","path":"p"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if h, err := c.LoadHeadsUp("s1"); err != nil || !slices.Equal(h.Given, seen) {
		t.Fatalf("LoadHeadsUp = %+v, %v", h, err)
	}
}
