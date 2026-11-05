package claude

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// The subagent listing counts transcripts, not files: Claude writes up to
// four files per subagent (agent-<id>.jsonl, .meta.json, and with a forked
// skill .forked-skill.json and .forked-skill.marker.json).
func TestListAgentsCountsTranscripts(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	root, err := projectStore(e.home, e.repo)
	if err != nil {
		t.Fatal(err)
	}
	st, err := root.subagents(sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(st.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	const agents = 300 // 1200 files
	for i := range agents {
		for _, suffix := range []string{".jsonl", ".meta.json", ".forked-skill.json", ".forked-skill.marker.json"} {
			if err := os.WriteFile(filepath.Join(st.dir, fmt.Sprintf("agent-a%03d%s", i, suffix)), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	ids, err := st.listAgents()
	if err != nil {
		t.Fatalf("listAgents: %v", err)
	}
	if len(ids) != agents || ids[0] != "a000" || ids[agents-1] != fmt.Sprintf("a%03d", agents-1) {
		t.Fatalf("listAgents = %d IDs (%v…), want the %d subagents", len(ids), ids[:min(len(ids), 3)], agents)
	}
}

// Claude replaces each UTF-16 code unit that isn't an ASCII letter or digit
// with '-': a character outside the BMP (an emoji) takes two. Seen with
// Claude 2.1.308: "/x/emoji-😀-folder" is stored as "-x-emoji----folder".
func TestEncodeDirPerUTF16Unit(t *testing.T) {
	t.Parallel()
	for dir, want := range map[string]string{
		"/x/emoji-😀-folder": "-x-emoji----folder",
		"/x/café":           "-x-caf-",
		"/Users/a b/repo_1": "-Users-a-b-repo-1",
	} {
		if got := encodeDir(dir); got != want {
			t.Errorf("encodeDir(%q) = %q, want %q", dir, got, want)
		}
	}
}

// longDir is a folder of the checkout whose encoded name is over Claude's
// 200 characters.
func (e *env) longDir(name string) string {
	return filepath.Join(e.repo, strings.Repeat("a-long-folder-name/", 12), name)
}

// longStore is the project store Claude makes for such a folder: its encoded
// name cut to 200 characters, then '-' and a hash (any suffix will do: the
// hash differs between Claude's builds).
func (e *env) longStore(dir, hash string) string {
	return filepath.Join(e.home, "projects", nonAlphanumeric.ReplaceAllString(dir, "-")[:200]+"-"+hash)
}

// A session launched in a folder with a long store name is found in the
// store Claude names it: Expect finds a transcript already there (a resume),
// and waits for one Claude creates; Latest and List find them too, and a
// store sharing the cut name but of another folder is not taken for it.
func TestLongStoreNames(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	long, other := e.longDir("one"), e.longDir("two")
	if len(encodeDir(long)) <= 200 {
		t.Fatalf("%s is not long enough", long)
	}
	// Another folder's store shares the cut name: a newer session there.
	const otherID = "0d4c8a7e-0000-4000-8000-0000000000b2"
	write(t, filepath.Join(e.longStore(other, "zz9"), otherID+".jsonl"), userLine(other, otherID))
	const resumed = "0d4c8a7e-0000-4000-8000-0000000000b1"
	path := filepath.Join(e.longStore(long, "xz5dyc"), resumed+".jsonl")
	write(t, path, userLine(long, resumed))
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}

	t.Run("Expect an existing transcript", func(t *testing.T) {
		t.Parallel()
		s, err := Expect(e.cfg, long, resumed)
		if err != nil {
			t.Fatal(err)
		}
		if s.Transcript != path || s.Dir != long {
			t.Fatalf("Expect = %+v, want the transcript at %s", s, path)
		}
	})
	t.Run("Latest", func(t *testing.T) {
		t.Parallel()
		latest, err := Latest(e.cfg, long)
		if err != nil || latest.ID != resumed {
			t.Fatalf("Latest = %+v, %v; want %s", latest, err, resumed)
		}
	})
	t.Run("List", func(t *testing.T) {
		t.Parallel()
		listed, err := List(e.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if len(listed) != 2 || listed[0].ID != otherID || listed[1].ID != resumed || listed[1].Dir != long {
			t.Fatalf("List = %+v, want both long-named sessions", listed)
		}
		// A checkout whose own store name is long.
		cfg := e.cfg
		cfg.Repo = long
		listed, err = List(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if len(listed) != 1 || listed[0].ID != resumed {
			t.Fatalf("List of %s = %+v, want its session only", long, listed)
		}
	})
	t.Run("Expect a new session", func(t *testing.T) {
		t.Parallel()
		// Its store doesn't exist until Claude writes it, and another
		// folder's store has the same prefix.
		e := newEnv(t)
		other, fresh := e.longDir("two"), e.longDir("three")
		write(t, filepath.Join(e.longStore(other, "zz9"), otherID+".jsonl"), userLine(other, otherID))
		s, err := Expect(e.cfg, fresh, sessionID)
		if err != nil {
			t.Fatal(err)
		}
		f := follow(t, e.cfg, s, &fakeStarter{})
		time.Sleep(100 * time.Millisecond) // Follow is waiting
		store := e.longStore(fresh, "k2l")
		if err := os.MkdirAll(store, 0o700); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond) // the store appears before its transcript
		write(t, filepath.Join(store, sessionID+".jsonl"), userLine(fresh, sessionID))
		tr, sess := f.startedOnce(sessionID)
		if tr.SessionID != sessionID {
			t.Fatalf("started %+v", tr)
		}
		changedAfter(t, sess, filepath.Join(store, sessionID+".jsonl"), userLine(fresh, sessionID))
	})
}

// A busy folder whose long store name shares the cut name of the launch
// folder's doesn't hide the session `claude --continue` would pick there.
func TestLatestPastABusyLongSibling(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	long, other := e.longDir("one"), e.longDir("two")
	t0 := time.Now().Add(-time.Hour).Truncate(time.Second)
	session := func(store, dir, id string, at time.Time) {
		path := filepath.Join(store, id+".jsonl")
		write(t, path, userLine(dir, id))
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	session(e.longStore(long, "xz5dyc"), long, "mine", t0)
	for i := range sessionfiles.MaxListed + 10 {
		session(e.longStore(other, "zz9"), other, fmt.Sprintf("o%d", i), t0.Add(time.Duration(i+1)*time.Second))
	}
	latest, err := Latest(e.cfg, long)
	if err != nil || latest.ID != "mine" {
		t.Fatalf("Latest = %+v, %v; want mine", latest, err)
	}
}
