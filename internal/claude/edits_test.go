package claude

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The root and its subagents get the same edit hook: Claude's edit tools,
// the checkout and the session's folder, each as given and resolved.
func TestEditHookNamesTheCheckoutAndTheSessionFolder(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	sub := filepath.Join(e.repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	// The checkout as reached through a link, as a user's shell may show it.
	link := filepath.Join(filepath.Dir(e.repo), "link")
	if err := os.Symlink(e.repo, link); err != nil {
		t.Fatal(err)
	}
	cfg := e.cfg
	cfg.Repo = link
	path := e.transcript(filepath.Join(link, "sub"), sessionID)
	write(t, path, userLine(filepath.Join(link, "sub"), sessionID))
	write(t, filepath.Join(filepath.Dir(path), sessionID, "subagents", "agent-a1.jsonl"), userLine(sub, sessionID))
	s, err := Expect(cfg, filepath.Join(link, "sub"), sessionID)
	if err != nil {
		t.Fatal(err)
	}
	f := follow(t, cfg, s, &fakeStarter{})
	root, _ := f.startedOnce(sessionID)
	child, _ := f.startedOnce(sessionID + ":agent:a1")
	resolvedRepo, err := filepath.EvalSymlinks(e.repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tr := range []sessionsource.Transcript{root, child} {
		n := tr.Edits
		if n == nil {
			t.Fatalf("%s: no edit hook", tr.SessionID)
		}
		if n.Root != link || n.RootResolved != resolvedRepo || n.Dir != filepath.Join(link, "sub") || n.DirResolved != filepath.Join(resolvedRepo, "sub") {
			t.Fatalf("%s: edit hook %+v, want root %s (%s) and dir %s/sub", tr.SessionID, n, link, resolvedRepo, link)
		}
		for tool, field := range map[string]string{"Write": filePath, "Edit": filePath, "MultiEdit": filePath, "NotebookEdit": "notebook_path"} {
			if f := n.Tools[tool]; len(f) != 1 || f[0] != field {
				t.Fatalf("%s: tool %s reads %v, want [%s]", tr.SessionID, tool, f, field)
			}
		}
		if _, ok := n.Tools["Bash"]; ok {
			t.Fatal("Bash is not an edit tool")
		}
	}
}

// A working folder that can't be resolved (it was removed, or a link in it
// is broken) is not taken as given: the hook leaves DirResolved empty, so
// relative paths count nothing rather than depend on how the session was
// found. The root is still resolved.
func TestEditHookLeavesAnUnresolvableFolderEmpty(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	gone := filepath.Join(e.repo, "gone")
	n := editNaming(e.repo, gone)
	if n.Dir != gone || n.DirResolved != "" {
		t.Fatalf("edit hook %+v, want Dir %s and no DirResolved", n, gone)
	}
	if want, err := filepath.EvalSymlinks(e.repo); err != nil || n.RootResolved != want {
		t.Fatalf("RootResolved %q, want %q (%v)", n.RootResolved, want, err)
	}
}
