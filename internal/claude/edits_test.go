package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// ingest is an httptest model of entire-api's event ingest that keeps each
// session's files.edited bodies, acking every event it is sent.
type ingest struct {
	srv    *httptest.Server
	mu     sync.Mutex
	edited map[string][]string // by session
}

func newIngest(t *testing.T) *ingest {
	t.Helper()
	in := &ingest{edited: map[string][]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		var req struct {
			Events []struct {
				Seq  int64           `json:"seq"`
				Kind string          `json:"kind"`
				Body json.RawMessage `json:"body"`
			} `json:"events"`
		}
		if err != nil || json.Unmarshal(data, &req) != nil || len(req.Events) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		for _, e := range req.Events {
			if e.Kind == "files.edited" {
				in.edited[r.PathValue("session")] = append(in.edited[r.PathValue("session")], string(e.Body))
			}
		}
		in.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]int64{"ack": req.Events[len(req.Events)-1].Seq}); err != nil {
			return // the client went away; it retries
		}
	})
	in.srv = httptest.NewServer(mux)
	t.Cleanup(in.srv.Close)
	return in
}

func (in *ingest) editedBodies(session string) []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.edited[session])
}

// testCredentials point a client at the ingest model.
type testCredentials struct{ url string }

func (c testCredentials) Token(context.Context) (string, error) { return "token", nil }
func (c testCredentials) Target(context.Context) (string, string, error) {
	return c.url, "repo-1", nil
}
func (testCredentials) RefreshToken(context.Context) error  { return nil }
func (testCredentials) RefreshTarget(context.Context) error { return nil }

// toolLines is an assistant line of session id calling the tools (id,
// name, file_path) in cwd, then a user line with a successful result for
// each.
func toolLines(cwd, id string, calls ...[3]string) []string {
	str := func(v string) string {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		return string(b)
	}
	var uses, results []string
	for _, c := range calls {
		uses = append(uses, fmt.Sprintf(`{"type":"tool_use","id":%s,"name":%s,"input":{"file_path":%s}}`, str(c[0]), str(c[1]), str(c[2])))
		results = append(results, fmt.Sprintf(`{"type":"tool_result","tool_use_id":%s,"content":[{"type":"text","text":"ok"}]}`, str(c[0])))
	}
	const head = `{"parentUuid":null,"isSidechain":true,"userType":"external","cwd":%s,"sessionId":%s,"version":"2.1.3","gitBranch":"main",`
	return []string{
		fmt.Sprintf(head+`"type":"assistant","uuid":"00000000-0000-4000-8000-0000000000a1","timestamp":"2026-03-18T00:03:15.000Z","message":{"model":"claude-opus-5-5","id":"msg_A1","type":"message","role":"assistant","content":[%s],"stop_reason":"tool_use","usage":{"input_tokens":1,"output_tokens":1}}}`+"\n",
			str(cwd), str(id), strings.Join(uses, ",")),
		fmt.Sprintf(head+`"type":"user","uuid":"00000000-0000-4000-8000-0000000000a2","timestamp":"2026-03-18T00:03:16.000Z","message":{"role":"user","content":[%s]}}`+"\n",
			str(cwd), str(id), strings.Join(results, ",")),
	}
}

// A subagent's edits, through Follow and the real sessionsource, are its
// child session's files.edited: launched through a link to the checkout
// from a subfolder, a path through the link, a relative one and one in a
// Claude worktree all land on the checkout's own paths.
func TestSubagentEditsAreItsFilesEdited(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	sub := filepath.Join(e.repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(filepath.Dir(e.repo), "link")
	if err := os.Symlink(e.repo, link); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(e.repo)
	if err != nil {
		t.Fatal(err)
	}
	cfg := e.cfg
	cfg.Repo = link
	launch := filepath.Join(link, "sub")
	path := e.transcript(launch, sessionID)
	write(t, path, userLine(launch, sessionID))
	write(t, filepath.Join(filepath.Dir(path), sessionID, "subagents", "agent-a1.jsonl"),
		toolLines(sub, sessionID,
			[3]string{"toolu_1", "Edit", filepath.Join(launch, "src", "auth.go")},
			[3]string{"toolu_2", "Write", "rel.go"},
			// As Claude names it, with links resolved (macOS: /private/var/…).
			[3]string{"toolu_3", "Edit", filepath.Join(resolved, ".claude", "worktrees", "w1", "src", "auth.go")},
			[3]string{"toolu_4", "Bash", filepath.Join(resolved, "x.go")},
		)...)
	s, err := Expect(cfg, launch, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	in := newIngest(t)
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Follow(ctx, cfg, s, sessionsource.NewStarter(client, sessionsource.Options{}), make(chan struct{}))
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Follow: %v", err)
		}
	})
	want := `{"paths":[{"path":"sub/src/auth.go","at":"2026-03-18T00:03:15.000Z"},{"path":"sub/rel.go","at":"2026-03-18T00:03:15.000Z"},{"path":"src/auth.go","at":"2026-03-18T00:03:15.000Z"}]}`
	child := sessionID + ":agent:a1"
	eventually(t, "the subagent's files.edited", func() bool { return len(in.editedBodies(child)) > 0 })
	if got := in.editedBodies(child); len(got) != 1 || got[0] != want {
		t.Fatalf("files.edited of %s:\ngot  %q\nwant %q", child, got, want)
	}
	if got := in.editedBodies(sessionID); len(got) != 0 {
		t.Fatalf("the root session sent %q", got)
	}
}

// Claude's worktrees under .claude/worktrees/<name>/ are re-rooted: their
// files are the checkout's; the worktree folder itself is no file.
func TestClaudeWorktreesAreRerooted(t *testing.T) {
	t.Parallel()
	const auth, settings = "src/auth.go", ".claude/settings.json"
	for _, c := range []struct {
		in, want string
		ok       bool
	}{
		{worktrees + "w1/" + auth, auth, true},
		{worktrees + "w1/" + settings, settings, true},
		{".claude/worktrees/w1", "", false},
		{settings, settings, true},
		{"src/.claude/worktrees/w1/a.go", "src/.claude/worktrees/w1/a.go", true},
		{auth, auth, true},
	} {
		got, ok := rebaseWorktree(c.in)
		if got != c.want || ok != c.ok {
			t.Errorf("rebaseWorktree(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

// A working folder that can't be resolved (it was removed, or a link in it
// is broken) is not taken as given: the hook leaves WorkDir empty, so
// relative paths count nothing rather than depend on how the session was
// found. The root is still resolved.
func TestEditHookLeavesAnUnresolvableFolderEmpty(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	n := editNaming(e.repo, filepath.Join(e.repo, "gone"))
	if n.WorkDir != "" {
		t.Fatalf("WorkDir %q, want none", n.WorkDir)
	}
	if want, err := filepath.EvalSymlinks(e.repo); err != nil || n.RootResolved != want {
		t.Fatalf("RootResolved %q, want %q (%v)", n.RootResolved, want, err)
	}
}
