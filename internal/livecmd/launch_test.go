package livecmd

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
)

// userLine is a Claude transcript line the adapter turns into a record.
const userLine = `{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"hello"},"uuid":"55d2b925-6228-4ab1-9a5f-9c31fb9f4a29","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}` + "\n"

// ingest is a minimal entire-api live-session ingest: it stores each
// session's events in order and acks them.
type ingest struct {
	mu    sync.Mutex
	kinds map[string][]string // by session ID
}

func newIngest(t *testing.T) (*ingest, string) {
	t.Helper()
	in := &ingest{kinds: map[string][]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []struct {
				Seq  int    `json:"seq"`
				Kind string `json:"kind"`
			} `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		defer in.mu.Unlock()
		id := r.PathValue("session")
		for _, e := range req.Events {
			if e.Seq == len(in.kinds[id])+1 {
				in.kinds[id] = append(in.kinds[id], e.Kind)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int{"ack": len(in.kinds[id])}) //nolint:errcheck // the client retries
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return in, srv.URL
}

func (in *ingest) stored(id string) []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]string(nil), in.kinds[id]...)
}

// ids returns the sessions the ingest has events of.
func (in *ingest) ids() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	var ids []string
	for id := range in.kinds {
		ids = append(ids, id)
	}
	return ids
}

// writingClaude is `entire live claude` on dir against api, with a fake
// claude that runs body with TRANSCRIPT set to its session's transcript
// (in the project store of the folder it runs in, from its --session-id),
// LINE to a transcript line and LOG to the status log. It returns the
// command's arguments and the Claude home.
func writingClaude(t *testing.T, dir, api, body string) (args []string, home string) {
	t.Helper()
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	home = filepath.Join(t.TempDir(), "claude-home")
	fake := script(t, "claude", `[ "$1" = --session-id ] || { echo "no --session-id" >&2; exit 3; }
STORE='`+home+`/projects/'"$(pwd -P | sed 's/[^a-zA-Z0-9]/-/g')"
mkdir -p "$STORE"
TRANSCRIPT="$STORE/$2.jsonl"
LINE='`+strings.TrimSuffix(userLine, "\n")+`'
LOG='`+filepath.Join(repo, statusLog)+`'
`+body)
	return []string{
		claudeCmd, cwdFlag, dir, entireFlag, fakeEntire(t), claudeFlag, fake,
		apiFlag, api, repoIDFlag, testRepoID, homeFlag, home,
	}, home
}

// Claude writes its transcript and exits: the session is streamed and
// closed on the server, its session.close acked.
func TestClaudeExitClosesTheSession(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	args, _ := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), args, strings.NewReader(""), &term, &term, false); err != nil {
		t.Fatal(err)
	}
	ids := in.ids()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.stored(ids[0]); len(got) == 0 || got[0] != "session.open" || got[len(got)-1] != "session.close" {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	if !strings.Contains(term.String(), "session "+ids[0]+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", term.String())
	}
}

// A symbolic link committed where the live stream keeps its state (.entire,
// .entire/tmp) or its status log is refused before claude runs, and nothing
// is written through it.
func TestSymlinkedStateIsRefused(t *testing.T) {
	for _, tt := range []struct {
		name, link, want string
		file             bool // the link points at a file, else a directory
	}{
		{name: "status log", link: statusLog, want: "symbolic links are refused", file: true},
		{name: "state directory", link: stateDir, want: "refusing the live stream's state directory"},
		{name: ".entire", link: ".entire", want: "refusing the live stream's state directory"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := checkout(t)
			outside := t.TempDir()
			target := outside
			if tt.file {
				target = filepath.Join(outside, "somefile")
				if err := os.WriteFile(target, []byte("keep\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			link := filepath.Join(dir, filepath.FromSlash(tt.link))
			if err := os.MkdirAll(filepath.Dir(link), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, link); err != nil {
				t.Fatal(err)
			}
			ran := filepath.Join(t.TempDir(), "ran")
			fake := script(t, "claude", "touch '"+ran+"'\n")
			err := Run(t.Context(), claudeCommand(t, dir, fake), strings.NewReader(""), io.Discard, io.Discard, false)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if _, err := os.Stat(ran); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("claude ran: %v", err)
			}
			entries, err := os.ReadDir(outside)
			if err != nil {
				t.Fatal(err)
			}
			if tt.file {
				if data, err := os.ReadFile(target); err != nil || string(data) != "keep\n" || len(entries) != 1 {
					t.Errorf("outside file %q, %v, %d entries; want it unchanged", data, err, len(entries))
				}
			} else if len(entries) != 0 {
				t.Errorf("wrote %d entries outside the checkout", len(entries))
			}
		})
	}
}

// `entire live claude` run in a folder inside the checkout launches claude
// there: claude keeps its transcript in that folder's Claude project
// directory, and the session is streamed and closed from there; the state
// stays at the checkout root.
func TestSessionInSubfolderStreams(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub", ".claude")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(sub)
	in, api := newIngest(t)
	args, home := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	args = append(args[:1], args[3:]...) // no --cwd: the checkout of the current folder
	var term syncBuffer
	if err := Run(t.Context(), args, strings.NewReader(""), &term, &term, false); err != nil {
		t.Fatal(err)
	}
	ids := in.ids()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.stored(ids[0]); len(got) == 0 || got[0] != "session.open" || got[len(got)-1] != "session.close" {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	store := filepath.Join(home, "projects", regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(sub, "-"))
	if _, err := os.Stat(filepath.Join(store, ids[0]+".jsonl")); err != nil {
		t.Errorf("the transcript is not in the subfolder's store: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repo, streamState)); err != nil {
		t.Errorf("the stream state is not at the checkout root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sub, ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("state written in the subfolder: %v", err)
	}
}
