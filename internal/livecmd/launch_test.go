package livecmd

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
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

// hookingClaude is `entire live claude` on dir against api, with a fake
// claude that runs body with HOOK KIND posting a hook of session s1 to the
// observer as `entire live hook` would. It returns the command's arguments
// and s1's transcript path.
func hookingClaude(t *testing.T, dir, api, body string) (args []string, transcript string) {
	t.Helper()
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(t.TempDir(), "claude-home")
	transcript = filepath.Join(home, "projects", regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(repo, "-"), "s1.jsonl")
	fake := script(t, "claude", `HOOK() {
  curl -s -o /dev/null -H "Authorization: Bearer ${ENTIRE_LIVE#*#}" -d "{\"repo\":\"`+repo+`\",\"sessionId\":\"s1\",\"transcript\":\"`+transcript+`\",\"kind\":\"$1\"}" "${ENTIRE_LIVE%%#*}"
}
LOG='`+filepath.Join(repo, statusLog)+`'
`+body)
	return []string{
		claudeCmd, cwdFlag, dir, installFlag, entireFlag, fakeEntire(t), claudeFlag, fake,
		apiFlag, api, repoIDFlag, testRepoID, homeFlag, home,
	}, transcript
}

func needCurl(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("needs curl for the fake claude's hooks")
	}
}

// Claude exits with its session active and no SessionEnd: the command waits
// sessionEndMax for it, then says so; the stream stays open.
func TestWaitsForAMissingSessionEnd(t *testing.T) {
	needCurl(t)
	dir := checkout(t)
	args, _ := hookingClaude(t, dir, "http://127.0.0.1:1", `HOOK SessionStart
for i in $(seq 200); do grep -q 'Streaming Claude session s1' "$LOG" 2>/dev/null && break; sleep 0.05; done
`)
	var term syncBuffer
	start := time.Now()
	if err := Run(t.Context(), args, strings.NewReader(""), &term, &term, false); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < sessionEndMax {
		t.Errorf("returned after %v, want the %v wait for SessionEnd", took, sessionEndMax)
	}
	if !strings.Contains(term.String(), "no SessionEnd from claude within "+sessionEndMax.String()) {
		t.Errorf("output does not report the missing SessionEnd:\n%s", term.String())
	}
}

// Claude sends SessionEnd just before exiting: the session is closed on the
// server, its session.close acked.
func TestSessionEndJustBeforeExitCloses(t *testing.T) {
	needCurl(t)
	dir := checkout(t)
	in, api := newIngest(t)
	args, transcript := hookingClaude(t, dir, api, "HOOK SessionStart\nHOOK SessionEnd\n")
	if err := os.MkdirAll(filepath.Dir(transcript), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(transcript, []byte(userLine), 0o600); err != nil {
		t.Fatal(err)
	}
	var term syncBuffer
	if err := Run(t.Context(), args, strings.NewReader(""), &term, &term, false); err != nil {
		t.Fatal(err)
	}
	if got := in.stored("s1"); len(got) == 0 || got[len(got)-1] != "session.close" {
		t.Fatalf("stored %v, want the session closed\n%s", got, term.String())
	}
	if !strings.Contains(term.String(), "session s1: closed") {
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

// `entire live claude` run in a folder inside the checkout streams there
// and launches claude there: claude keeps that folder's transcript in that
// folder's Claude project directory and its hooks carry that cwd. The
// session is streamed and closed; the state stays at the checkout root.
func TestSessionInSubfolderStreams(t *testing.T) {
	needCurl(t)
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
	home := filepath.Join(t.TempDir(), "claude-home")
	transcript := filepath.Join(home, "projects", regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(sub, "-"), "s1.jsonl")
	if err := os.MkdirAll(filepath.Dir(transcript), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(transcript, []byte(userLine), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := script(t, "claude", `HOOK() {
  curl -s -o /dev/null -H "Authorization: Bearer ${ENTIRE_LIVE#*#}" -d "{\"repo\":\"$(pwd -P)\",\"sessionId\":\"s1\",\"transcript\":\"`+transcript+`\",\"kind\":\"$1\"}" "${ENTIRE_LIVE%%#*}"
}
HOOK SessionStart
HOOK SessionEnd
`)
	args := []string{claudeCmd, installFlag, entireFlag, fakeEntire(t), claudeFlag, fake, apiFlag, api, repoIDFlag, testRepoID, homeFlag, home}
	var term syncBuffer
	if err := Run(t.Context(), args, strings.NewReader(""), &term, &term, false); err != nil {
		t.Fatal(err)
	}
	if got := in.stored("s1"); len(got) == 0 || got[0] != "session.open" || got[len(got)-1] != "session.close" {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	if strings.Contains(term.String(), "Refused") {
		t.Errorf("a hook was refused:\n%s", term.String())
	}
	if _, err := os.Stat(filepath.Join(repo, streamState)); err != nil {
		t.Errorf("the stream state is not at the checkout root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sub, ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("state written in the subfolder: %v", err)
	}
}
