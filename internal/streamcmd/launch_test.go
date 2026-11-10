package streamcmd

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Event kinds the ingest stores.
const (
	kindOpen   = "session.open"
	kindClose  = "session.close"
	kindConfig = "config"
)

// userLine is a Claude transcript line the adapter turns into a record.
const userLine = `{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"hello"},"uuid":"55d2b925-6228-4ab1-9a5f-9c31fb9f4a29","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}` + "\n"

// ingest is a minimal entire-api live-session ingest: it stores each
// session's events in order, drops duplicates, acks them, and records the
// streams they came on and every request body.
type ingest struct {
	mu      sync.Mutex
	kinds   map[string][]string // by session ID
	streams map[string][]string // by session ID, each stream ID once
	bodies  [][]byte            // every request body received, in order
	// overlaps is every session's overlaps answer; "" answers 404.
	overlaps string
	asked    []string // the sessions whose overlaps were asked for
}

// setOverlaps sets every session's overlaps answer.
func (in *ingest) setOverlaps(body string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.overlaps = body
}

// askedFor returns the sessions whose overlaps were asked for.
func (in *ingest) askedFor() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.asked)
}

func newIngest(t *testing.T) (*ingest, string) {
	t.Helper()
	in := &ingest{kinds: map[string][]string{}, streams: map[string][]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []struct {
				Seq  int    `json:"seq"`
				Kind string `json:"kind"`
			} `json:"events"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || json.Unmarshal(body, &req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		defer in.mu.Unlock()
		in.bodies = append(in.bodies, body)
		id, stream := r.PathValue("session"), r.PathValue("stream")
		if !slices.Contains(in.streams[id], stream) {
			in.streams[id] = append(in.streams[id], stream)
		}
		for _, e := range req.Events {
			if e.Seq == len(in.kinds[id])+1 {
				in.kinds[id] = append(in.kinds[id], e.Kind)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int{"ack": len(in.kinds[id])}) //nolint:errcheck // the client retries
	})
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions/{session}/overlaps", func(w http.ResponseWriter, r *http.Request) {
		in.mu.Lock()
		defer in.mu.Unlock()
		in.asked = append(in.asked, r.PathValue("session"))
		if in.overlaps == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, in.overlaps) //nolint:errcheck // the client retries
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

// received returns every request body the ingest got.
func (in *ingest) received() [][]byte {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.bodies)
}

// streamIDs returns the streams session id's events came on.
func (in *ingest) streamIDs(id string) []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]string(nil), in.streams[id]...)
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

// fakeRun is `entire stream claude` or `entire stream pi` with a fake agent
// (writingClaude, writingPi).
type fakeRun struct {
	args     []string // the command's arguments, without the agent's after --
	home     string   // the agent's home
	argsFile string   // the agent's arguments, one per line, once it ran
}

// writingClaude is `entire stream claude` on dir against api (liveEnv), with a fake
// claude that records its arguments, then runs body with ID set to its
// session (its --session-id, --resume or -r), TRANSCRIPT to that session's
// transcript (in the project store of the folder it runs in), LINE to a
// transcript line and LOGS to the folder of the status logs.
func writingClaude(t *testing.T, dir, api, body string) fakeRun {
	t.Helper()
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	r := fakeRun{home: filepath.Join(base, "claude-home"), argsFile: filepath.Join(base, "args")}
	fake := script(t, "claude", `printf '%s\n' "$@" > '`+r.argsFile+`'
ID=
prev=
for a in "$@"; do
	case "$prev" in --session-id|--resume|-r) ID=$a;; esac
	case "$a" in --resume=*) ID=${a#--resume=};; esac
	prev=$a
done
[ -n "$ID" ] || { echo "no session ID" >&2; exit 3; }
STORE='`+r.home+`/projects/'"$(pwd -P | sed 's/[^a-zA-Z0-9]/-/g')"
mkdir -p "$STORE"
TRANSCRIPT="$STORE/$ID.jsonl"
LINE='`+strings.TrimSuffix(userLine, "\n")+`'
LOGS='`+filepath.Join(repo, logsDir)+`'
`+body)
	liveEnv(t, dir, fake, api, r.home)
	r.args = []string{claudeCmd}
	return r
}

// agentArgs returns the arguments the fake agent ran with, or nil when it
// didn't run.
func (r fakeRun) agentArgs(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(r.argsFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// Claude writes its transcript and exits: the session is streamed and
// closed on the server, its session.close acked.
func TestClaudeExitClosesTheSession(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	ids := in.ids()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.stored(ids[0]); len(got) == 0 || got[0] != kindOpen || got[len(got)-1] != kindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	if !regexp.MustCompile(`^streamed claude:` + ids[0] + `: [0-9]+ events delivered in [0-9]+s; the stream is closed\n$`).MatchString(term.String()) {
		t.Errorf("a run that went well printed %q, want its closing line only", term.String())
	}
	if !strings.Contains(statusLogs(t, dir), "session "+ids[0]+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", statusLogs(t, dir))
	}
}

// A symbolic link committed where the live stream keeps its state (.entire,
// .entire/tmp) or its status logs (.entire/tmp/logs) is refused before
// claude runs, and nothing is written through it.
func TestSymlinkedStateIsRefused(t *testing.T) {
	const refused = "refusing the live stream's state directory"
	for _, tt := range []struct {
		name, link, want string
		file             bool // the link points at a file, else a directory
	}{
		{name: "status logs", link: logsDir, want: refused},
		{name: "state directory", link: stateDir, want: refused},
		{name: ".entire", link: ".entire", want: refused},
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
			err := Run(t.Context(), claudeCommand(t, dir, fake), strings.NewReader(""), io.Discard, io.Discard)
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

// `entire stream claude` run in a folder inside the checkout launches claude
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
	in, api := newIngest(t)
	r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	t.Chdir(sub) // the checkout is the current folder's
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	ids := in.ids()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.stored(ids[0]); len(got) == 0 || got[0] != kindOpen || got[len(got)-1] != kindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	store := filepath.Join(r.home, "projects", regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(sub, "-"))
	if _, err := os.Stat(filepath.Join(store, ids[0]+".jsonl")); err != nil {
		t.Errorf("the transcript is not in the subfolder's store: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repo, streamsDir)); err != nil {
		t.Errorf("the stream state is not at the checkout root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sub, ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("state written in the subfolder: %v", err)
	}
}

// `entire stream claude -- --resume <id>` run at the checkout root, for a
// session that ran in a folder inside it, launches claude in that folder
// and says so. Claude (2.1.308) resumes such a session from any folder and
// appends to its transcript where it is, as the fake claude does: run in
// the root, the stream would wait for a transcript in the root's store.
func TestResumeLaunchesWhereTheSessionRan(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	ranIn := filepath.Join(t.TempDir(), "pwd")
	in, api := newIngest(t)
	r := writingClaude(t, dir, api, `pwd -P > '`+ranIn+`'
FOUND=$(find "$(dirname "$STORE")" -maxdepth 2 -name "$ID.jsonl" | head -n 1)
[ -n "$FOUND" ] && TRANSCRIPT=$FOUND
printf '%s\n' "$LINE" >> "$TRANSCRIPT"
`)
	line := strings.Replace(userLine, `"cwd":"/repo"`, `"cwd":"`+sub+`"`, 1)
	previous := filepath.Join(r.home, "projects", encode(sub), givenID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(previous, []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
	var term syncBuffer
	err = Run(t.Context(), append(r.args, "--", resumeOption, givenID, printArg, promptX), strings.NewReader(""), &term, &term)
	if err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
		t.Errorf("claude ran in %q (%v), want %s where the session ran", got, err, sub)
	}
	if got := in.stored(givenID); len(got) < 3 || got[0] != kindOpen || got[len(got)-1] != kindClose {
		t.Fatalf("stored %v, want the session's two lines, opened and closed\n%s", got, term.String())
	}
	if out := statusLogs(t, dir); !strings.Contains(out, "in sub, where it ran") {
		t.Errorf("the launch folder is not reported:\n%s", out)
	}
}

// A --resume of a session whose transcript doesn't say where it ran (a
// first line over the read limit) still launches claude in the current
// folder and streams it, as it did before --resume looked the session up:
// claude.Locate can't place it, but claude resumes it.
func TestResumeOfAnUnreadableSessionLaunchesHere(t *testing.T) {
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := newIngest(t)
	// Claude exits once the line is streamed: redacting 17 MiB under the
	// race detector takes longer than the final flush waits.
	streamed := filepath.Join(t.TempDir(), "streamed")
	r := writingClaude(t, dir, api, `for i in $(seq 1200); do [ -e '`+streamed+`' ] && break; sleep 0.05; done`+"\n")
	go func() {
		for len(in.stored(givenID)) < 2 && t.Context().Err() == nil {
			time.Sleep(50 * time.Millisecond)
		}
		_ = os.WriteFile(streamed, nil, 0o600) //nolint:errcheck // claude then waits for its timeout
	}()
	previous := filepath.Join(r.home, "projects", encode(repo), givenID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	big := strings.Replace(userLine, `"cwd":"/repo"`, `"cwd":"`+repo+`","pad":"`+strings.Repeat("x", 17<<20)+`"`, 1)
	if err := os.WriteFile(previous, []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	var term syncBuffer
	err = Run(t.Context(), append(r.args, "--", resumeOption, givenID, printArg, promptX), strings.NewReader(""), &term, &term)
	if err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got := r.agentArgs(t); !slices.Contains(got, givenID) {
		t.Fatalf("claude ran with %q, want --resume %s", got, givenID)
	}
	if got := in.stored(givenID); len(got) < 2 || got[0] != kindOpen || got[len(got)-1] != kindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
}

// A --resume of a session that ran outside the checkout is refused, as
// attach refuses it, before claude runs: it would be streamed to this
// checkout's repo.
func TestResumeOfAnotherCheckoutsSessionIsRefused(t *testing.T) {
	dir := checkout(t)
	r := writingClaude(t, dir, "http://127.0.0.1:1", "")
	previous := filepath.Join(r.home, "projects", encode("/elsewhere"), givenID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(previous, []byte(strings.Replace(userLine, `"cwd":"/repo"`, `"cwd":"/elsewhere"`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	err := Run(t.Context(), append(r.args, "--", resumeOption, givenID), strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "not in this checkout") {
		t.Fatalf("err = %v, want the refusal", err)
	}
	if got := r.agentArgs(t); got != nil {
		t.Errorf("claude ran with %q", got)
	}
}
