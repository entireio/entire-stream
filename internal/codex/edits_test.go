package codex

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
	"sync"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// ingest is an httptest model of entire-api's event ingest that keeps each
// session's files.edited bodies and every event, acking every event it is
// sent.
type ingest struct {
	srv    *httptest.Server
	mu     sync.Mutex
	edited map[string][]string        // by session
	events map[string][]ingestedEvent // by session, as received
}

// ingestedEvent is one event the ingest received.
type ingestedEvent struct {
	stream string
	seq    int64
	kind   string
	body   string
}

func newIngest(t *testing.T) *ingest {
	t.Helper()
	in := &ingest{edited: map[string][]string{}, events: map[string][]ingestedEvent{}}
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
			session := r.PathValue("session")
			in.events[session] = append(in.events[session], ingestedEvent{stream: r.PathValue("stream"), seq: e.Seq, kind: e.Kind, body: string(e.Body)})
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

// received is every event session's streams were sent, as received.
func (in *ingest) received(session string) []ingestedEvent {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.events[session])
}

// testCredentials point a client at the ingest model.
type testCredentials struct{ url string }

func (c testCredentials) Token(context.Context) (string, error) { return "token", nil }
func (c testCredentials) Target(context.Context) (string, string, error) {
	return c.url, "repo-1", nil
}
func (testCredentials) RefreshToken(context.Context) error  { return nil }
func (testCredentials) RefreshTarget(context.Context) error { return nil }

// update is a file change's type for an updated file.
const update = "update"

// fileChangeLine is a rollout line of a completed FileChange item id with
// status and changes (path → {type, move_path}), as Codex saves an
// apply_patch.
func fileChangeLine(t *testing.T, id, status string, changes map[string][2]string) string {
	t.Helper()
	cs := map[string]map[string]any{}
	for path, c := range changes {
		cs[path] = map[string]any{"type": c[0], "unified_diff": "@@ -1 +1 @@\n-a\n+b\n", "content": "b\n", "move_path": nil}
		if c[1] != "" {
			cs[path]["move_path"] = c[1]
		}
	}
	item, err := json.Marshal(map[string]any{"type": "FileChange", "id": id, "changes": cs, "status": status})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"timestamp":"2030-01-02T03:04:20.000Z","type":"event_msg","payload":{"type":"item_completed","turn_id":"t1","item":%s}}`, item) + "\n"
}

// Codex's file changes, through FollowRollout and the real sessionsource,
// are the session's files.edited: a change in the checkout, a relative path
// (placed against the session's cwd) and both ends of a move count; a path
// outside the checkout and a failed change don't. A shell command is no
// edit.
func TestFileChangesAreFilesEdited(t *testing.T) {
	t.Parallel()
	cfg := rolloutConfig(t)
	sub := filepath.Join(cfg.Repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "x.go")
	content := metaLine(sub, "") + rolloutTurns +
		fileChangeLine(t, "f1", "completed", map[string][2]string{
			filepath.Join(cfg.Repo, "src", "auth.go"): {update, ""},
			"rel.go":                     {"add", ""},
			filepath.Join(sub, "old.go"): {update, filepath.Join(sub, "new.go")},
			outside:                      {update, ""},
		}) +
		fileChangeLine(t, "f2", "failed", map[string][2]string{filepath.Join(cfg.Repo, "failed.go"): {update, ""}})
	path := writeRollout(t, cfg, "2030/01/02", rolloutName(rolloutID), content)
	in := newIngest(t)
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- FollowRollout(ctx, cfg, Rollout{ID: rolloutID, Path: path, CWD: sub}, sessionsource.NewStarter(client, sessionsource.Options{}))
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("FollowRollout: %v", err)
		}
	})
	const at = "2030-01-02T03:04:20.000Z"
	want := `{"paths":[{"path":"src/auth.go","at":"` + at + `"},{"path":"sub/old.go","at":"` + at + `"},{"path":"sub/new.go","at":"` + at + `"},{"path":"sub/rel.go","at":"` + at + `"}]}`
	waitFor(t, "the session's files.edited", func() bool { return len(in.editedBodies(rolloutID)) > 0 })
	if got := in.editedBodies(rolloutID); len(got) != 1 || got[0] != want {
		t.Fatalf("files.edited:\ngot  %q\nwant %q", got, want)
	}
}

func TestFileChangePaths(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		input string
		want  []string
	}{
		{`{"changes":[{"path":"/r/a.go","kind":"update","diff":""},{"path":"/r/b.go","kind":"update","move_path":"/r/c.go","diff":""}]}`, []string{"/r/a.go", "/r/b.go", "/r/c.go"}},
		{`{"changes":[]}`, nil},
		{`not json`, nil},
	} {
		if got := fileChangePaths(json.RawMessage(c.input)); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, want %q", c.input, got, c.want)
		}
	}
}
