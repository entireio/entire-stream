package pi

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
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// ingest is an httptest model of entire-api's event ingest that keeps the
// files.edited bodies it is sent, acking every event.
type ingest struct {
	srv    *httptest.Server
	mu     sync.Mutex
	edited []string
}

func newIngest(t *testing.T) *ingest {
	t.Helper()
	in := &ingest{}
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
				in.edited = append(in.edited, string(e.Body))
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

func (in *ingest) editedBodies() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Clone(in.edited)
}

// testCredentials point a client at the ingest model.
type testCredentials struct{ url string }

func (c testCredentials) Token(context.Context) (string, error) { return "token", nil }
func (c testCredentials) Target(context.Context) (string, string, error) {
	return c.url, "repo-1", nil
}
func (testCredentials) RefreshToken(context.Context) error  { return nil }
func (testCredentials) RefreshTarget(context.Context) error { return nil }

// Pi's tool names, as it saves them.
const (
	piEdit  = "edit"
	piWrite = "write"
	piBash  = "bash"
)

// toolCall is one toolCall block of a Pi assistant message: Pi's tool name
// and its path argument.
type toolCall struct{ id, name, path string }

// assistantEntry is a Pi assistant message entry id under parent, at ts,
// calling tools, as Pi saves it.
func assistantEntry(t *testing.T, id, parent, ts string, calls ...toolCall) string {
	t.Helper()
	content := []map[string]any{}
	for _, c := range calls {
		args := map[string]any{"path": c.path}
		switch c.name {
		case piEdit:
			args["edits"] = []map[string]string{{"oldText": "a", "newText": "b"}}
		case piWrite:
			args["content"] = "b\n"
		case piBash:
			args = map[string]any{"command": "rm " + c.path}
		}
		content = append(content, map[string]any{"type": "toolCall", "id": c.id, "name": c.name, "arguments": args})
	}
	msg, err := json.Marshal(map[string]any{
		"role": "assistant", "content": content, "api": "anthropic-messages", "provider": "anthropic",
		"model": "claude-sonnet-4-5", "stopReason": "toolUse", "timestamp": 1,
		"usage": map[string]any{"input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%q,"timestamp":%q,"message":%s}`, id, parent, ts, msg)
}

// resultEntry is the toolResult entry id under parent of tool call call
// (Pi's tool name), failed when isError.
func resultEntry(id, parent, call, name string, isError bool) string {
	return fmt.Sprintf(`{"type":"message","id":%q,"parentId":%q,"timestamp":"2030-01-02T03:04:30.000Z","message":{"role":"toolResult","toolCallId":%q,"toolName":%q,"content":[{"type":"text","text":"done"}],"isError":%t,"timestamp":1}}`,
		id, parent, call, name, isError)
}

// Pi's successful edit and write calls, through Follow and the real
// sessionsource, are the session's files.edited, each sent once its result
// is written: a path in the checkout, one relative to the session's cwd
// (also with Pi's "@" prefix) count; a path outside the checkout, a failed
// call and a bash command don't. A call is counted once, though Pi's
// adapter sends its message again with each result.
func TestEditsAreFilesEdited(t *testing.T) {
	t.Parallel()
	e := newFollowEnv(t)
	sub := filepath.Join(e.repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	const id = "0199-edit"
	path := writeSession(t, e.home, "", sub, "s.jsonl", id, time.Now())
	s, err := Locate(e.cfg, id)
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "x.go")
	const at1, at2 = "2030-01-02T03:04:20.000Z", "2030-01-02T03:04:40.000Z"
	appendLines(t, path,
		assistantEntry(t, "a1", "u1", at1,
			toolCall{"c1", piEdit, filepath.Join(e.repo, "src", "auth.go")},
			toolCall{"c2", piWrite, "rel.go"},
			toolCall{"c3", piEdit, outside},
			toolCall{"c4", piEdit, filepath.Join(e.repo, "failed.go")},
			toolCall{"c5", piBash, filepath.Join(e.repo, "gone.go")},
		),
		resultEntry("r1", "a1", "c1", piEdit, false),
		resultEntry("r2", "r1", "c2", piWrite, false),
		resultEntry("r3", "r2", "c3", piEdit, false),
		resultEntry("r4", "r3", "c4", piEdit, true),
		resultEntry("r5", "r4", "c5", piBash, false),
		// Its result not written yet: not an edit so far.
		assistantEntry(t, "a2", "r5", at2,
			toolCall{"c6", piEdit, "@" + filepath.Join("..", "src", "auth.go")},
			toolCall{"c7", piWrite, "pending.go"},
		),
	)

	in := newIngest(t)
	client := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}})
	t.Cleanup(client.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Follow(ctx, e.cfg, s, sessionsource.NewStarter(client, sessionsource.Options{}), nil) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Follow: %v", err)
		}
	})

	want := []string{
		`{"paths":[{"path":"src/auth.go","at":"` + at1 + `"}]}`,
		`{"paths":[{"path":"sub/rel.go","at":"` + at1 + `"}]}`,
	}
	waitFor(t, "the first edits", func() bool { return len(in.editedBodies()) >= len(want) })
	// A little longer, for anything sent that shouldn't be.
	time.Sleep(200 * time.Millisecond)
	if got := in.editedBodies(); !slices.Equal(got, want) {
		t.Fatalf("files.edited:\ngot  %q\nwant %q", got, want)
	}

	appendLines(t, path, resultEntry("r6", "a2", "c6", piEdit, false))
	want = append(want, `{"paths":[{"path":"src/auth.go","at":"`+at2+`"}]}`)
	waitFor(t, "the later edit", func() bool { return len(in.editedBodies()) >= len(want) })
	time.Sleep(200 * time.Millisecond)
	if got := in.editedBodies(); !slices.Equal(got, want) {
		t.Fatalf("files.edited after a result:\ngot  %q\nwant %q", got, want)
	}
}

// Pi's edit and write read their path argument as its resolveToCwd does:
// "@" dropped, Unicode spaces plain, "~" the home folder.
func TestToolPaths(t *testing.T) {
	t.Parallel()
	paths := toolPaths("/home/me")
	noHome := toolPaths("")
	for _, c := range []struct {
		input        string
		want, noHome []string
	}{
		{`{"path":"/r/a.go","edits":[]}`, []string{"/r/a.go"}, []string{"/r/a.go"}},
		{`{"path":"a.go"}`, []string{"a.go"}, []string{"a.go"}},
		{`{"path":"@src/a.go"}`, []string{"src/a.go"}, []string{"src/a.go"}},
		{`{"path":"~/r/a.go"}`, []string{"/home/me/r/a.go"}, nil},
		{`{"path":"@~/r/a.go"}`, []string{"/home/me/r/a.go"}, nil},
		{`{"path":"~"}`, []string{"/home/me"}, nil},
		{`{"path":"~x/a.go"}`, []string{"~x/a.go"}, []string{"~x/a.go"}},
		{`{"path":"my file.go"}`, []string{"my file.go"}, []string{"my file.go"}},
		{`{"path":"@"}`, nil, nil},
		{`{"path":""}`, nil, nil},
		{`{}`, nil, nil},
		{`not json`, nil, nil},
	} {
		if got := paths(json.RawMessage(c.input)); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, want %q", c.input, got, c.want)
		}
		if got := noHome(json.RawMessage(c.input)); !slices.Equal(got, c.noHome) {
			t.Errorf("%s without a home: %q, want %q", c.input, got, c.noHome)
		}
	}
}
