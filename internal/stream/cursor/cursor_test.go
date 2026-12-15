package cursor

import (
	"bytes"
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

	"github.com/entireio/cli/transcript"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A new session: cursor-agent gets --new-session-id with a fresh UUIDv4,
// and its session, written after launch, is streamed and closed.
func TestCursorNewSessionStreams(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingCursor(t, dir, api, `mkdir -p "$TDIR"; printf '%s\n' "$U1" "$A1" "$A2" "$END" > "$T"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", "hi"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	args := r.AgentArgs(t)
	if len(args) != 3 || args[0] != cursorNewSessionOption || args[2] != "hi" ||
		!regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(args[1]) {
		t.Fatalf("cursor-agent ran with %q, want --new-session-id <uuidv4> hi", args)
	}
	got := in.Stored(args[1])
	if !slices.Equal(got, []string{streamtest.KindOpen, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindClose}) {
		t.Fatalf("stored %v, want the session's three lines, opened and closed\n%s", got, term.String())
	}
	// session.open names this build, next to the installed CLI's version.
	if first := string(in.Received()[0]); !strings.Contains(first, `"streamVersion":"`+agentrun.Version()+`"`) {
		t.Errorf("session.open does not carry streamVersion %q: %s", agentrun.Version(), first)
	}
	if !strings.Contains(streamtest.StatusLogs(t, dir), "session "+args[1]+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", streamtest.StatusLogs(t, dir))
	}
}

// A cursor-agent that ignores --new-session-id and names its session itself
// is not streamed: only the session entire stream launched is, and the
// summary says the other appeared.
func TestCursorThatIgnoresTheIDIsNotStreamed(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingCursor(t, dir, api, `mkdir -p "$TDIR"; printf '%s\n' "$U1" "$A1" > "$T"`+"\n")
	t.Setenv("IGNORE_ID", "1")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	const self = "55555555-5555-4555-8555-555555555555"
	if got := in.Stored(self); got != nil {
		t.Fatalf("stored %v for %s, a session entire stream did not launch\n%s", got, self, term.String())
	}
	if out := streamtest.StatusLogs(t, dir); !strings.Contains(out, "wrote no transcript") || !strings.Contains(out, "were not streamed") || !strings.Contains(out, self) {
		t.Errorf("not reported:\n%s", out)
	}
}

// eventIngest is an entire-api ingest that keeps each stream's events,
// bodies included, and creates file mark once a session has markAt events.
type eventIngest struct {
	mu      sync.Mutex
	streams map[string][]json.RawMessage // by session/stream, in seq order
	kinds   map[string][]string
	mark    string
	markAt  int
}

func newEventIngest(t *testing.T, mark string, markAt int) (*eventIngest, string) {
	t.Helper()
	in := &eventIngest{streams: map[string][]json.RawMessage{}, kinds: map[string][]string{}, mark: mark, markAt: markAt}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Events []struct {
				Seq  int             `json:"seq"`
				Kind string          `json:"kind"`
				Body json.RawMessage `json:"body"`
			} `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		in.mu.Lock()
		defer in.mu.Unlock()
		key := r.PathValue("session") + "/" + r.PathValue("stream")
		for _, e := range req.Events {
			if e.Seq == len(in.kinds[key])+1 {
				in.kinds[key] = append(in.kinds[key], e.Kind)
				in.streams[key] = append(in.streams[key], e.Body)
			}
		}
		if len(in.kinds[key]) >= in.markAt {
			_ = os.WriteFile(in.mark, nil, 0o600) //nolint:errcheck // the fake waits for it
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int{"ack": len(in.kinds[key])}) //nolint:errcheck // the client retries
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return in, srv.URL
}

// Cursor drops the trailing turn_ended line at the start of the next turn
// by truncating and rewriting its transcript, the next user line in its
// place: the stream carries on (one stream, no restart), and what it sent
// folds to what a checkpoint stores for the final transcript.
func TestCursorTurnRewriteCarriesOn(t *testing.T) {
	dir := streamtest.Checkout(t)
	mark := filepath.Join(t.TempDir(), "turn1-streamed")
	// session.open and turn 1's three messages.
	in, api := newEventIngest(t, mark, 4)
	r := streamtest.WritingCursor(t, dir, api, `mkdir -p "$TDIR"
printf '%s\n' "$U1" "$A1" "$A2" "$END" > "$T"
n=0; while [ ! -e '`+mark+`' ]; do n=$((n+1)); [ $n -gt 400 ] && { echo "turn 1 not streamed" >&2; exit 9; }; sleep 0.05; done
printf '%s\n' "$U1" "$A1" "$A2" "$U2" > "$T"
sleep 0.4
printf '%s\n' "$A3" "$A4" "$END" >> "$T"
cp "$T" '`+filepath.Join(filepath.Dir(mark), "final.jsonl")+`'
`)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if len(in.streams) != 1 {
		t.Fatalf("%d streams (%v), want one: the rewrite must not start a new stream\n%s", len(in.streams), in.kinds, term.String())
	}
	var records []transcript.Record
	for key, kinds := range in.kinds {
		if kinds[0] != streamtest.KindOpen || kinds[len(kinds)-1] != streamtest.KindClose {
			t.Fatalf("stream %s: %v, want it opened and closed", key, kinds)
		}
		for i, kind := range kinds {
			if kind != streamtest.KindRecords {
				continue
			}
			var body struct {
				Records []json.RawMessage `json:"records"`
			}
			if err := json.Unmarshal(in.streams[key][i], &body); err != nil {
				t.Fatal(err)
			}
			for _, raw := range body.Records {
				var rec transcript.Record
				if err := json.Unmarshal(raw, &rec); err != nil {
					t.Fatal(err)
				}
				records = append(records, rec)
			}
		}
	}
	final, err := os.ReadFile(filepath.Join(filepath.Dir(mark), "final.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.Join([]string{streamtest.CursorU1, streamtest.CursorA1, streamtest.CursorA2, streamtest.CursorU2, streamtest.CursorA3, streamtest.CursorA4, streamtest.CursorEnd}, "\n") + "\n"; string(final) != want {
		t.Fatalf("the fake's final transcript:\n%s", final)
	}
	opts := transcript.Options{Agent: "cursor"}
	want, err := transcript.Convert(final, opts)
	if err != nil {
		t.Fatal(err)
	}
	got, err := transcript.Fold(records, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed records fold to\n%s\nwant (Convert of the final transcript)\n%s\n%s", got, want, term.String())
	}
}

// --resume <id> of a session that ran in a folder inside the checkout runs
// cursor-agent there (Cursor finds the chat by its folder), with the
// arguments as given, and streams it.
func TestCursorResumeRunsWhereItRan(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	ranIn := filepath.Join(t.TempDir(), "pwd")
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingCursor(t, dir, api, `pwd -P > '`+ranIn+`'
printf '%s\n' "$U1" "$A1" "$A2" "$U2" > "$T"
`)
	streamtest.CursorChat(t, r.Home, sub, cursorID, 5, streamtest.CursorU1, streamtest.CursorA1, streamtest.CursorA2, streamtest.CursorEnd)
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), append(r.Args, "--", cursorResumeOption+"="+cursorID), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got := r.AgentArgs(t); !slices.Equal(got, []string{cursorResumeOption + "=" + cursorID}) {
		t.Errorf("cursor-agent ran with %q", got)
	}
	if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
		t.Errorf("cursor-agent ran in %q (%v), want %s", got, err, sub)
	}
	if got := in.Stored(cursorID); !slices.Equal(got, []string{streamtest.KindOpen, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindRecords, streamtest.KindClose}) {
		t.Errorf("stored %v, want its four lines\n%s", got, term.String())
	}
	if !strings.Contains(streamtest.StatusLogs(t, dir), "resuming Cursor session "+cursorID+" in sub, where it ran") {
		t.Errorf("the launch folder is not reported:\n%s", streamtest.StatusLogs(t, dir))
	}
}

// --continue and the resume subcommand resume the newest session of the
// launch folder, by Cursor's rule, as --resume <id>.
func TestCursorContinueResumesTheNewest(t *testing.T) {
	for _, args := range [][]string{{cursorContinueOption}, {cursorResume}} {
		t.Run(args[0], func(t *testing.T) {
			dir := streamtest.Checkout(t)
			repo, err := filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			_, api := streamtest.NewIngest(t)
			r := streamtest.WritingCursor(t, dir, api, "")
			streamtest.CursorChat(t, r.Home, repo, cursorID, 9, streamtest.CursorU1)
			streamtest.CursorChat(t, r.Home, repo, cursorNewID, 5, streamtest.CursorU1)
			var term streamtest.SyncBuffer
			if err := Run(t.Context(), append(append(r.Args, "--"), args...), strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got := r.AgentArgs(t); !slices.Equal(got, []string{cursorResumeOption, cursorID}) {
				t.Errorf("cursor-agent ran with %q, want --resume %s", got, cursorID)
			}
		})
	}
}

// What entire stream cursor can't stream is refused before cursor-agent
// runs.
func TestCursorRefusals(t *testing.T) {
	for _, tt := range []struct {
		name string
		args []string
		env  string
		chat string // a session cursorID ran in this folder of the checkout
		want string
	}{
		{name: cursorPicker, args: []string{cursorResumeOption}, want: cursorPicker},
		{name: "ls", args: []string{"ls"}, want: cursorPicker},
		{name: "worktree", args: []string{cursorWorktree}, want: cursorWorktree},
		{name: "unknown resume", args: []string{cursorResumeOption, cursorID}, want: "no such Cursor session"},
		{name: "continue with none", args: []string{cursorContinueOption}, want: "no Cursor session to continue"},
		{name: "data dir", env: "/elsewhere", want: cursorDataDirEnv},
		{name: "an existing new ID", args: []string{cursorNewSessionOption, cursorID}, chat: ".", want: "already a Cursor session"},
		{name: "resume where it ran, removed", args: []string{cursorResumeOption, cursorID}, chat: "gone", want: "gone, where it ran, no longer exists"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := streamtest.Checkout(t)
			r := streamtest.WritingCursor(t, dir, "http://127.0.0.1:1", "")
			if tt.chat != "" {
				repo, err := filepath.EvalSymlinks(dir)
				if err != nil {
					t.Fatal(err)
				}
				streamtest.CursorChat(t, r.Home, filepath.Join(repo, tt.chat), cursorID, 1, streamtest.CursorU1)
			}
			if tt.env != "" {
				t.Setenv(cursorDataDirEnv, tt.env)
			}
			err := Run(t.Context(), append(append(r.Args, "--"), tt.args...), strings.NewReader(""), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := r.AgentArgs(t); got != nil {
				t.Errorf("cursor-agent ran with %q", got)
			}
		})
	}
}

// cursor-agent's exit code is the command's.
func TestCursorExitCode(t *testing.T) {
	dir := streamtest.Checkout(t)
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingCursor(t, dir, api, "exit 4\n")
	err := Run(t.Context(), r.Args, strings.NewReader(""), io.Discard, io.Discard)
	var exit *agentrun.ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != cursorBinName {
		t.Fatalf("err = %v, want cursor-agent's exit code 4", err)
	}
}

func TestCursorResumeIDESessionSuggestsAttach(t *testing.T) {
	dir := streamtest.Checkout(t)
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, api := streamtest.NewIngest(t)
	r := streamtest.WritingCursor(t, dir, api, "exit 0\n")
	ideID := "55555555-5555-4555-8555-555555555555"
	streamtest.CursorTranscript(t, filepath.Join(os.Getenv("HOME"), ".cursor"), realDir, ideID, streamtest.CursorU1)
	err = Run(t.Context(), append(append([]string(nil), r.Args...), "--", "--resume", ideID), strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "entire stream attach cursor:"+ideID) {
		t.Fatalf("err = %v, want error pointing to entire stream attach cursor:%s", err, ideID)
	}
}
