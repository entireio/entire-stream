package streamcmd

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
)

const (
	cursorCmd   = "cursor"
	kindRecords = "records"
	listCmd     = "list"
)

// Cursor transcript lines (hand-written, in Cursor's shape: no IDs, no
// times, no tool results), two turns.
const (
	cursorU1  = `{"role":"user","message":{"content":[{"type":"text","text":"<user_query>\nlist the files\n</user_query>"}]}}`
	cursorA1  = `{"role":"assistant","message":{"content":[{"type":"text","text":"Listing them."},{"type":"tool_use","name":"Shell","input":{"command":"ls"}}]}}`
	cursorA2  = `{"role":"assistant","message":{"content":[{"type":"text","text":"There are two files."}]}}`
	cursorU2  = `{"role":"user","message":{"content":[{"type":"text","text":"<user_query>\nshow the first\n</user_query>"}]}}`
	cursorA3  = `{"role":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"path":"a.txt"}}]}}`
	cursorA4  = `{"role":"assistant","message":{"content":[{"type":"text","text":"It says hello."}]}}`
	cursorEnd = `{"type":"turn_ended","status":"success"}`
)

// cursorEnv clears Cursor's environment: the developer's own would move
// its folders (and CURSOR_DATA_DIR is refused).
func cursorEnv(t *testing.T) {
	t.Helper()
	for _, env := range []string{cursorDataDirEnv, cursorConfigDirEnv, xdgConfigHomeEnv} {
		t.Setenv(env, "")
	}
}

// writingCursor is `entire stream cursor` on dir against api (liveEnv), with
// a fake cursor-agent that records its arguments, takes its session ID from
// --new-session-id or --resume (or makes up SELF when it gets neither, or
// IGNORE_ID is set), makes the session's chat as Cursor does at launch
// (CHAT, with store.db and a meta.json of the folder it runs in), then runs
// body with T set to the session's transcript (in its folder TDIR, not made
// yet) and U1 ... A4, END set to Cursor transcript lines.
func writingCursor(t *testing.T, dir, api, body string) fakeRun {
	t.Helper()
	base := t.TempDir()
	r := fakeRun{home: filepath.Join(os.Getenv("HOME"), ".cursor"), argsFile: filepath.Join(base, "args")}
	fake := script(t, "cursor-agent", `printf '%s\n' "$@" > '`+r.argsFile+`'
SELF=55555555-5555-4555-8555-555555555555
ID=
prev=
for a in "$@"; do
	case "$prev" in --new-session-id|--resume) ID=$a;; esac
	case "$a" in --new-session-id=*) ID=${a#--new-session-id=};; --resume=*) ID=${a#--resume=};; esac
	prev=$a
done
{ [ -z "$ID" ] || [ -n "$IGNORE_ID" ]; } && ID=$SELF
P=$(pwd -P)
if command -v md5sum >/dev/null; then H=$(printf %s "$P" | md5sum | cut -c1-32); else H=$(printf %s "$P" | md5 -q); fi
CHAT="$HOME/.cursor/chats/$H/$ID"
mkdir -p "$CHAT"
: > "$CHAT/store.db"
printf '{"schemaVersion":1,"createdAtMs":1,"updatedAtMs":2,"hasConversation":true,"cwd":"%s"}' "$P" > "$CHAT/meta.json"
FOLDER=$(printf %s "$P" | sed 's/[^a-zA-Z0-9][^a-zA-Z0-9]*/-/g; s/^-//; s/-$//')
TDIR="$HOME/.cursor/projects/$FOLDER/agent-transcripts/$ID"
T="$TDIR/$ID.jsonl"
U1='`+cursorU1+`'
A1='`+cursorA1+`'
A2='`+cursorA2+`'
U2='`+cursorU2+`'
A3='`+cursorA3+`'
A4='`+cursorA4+`'
END='`+cursorEnd+`'
`+body)
	liveEnv(t, dir, fake, api, filepath.Join(base, "claude-home"))
	cursorEnv(t)
	t.Setenv("IGNORE_ID", "")
	r.args = []string{cursorCmd}
	return r
}

// cursorChat writes chat id, run in cwd, to Cursor's session list in home
// (~/.cursor), updated at updatedMs, with a transcript of lines.
func cursorChat(t *testing.T, home, cwd, id string, updatedMs int, lines ...string) string {
	t.Helper()
	sum := md5.Sum([]byte(cwd))
	chat := filepath.Join(home, "chats", hex.EncodeToString(sum[:]), id)
	if err := os.MkdirAll(chat, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chat, "store.db"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	meta := fmt.Sprintf(`{"schemaVersion":1,"createdAtMs":1,"updatedAtMs":%d,"hasConversation":true,"cwd":%q}`, updatedMs, cwd)
	if err := os.WriteFile(filepath.Join(chat, "meta.json"), []byte(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	folder := strings.Trim(regexp.MustCompile(`[^a-zA-Z0-9]+`).ReplaceAllString(cwd, "-"), "-")
	file := filepath.Join(home, "projects", folder, "agent-transcripts", id, id+".jsonl")
	appendTo(t, file, strings.Join(lines, "\n")+"\n")
	return file
}

// A new session: cursor-agent gets --new-session-id with a fresh UUIDv4,
// and its session, written after launch, is streamed and closed.
func TestCursorNewSessionStreams(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingCursor(t, dir, api, `mkdir -p "$TDIR"; printf '%s\n' "$U1" "$A1" "$A2" "$END" > "$T"`+"\n")
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", "hi"), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	args := r.agentArgs(t)
	if len(args) != 3 || args[0] != cursorNewSessionOption || args[2] != "hi" ||
		!regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(args[1]) {
		t.Fatalf("cursor-agent ran with %q, want --new-session-id <uuidv4> hi", args)
	}
	got := in.stored(args[1])
	if !slices.Equal(got, []string{kindOpen, kindRecords, kindRecords, kindRecords, kindClose}) {
		t.Fatalf("stored %v, want the session's three lines, opened and closed\n%s", got, term.String())
	}
	if !strings.Contains(statusLogs(t, dir), "session "+args[1]+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", statusLogs(t, dir))
	}
}

// A cursor-agent that ignores --new-session-id and names its session itself
// is not streamed: only the session entire stream launched is, and the
// summary says the other appeared.
func TestCursorThatIgnoresTheIDIsNotStreamed(t *testing.T) {
	dir := checkout(t)
	in, api := newIngest(t)
	r := writingCursor(t, dir, api, `mkdir -p "$TDIR"; printf '%s\n' "$U1" "$A1" > "$T"`+"\n")
	t.Setenv("IGNORE_ID", "1")
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	const self = "55555555-5555-4555-8555-555555555555"
	if got := in.stored(self); got != nil {
		t.Fatalf("stored %v for %s, a session entire stream did not launch\n%s", got, self, term.String())
	}
	if out := statusLogs(t, dir); !strings.Contains(out, "wrote no transcript") || !strings.Contains(out, "were not streamed") || !strings.Contains(out, self) {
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
	dir := checkout(t)
	mark := filepath.Join(t.TempDir(), "turn1-streamed")
	// session.open and turn 1's three messages.
	in, api := newEventIngest(t, mark, 4)
	r := writingCursor(t, dir, api, `mkdir -p "$TDIR"
printf '%s\n' "$U1" "$A1" "$A2" "$END" > "$T"
n=0; while [ ! -e '`+mark+`' ]; do n=$((n+1)); [ $n -gt 400 ] && { echo "turn 1 not streamed" >&2; exit 9; }; sleep 0.05; done
printf '%s\n' "$U1" "$A1" "$A2" "$U2" > "$T"
sleep 0.4
printf '%s\n' "$A3" "$A4" "$END" >> "$T"
cp "$T" '`+filepath.Join(filepath.Dir(mark), "final.jsonl")+`'
`)
	var term syncBuffer
	if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if len(in.streams) != 1 {
		t.Fatalf("%d streams (%v), want one: the rewrite must not start a new stream\n%s", len(in.streams), in.kinds, term.String())
	}
	var records []transcript.Record
	for key, kinds := range in.kinds {
		if kinds[0] != kindOpen || kinds[len(kinds)-1] != kindClose {
			t.Fatalf("stream %s: %v, want it opened and closed", key, kinds)
		}
		for i, kind := range kinds {
			if kind != kindRecords {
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
	if want := strings.Join([]string{cursorU1, cursorA1, cursorA2, cursorU2, cursorA3, cursorA4, cursorEnd}, "\n") + "\n"; string(final) != want {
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
	dir := checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	ranIn := filepath.Join(t.TempDir(), "pwd")
	in, api := newIngest(t)
	r := writingCursor(t, dir, api, `pwd -P > '`+ranIn+`'
printf '%s\n' "$U1" "$A1" "$A2" "$U2" > "$T"
`)
	cursorChat(t, r.home, sub, cursorID, 5, cursorU1, cursorA1, cursorA2, cursorEnd)
	var term syncBuffer
	if err := Run(t.Context(), append(r.args, "--", cursorResumeOption+"="+cursorID), strings.NewReader(""), &term, &term); err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got := r.agentArgs(t); !slices.Equal(got, []string{cursorResumeOption + "=" + cursorID}) {
		t.Errorf("cursor-agent ran with %q", got)
	}
	if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
		t.Errorf("cursor-agent ran in %q (%v), want %s", got, err, sub)
	}
	if got := in.stored(cursorID); !slices.Equal(got, []string{kindOpen, kindRecords, kindRecords, kindRecords, kindRecords, kindClose}) {
		t.Errorf("stored %v, want its four lines\n%s", got, term.String())
	}
	if !strings.Contains(statusLogs(t, dir), "resuming Cursor session "+cursorID+" in sub, where it ran") {
		t.Errorf("the launch folder is not reported:\n%s", statusLogs(t, dir))
	}
}

// --continue and the resume subcommand resume the newest session of the
// launch folder, by Cursor's rule, as --resume <id>.
func TestCursorContinueResumesTheNewest(t *testing.T) {
	for _, args := range [][]string{{cursorContinueOption}, {resumeName}} {
		t.Run(args[0], func(t *testing.T) {
			dir := checkout(t)
			repo, err := filepath.EvalSymlinks(dir)
			if err != nil {
				t.Fatal(err)
			}
			_, api := newIngest(t)
			r := writingCursor(t, dir, api, "")
			cursorChat(t, r.home, repo, cursorID, 9, cursorU1)
			cursorChat(t, r.home, repo, cursorNewID, 5, cursorU1)
			var term syncBuffer
			if err := Run(t.Context(), append(append(r.args, "--"), args...), strings.NewReader(""), &term, &term); err != nil {
				t.Fatalf("err = %v\n%s", err, term.String())
			}
			if got := r.agentArgs(t); !slices.Equal(got, []string{cursorResumeOption, cursorID}) {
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
		{name: "print", args: []string{"-p", "hi"}, want: cursorPrint},
		{name: "worktree", args: []string{"-w"}, want: cursorWorktree},
		{name: cursorPersist, args: []string{cursorPersist}, want: cursorSubcommand},
		{name: "unknown resume", args: []string{cursorResumeOption, cursorID}, want: "no such Cursor session"},
		{name: "continue with none", args: []string{cursorContinueOption}, want: "no Cursor session to continue"},
		{name: "data dir", env: "/elsewhere", want: cursorDataDirEnv},
		{name: "an existing new ID", args: []string{cursorNewSessionOption, cursorID}, chat: ".", want: "already a Cursor session"},
		{name: "resume where it ran, removed", args: []string{cursorResumeOption, cursorID}, chat: "gone", want: "gone, where it ran, no longer exists"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := checkout(t)
			r := writingCursor(t, dir, "http://127.0.0.1:1", "")
			if tt.chat != "" {
				repo, err := filepath.EvalSymlinks(dir)
				if err != nil {
					t.Fatal(err)
				}
				cursorChat(t, r.home, filepath.Join(repo, tt.chat), cursorID, 1, cursorU1)
			}
			if tt.env != "" {
				t.Setenv(cursorDataDirEnv, tt.env)
			}
			err := Run(t.Context(), append(append(r.args, "--"), tt.args...), strings.NewReader(""), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := r.agentArgs(t); got != nil {
				t.Errorf("cursor-agent ran with %q", got)
			}
		})
	}
}

// cursor-agent's exit code is the command's.
func TestCursorExitCode(t *testing.T) {
	dir := checkout(t)
	_, api := newIngest(t)
	r := writingCursor(t, dir, api, "exit 4\n")
	err := Run(t.Context(), r.args, strings.NewReader(""), io.Discard, io.Discard)
	var exit *ExitCodeError
	if !errors.As(err, &exit) || exit.Code != 4 || exit.Agent != cursorBinName {
		t.Fatalf("err = %v, want cursor-agent's exit code 4", err)
	}
}

// attach cursor:<id> streams the session until Ctrl-C, which leaves the
// stream open; list shows it as a cursor: reference beside the Claude
// sessions, newest first.
func TestAttachAndListCursor(t *testing.T) {
	e := newAttachEnv(t)
	cursorEnv(t)
	home := filepath.Join(os.Getenv("HOME"), ".cursor")
	sub := filepath.Join(e.repo, "sub")
	file := cursorChat(t, home, sub, cursorID, 5, cursorU1, cursorA1, cursorEnd)
	cursorChat(t, home, "/elsewhere", cursorNewID, 5, cursorU1)
	claudeFile := e.transcript(e.repo, attachedID)
	appendTo(t, claudeFile, transcriptLine(e.repo, attachedID, 1))
	old := mustStat(t, file).ModTime().Add(-3600e9)
	if err := os.Chtimes(claudeFile, old, old); err != nil {
		t.Fatal(err)
	}

	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{listCmd}, strings.NewReader(""), &out, &errout); err != nil {
		t.Fatalf("list: %v\n%s", err, errout.String())
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 || strings.Fields(lines[0])[0] != "cursor:"+cursorID || strings.Fields(lines[0])[1] != "sub" || strings.Fields(lines[1])[0] != "claude:"+attachedID {
		t.Fatalf("list printed\n%s\nwant cursor:%s in sub, then claude:%s\n%s", out.String(), cursorID, attachedID, errout.String())
	}

	stop := e.attach(t, "cursor:"+cursorID)
	waitFor(t, "the Cursor session's records", func() bool { return len(e.in.stored(cursorID)) == 3 })
	appendTo(t, file, cursorU2+"\n")
	waitFor(t, "the new line", func() bool { return len(e.in.stored(cursorID)) == 4 })
	stderr, err := stop()
	if err != nil {
		t.Fatalf("attach: %v\n%s", err, stderr)
	}
	if got := e.in.stored(cursorID); slices.Contains(got, kindClose) {
		t.Errorf("stored %v, want the stream left open", got)
	}
	if log := statusLogs(t, e.repo); !strings.Contains(log, "attached to Cursor session "+cursorID) {
		t.Errorf("attach does not say which session it attached:\n%s", log)
	}
	if _, err := os.Stat(filepath.Join(e.repo, "sub", ".entire")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("state written in the session's folder: %v", err)
	}
	if err := Run(t.Context(), e.args("attach", "cursor:"+cursorNewID), strings.NewReader(""), io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "not in this checkout") {
		t.Errorf("attach of another checkout's session: %v", err)
	}
}

func mustStat(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info
}
