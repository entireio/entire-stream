package claude

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Claude writes its transcript and exits: the session is streamed and
// closed on the server, its session.close acked.
func TestClaudeExitClosesTheSession(t *testing.T) {
	dir := streamtest.Checkout(t)
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.Stored(ids[0]); len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	if !regexp.MustCompile(`^streamed claude:` + ids[0] + `: [0-9]+ events delivered in [0-9]+s; the stream is closed\n$`).MatchString(term.String()) {
		t.Errorf("a run that went well printed %q, want its closing line only", term.String())
	}
	if !strings.Contains(streamtest.StatusLogs(t, dir), "session "+ids[0]+": closed") {
		t.Errorf("summary does not report the closed session:\n%s", streamtest.StatusLogs(t, dir))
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
		{name: "status logs", link: agentrun.LogsDir, want: refused},
		{name: "state directory", link: agentrun.StateDir, want: refused},
		{name: ".entire", link: ".entire", want: refused},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := streamtest.Checkout(t)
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
			fake := streamtest.Script(t, "claude", "touch '"+ran+"'\n")
			claudeEnv(t, dir, fake)
			err := Run(t.Context(), nil, strings.NewReader(""), io.Discard, io.Discard)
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
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub", ".claude")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
	t.Chdir(sub) // the checkout is the current folder's
	var term streamtest.SyncBuffer
	if err := Run(t.Context(), r.Args, strings.NewReader(""), &term, &term); err != nil {
		t.Fatal(err)
	}
	ids := in.IDs()
	if len(ids) != 1 {
		t.Fatalf("sessions %v, want one\n%s", ids, term.String())
	}
	if got := in.Stored(ids[0]); len(got) == 0 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
	store := filepath.Join(r.Home, "projects", regexp.MustCompile(`[^a-zA-Z0-9]`).ReplaceAllString(sub, "-"))
	if _, err := os.Stat(filepath.Join(store, ids[0]+".jsonl")); err != nil {
		t.Errorf("the transcript is not in the subfolder's store: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repo, agentrun.StreamsDir)); err != nil {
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
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir) // the checkout as git resolves it
	if err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(repo, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	ranIn := filepath.Join(t.TempDir(), "pwd")
	in, api := streamtest.NewIngest(t)
	r := streamtest.WritingClaude(t, dir, api, `pwd -P > '`+ranIn+`'
FOUND=$(find "$(dirname "$STORE")" -maxdepth 2 -name "$ID.jsonl" | head -n 1)
[ -n "$FOUND" ] && TRANSCRIPT=$FOUND
printf '%s\n' "$LINE" >> "$TRANSCRIPT"
`)
	line := strings.Replace(streamtest.ClaudeUserLine, `"cwd":"/repo"`, `"cwd":"`+sub+`"`, 1)
	previous := filepath.Join(r.Home, "projects", streamtest.ClaudeProjectDir(sub), givenID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(previous, []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
	var term streamtest.SyncBuffer
	err = Run(t.Context(), append(r.Args, "--", resumeOption, givenID, printArg, promptX), strings.NewReader(""), &term, &term)
	if err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got, err := os.ReadFile(ranIn); err != nil || strings.TrimSpace(string(got)) != sub {
		t.Errorf("claude ran in %q (%v), want %s where the session ran", got, err, sub)
	}
	if got := in.Stored(givenID); len(got) < 3 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session's two lines, opened and closed\n%s", got, term.String())
	}
	if out := streamtest.StatusLogs(t, dir); !strings.Contains(out, "in sub, where it ran") {
		t.Errorf("the launch folder is not reported:\n%s", out)
	}
}

// A --resume of a session whose transcript doesn't say where it ran (a
// first line over the read limit) still launches claude in the current
// folder and streams it, as it did before --resume looked the session up:
// agent.Locate can't place it, but claude resumes it.
func TestResumeOfAnUnreadableSessionLaunchesHere(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	in, api := streamtest.NewIngest(t)
	// Claude exits once the line is streamed: redacting 17 MiB under the
	// race detector takes longer than the final flush waits, and over a
	// minute on a loaded machine, so it waits up to four.
	streamed := filepath.Join(t.TempDir(), "streamed")
	r := streamtest.WritingClaude(t, dir, api, `for i in $(seq 4800); do [ -e '`+streamed+`' ] && break; sleep 0.05; done`+"\n")
	go func() {
		for len(in.Stored(givenID)) < 2 && t.Context().Err() == nil {
			time.Sleep(50 * time.Millisecond)
		}
		_ = os.WriteFile(streamed, nil, 0o600) //nolint:errcheck // claude then waits for its timeout
	}()
	previous := filepath.Join(r.Home, "projects", streamtest.ClaudeProjectDir(repo), givenID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	big := strings.Replace(streamtest.ClaudeUserLine, `"cwd":"/repo"`, `"cwd":"`+repo+`","pad":"`+strings.Repeat("x", 17<<20)+`"`, 1)
	if err := os.WriteFile(previous, []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	var term streamtest.SyncBuffer
	err = Run(t.Context(), append(r.Args, "--", resumeOption, givenID, printArg, promptX), strings.NewReader(""), &term, &term)
	if err != nil {
		t.Fatalf("err = %v\n%s", err, term.String())
	}
	if got := r.AgentArgs(t); !slices.Contains(got, givenID) {
		t.Fatalf("claude ran with %q, want --resume %s", got, givenID)
	}
	if got := in.Stored(givenID); len(got) < 2 || got[0] != streamtest.KindOpen || got[len(got)-1] != streamtest.KindClose {
		t.Fatalf("stored %v, want the session opened and closed\n%s", got, term.String())
	}
}

// A --resume of a session that ran outside the checkout is refused,
// before claude runs: it would be streamed to this
// checkout's repo.
func TestResumeOfAnotherCheckoutsSessionIsRefused(t *testing.T) {
	dir := streamtest.Checkout(t)
	r := streamtest.WritingClaude(t, dir, "http://127.0.0.1:1", "")
	previous := filepath.Join(r.Home, "projects", streamtest.ClaudeProjectDir("/elsewhere"), givenID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(previous, []byte(strings.Replace(streamtest.ClaudeUserLine, `"cwd":"/repo"`, `"cwd":"/elsewhere"`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	err := Run(t.Context(), append(r.Args, "--", resumeOption, givenID), strings.NewReader(""), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "not in this checkout") {
		t.Fatalf("err = %v, want the refusal", err)
	}
	if got := r.AgentArgs(t); got != nil {
		t.Errorf("claude ran with %q", got)
	}
}
