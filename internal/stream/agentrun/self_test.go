package agentrun_test

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// ownSessions lists s-own (this run's), s-mine (the caller's account's)
// and s-other (another's), all touching editedPath.
const ownSessions = `{"sessions":[` +
	`{"sessionId":"s-own","agent":"OpenCode","owner":{"login":"ann","identity":{"kind":"account","account_id":"01ACCOUNTANN"}},"touching":["src/a.go"],"firstPrompt":"fix it"},` +
	`{"sessionId":"s-mine","agent":"Codex","owner":{"login":"ann","identity":{"kind":"account","account_id":"01ACCOUNTANN"}},"touching":["src/a.go"],"self":true},` +
	`{"sessionId":"s-other","agent":"Claude Code","owner":{"login":"bob","identity":{"kind":"account","account_id":"01ACCOUNTBOB"}},"touching":["src/a.go"],"you":true}]}`

// ownID is the session of ownSessions this run streams.
const ownID = "s-own"

// claim holds session id in checkout dir's stream state as this process's
// run, as entire stream <agent> does, until the test ends.
func claim(t *testing.T, dir, id string) {
	t.Helper()
	c := livestream.NewClient(livestream.Config{StateDir: filepath.Join(dir, agentrun.StreamsDir), Holder: "entire stream opencode"})
	t.Cleanup(c.Close)
	if err := c.Claim(id); err != nil {
		t.Fatal(err)
	}
}

// jwtEntire puts first on PATH an entire whose token is a JWT for account
// sub.
func jwtEntire(t *testing.T, sub string) {
	t.Helper()
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + sub + `","handle":"ann"}`))
	fake := streamtest.Script(t, "entire", `echo 'eyJhbGciOiJFUzI1NiJ9.`+claims+`.c2ln'`+"\n")
	t.Setenv("PATH", filepath.Dir(fake)+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// marked is the sessions list --live --json printed with "self" and with
// "you".
func marked(t *testing.T, out string) (self, you []string) {
	t.Helper()
	var got struct {
		Sessions []map[string]any `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, s := range got.Sessions {
		id, ok := s["sessionId"].(string)
		if !ok {
			t.Fatalf("a session without an ID: %s", out)
		}
		for key, list := range map[string]*[]string{"self": &self, "you": &you} {
			switch v, ok := s[key]; {
			case !ok:
			case v != true:
				t.Fatalf("%q: %v printed: %s", key, v, out)
			default:
				*list = append(*list, id)
			}
		}
	}
	return self, you
}

// list --live marks the session the run in ENTIRE_STREAM_SELF streams
// "self" and the token's account's sessions "you", in --json (whatever keys
// of those names the server sent) and in the table, with --touching too.
func TestListLiveMarksSelfAndYou(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, api := newLiveList(t, ownSessions)
	writeFiles(t, dir, editedPath)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	jwtEntire(t, "01ACCOUNTANN")
	claim(t, repo, ownID)
	t.Setenv(agentrun.SelfEnv, livestream.RunID()+":"+repo)
	for _, args := range [][]string{{liveFlag, jsonFlag}, {liveFlag, jsonFlag, touchingFlag, editedPath}} {
		out, err := listLive(t, args...)
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if self, you := marked(t, out); !slices.Equal(self, []string{ownID}) || !slices.Equal(you, []string{ownID, "s-mine"}) {
			t.Fatalf("%q: self %q, you %q:\n%s", args, self, you, out)
		}
	}
	for _, args := range [][]string{{liveFlag}, {liveFlag, touchingFlag, editedPath}} {
		out, err := listLive(t, args...)
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
		if len(lines) != 4 ||
			!strings.Contains(lines[1], "ann (you)") || !strings.HasSuffix(lines[1], "(this session) fix it") ||
			!strings.Contains(lines[2], "ann (you)") || strings.Contains(lines[2], "(this session)") ||
			strings.Contains(lines[3], "(you)") || strings.Contains(lines[3], "(this session)") {
			t.Fatalf("%q printed:\n%s", args, out)
		}
	}
	// A token that isn't a JWT marks no session "you".
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	out, err := listLive(t, liveFlag, jsonFlag)
	if err != nil {
		t.Fatal(err)
	}
	if self, you := marked(t, out); !slices.Equal(self, []string{ownID}) || you != nil {
		t.Fatalf("self %q, you %q:\n%s", self, you, out)
	}
}

// A session a local run holds but another account owns is not "self": the
// server gives an ID to whoever opens it first, so a teammate may hold the
// ID a local run resumes, and the guide tells agents to leave self out.
// Without a known account, the local run's claim alone marks it.
func TestListLiveSelfNeedsTheCallersAccount(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, api := newLiveList(t, ownSessions)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	claim(t, repo, "s-other") // bob's on the server
	t.Setenv(agentrun.SelfEnv, livestream.RunID()+":"+repo)
	jwtEntire(t, "01ACCOUNTANN")
	out, err := listLive(t, liveFlag, jsonFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if self, _ := marked(t, out); self != nil {
		t.Fatalf("bob's session marked self: %q\n%s", self, out)
	}
	out, err = listLive(t, liveFlag)
	if err != nil || strings.Contains(out, "(this session)") {
		t.Fatalf("%v\n%s", err, out)
	}
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home")) // a token that isn't a JWT
	out, err = listLive(t, liveFlag, jsonFlag)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if self, _ := marked(t, out); !slices.Equal(self, []string{"s-other"}) {
		t.Fatalf("no account: self %q\n%s", self, out)
	}
}

// ENTIRE_STREAM_SELF is trusted only as far as it holds: another run, a
// value that is no run ID, or a checkout that is not one of the repository's
// worktrees marks nothing and fails nothing; a worktree of the repository
// (the agent moved to one) and a value without a checkout (this one's
// state) mark the session.
func TestListLiveSelfIsChecked(t *testing.T) {
	dir := streamtest.Checkout(t)
	repo, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, api := newLiveList(t, ownSessions)
	streamtest.LiveEnv(t, dir, "", api, filepath.Join(t.TempDir(), "claude-home"))
	run := livestream.RunID()
	claim(t, repo, ownID)

	// Another repository, its state naming the same run.
	other := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		if out, err := exec.CommandContext(t.Context(), "git", args...).CombinedOutput(); err != nil {
			t.Fatalf("git %q: %v\n%s", args, err, out)
		}
	}
	git("init", "-q", other)
	claim(t, other, "s-mine")
	// A worktree of this one.
	git("-C", repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x")
	worktree := filepath.Join(t.TempDir(), "wt")
	git("-C", repo, "worktree", "add", "-q", worktree)

	for _, c := range []struct {
		env, from string
		self      []string
	}{
		{run + ":" + repo, repo, []string{ownID}},
		{run, repo, []string{ownID}},
		{run + ":", repo, []string{ownID}},
		{run + ":" + repo, worktree, []string{ownID}},
		{run + ":" + other, repo, nil},
		{run + ":" + other, worktree, nil},
		{run + ":" + filepath.Join(repo, "missing"), repo, nil},
		{run + ":relative/path", repo, nil},
		{strings.Repeat("0", 32) + ":" + repo, repo, nil},
		{strings.ToUpper(run) + ":" + repo, repo, nil},
		{run[:31] + ":" + repo, repo, nil},
		{"../../etc/passwd", repo, nil},
		{"", repo, nil},
	} {
		t.Setenv(agentrun.SelfEnv, c.env)
		t.Chdir(c.from)
		out, err := listLive(t, liveFlag, jsonFlag)
		if err != nil {
			t.Fatalf("%q from %s: %v\n%s", c.env, c.from, err, out)
		}
		if self, _ := marked(t, out); !slices.Equal(self, c.self) {
			t.Errorf("%q from %s: self %q, want %q", c.env, c.from, self, c.self)
		}
	}
	// From the other repository, its own state marks its session.
	t.Setenv(agentrun.SelfEnv, run+":"+other)
	t.Chdir(other)
	out, err := listLive(t, liveFlag, jsonFlag)
	if err != nil {
		t.Fatal(err)
	}
	if self, _ := marked(t, out); !slices.Equal(self, []string{"s-mine"}) {
		t.Fatalf("from the other repository: self %q:\n%s", self, out)
	}
}
