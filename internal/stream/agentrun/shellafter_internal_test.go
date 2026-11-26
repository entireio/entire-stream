package agentrun

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// The caller's account, as shellEnv's entire's token names it, and the
// test's values.
const (
	myAccount  = "01MYACCOUNT"
	bobAccount = "BOB"
	aGo        = "a.go"
	bGo        = "b.go"
	bob        = "bob"
)

// listed is a live session the fake list route knows.
type listed struct {
	id, agent, account string
	edited             []string
}

// listRoute is entire-api's live-session list, as it answers touching; it
// records each request's paths.
type listRoute struct {
	mu       sync.Mutex
	sessions []listed
	asked    [][]string
}

func (r *listRoute) requests() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.asked)
}

// shellEnv is a git checkout (the current folder) with a.go and b.go, the
// list route with sessions, and an entire whose token names myAccount.
// Tests using it don't run in parallel.
func shellEnv(t *testing.T, sessions ...listed) (string, *listRoute) {
	t.Helper()
	dir := streamtest.Checkout(t)
	r := &listRoute{sessions: sessions}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions", func(w http.ResponseWriter, req *http.Request) {
		asked := req.URL.Query()["touching"]
		r.mu.Lock()
		r.asked = append(r.asked, asked)
		sessions := slices.Clone(r.sessions)
		r.mu.Unlock()
		items := []map[string]any{}
		for _, s := range sessions {
			var touching []string
			for _, p := range s.edited {
				if slices.Contains(asked, p) {
					touching = append(touching, p)
				}
			}
			if len(touching) == 0 && len(asked) > 0 {
				continue
			}
			items = append(items, map[string]any{"sessionId": s.id, "agent": s.agent, "touching": touching,
				"owner": map[string]any{"login": s.account, "identity": map[string]any{"account_id": s.account}}})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sessions": items}) //nolint:errcheck // the test fails on what it reads
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	streamtest.LiveEnv(t, dir, "", srv.URL, filepath.Join(t.TempDir(), "home"))
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + myAccount + `"}`))
	login := streamtest.Script(t, "entire", `echo 'eyJhbGciOiJFUzI1NiJ9.`+claims+`.c2ln'`+"\n")
	t.Setenv("PATH", filepath.Dir(login)+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(SelfEnv, "")
	for _, f := range []string{aGo, bGo} {
		write(t, dir, f, "package a\n")
	}
	return dir, r
}

func write(t *testing.T, dir, name, data string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

// shell runs a command c that runs change between the hooks, and is what
// ShellAfter told.
func shell(t *testing.T, o Options, c ShellCall, change func()) []EditOverlap {
	t.Helper()
	if err := ShellBefore(t.Context(), o, c); err != nil {
		t.Fatalf("before: %v", err)
	}
	change()
	told, err := ShellAfter(t.Context(), o, c)
	if err != nil {
		t.Fatalf("after: %v", err)
	}
	return told
}

// What a command changed is found against the working tree (a file
// edited, a new one): only the files changed are asked about, those
// another live session edited are told, each once per agent session, and
// the note is gone afterwards.
func TestShellAfterTellsWhatTheCommandChanged(t *testing.T) {
	dir, route := shellEnv(t, listed{bob, "Pi", bobAccount, []string{aGo, "new.go"}}, listed{"carol", "Pi", "CAROL", []string{bGo}})
	c := ShellCall{Agent: "x", SessionID: "me", Cwd: dir, CallID: "1"}
	told := shell(t, Options{}, c, func() { write(t, dir, aGo, "edited\n"); write(t, dir, "new.go", "new\n") })
	if got := ids(told); got != "a.go:bob;new.go:bob" {
		t.Errorf("told %q", got)
	}
	reqs := route.requests()
	if asked := reqs[len(reqs)-1]; !slices.Equal(asked, []string{aGo, "new.go"}) {
		t.Errorf("asked about %q, want only the changed files", asked)
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, EditChecksDir, shellCallsDir)); len(entries) != 0 { //nolint:errcheck // none: the test's point
		t.Errorf("%d notes left", len(entries))
	}
	c.CallID = "2"
	if told := shell(t, Options{}, c, func() { write(t, dir, aGo, "again\n") }); told != nil {
		t.Errorf("told twice: %q", ids(told))
	}
	c.SessionID = "me-2"
	c.CallID = "3"
	if told := shell(t, Options{}, c, func() { write(t, dir, aGo, "by another\n") }); ids(told) != "a.go:bob" {
		t.Errorf("another agent session: %q", ids(told))
	}
}

// A file the agent's edit already went ahead on, past a pause, isn't told
// again; after a refused pause (no call went through), the script's change
// of the file is told.
func TestShellAfterGoAheadAndRefusal(t *testing.T) {
	dir, _ := shellEnv(t, listed{bob, "Pi", bobAccount, []string{aGo, bGo}})
	edit := func(session, file string, pause bool) {
		t.Helper()
		if got, err := CheckEdit(t.Context(), Options{}, EditCheck{Agent: "x", SessionID: session, Cwd: dir, Paths: []string{filepath.Join(dir, file)}, Stage: EditPauseOnce}); err != nil || pause != (got != nil) {
			t.Fatalf("%s: paused %q (%v), want a pause %v", session, ids(got), err, pause)
		}
	}
	edit("through", aGo, true)  // paused
	edit("through", aGo, false) // went through
	c := ShellCall{Agent: "x", SessionID: "through", Cwd: dir, CallID: "1"}
	if told := shell(t, Options{}, c, func() { write(t, dir, aGo, "1\n"); write(t, dir, bGo, "1\n") }); ids(told) != "b.go:bob" {
		t.Errorf("after the go-ahead on a.go: %q, want b.go alone", ids(told))
	}
	edit("refused", aGo, true) // paused, and the agent ran a script instead
	c = ShellCall{Agent: "x", SessionID: "refused", Cwd: dir, CallID: "2"}
	if told := shell(t, Options{}, c, func() { write(t, dir, aGo, "2\n") }); ids(told) != "a.go:bob" {
		t.Errorf("after a refused pause: %q", ids(told))
	}
}

// The agent's own sessions aren't told of nor counted: its own, its
// family's (Options.Family) and its parents', under the caller's account;
// a teammate's family is told once, by its root.
func TestShellAfterLeavesOutItsOwn(t *testing.T) {
	dir, _ := shellEnv(t,
		listed{"me", "x", myAccount, []string{aGo}},
		listed{meSub, "x", myAccount, []string{aGo}},
		listed{"parent", "y", myAccount, []string{aGo}},
		listed{"me/sub2", "x", "MALLORY", []string{aGo}}, // another's, its ID like a subagent's
		listed{"bob/sub", "x", bobAccount, []string{aGo}},
		listed{bob, "x", bobAccount, []string{aGo}},
	)
	o := Options{Family: subagents}
	c := ShellCall{Agent: "x", SessionID: meSub, Cwd: dir, CallID: "1", Parents: []string{"parent"}}
	if told := shell(t, o, c, func() { write(t, dir, aGo, "1\n") }); ids(told) != "a.go:me/sub2,bob" {
		t.Errorf("told %q", ids(told))
	}
}

// ShellBefore notes the tree only when another live session is on the
// repository; the list is cached for liveListAge (in the live-session
// cache, liveCache.All) and shared by the
// checkout's agent sessions, each leaving out its own.
func TestShellBeforeLiveOthersCache(t *testing.T) {
	dir, route := shellEnv(t, listed{"me", "x", myAccount, nil}, listed{meSub, "x", myAccount, nil})
	notes := func() int {
		entries, _ := os.ReadDir(filepath.Join(dir, EditChecksDir, shellCallsDir)) //nolint:errcheck // none is zero
		return len(entries)
	}
	o := Options{Family: subagents}
	if err := ShellBefore(t.Context(), o, ShellCall{Agent: "x", SessionID: "me", Cwd: dir, CallID: "1"}); err != nil {
		t.Fatal(err)
	}
	if n := notes(); n != 0 {
		t.Errorf("noted with only its own family live: %d", n)
	}
	if err := ShellBefore(t.Context(), o, ShellCall{Agent: "x", SessionID: "other", Cwd: dir, CallID: "2"}); err != nil {
		t.Fatal(err)
	}
	if n := notes(); n != 1 {
		t.Errorf("another agent session found no one else from the cache: %d notes", n)
	}
	if n := len(route.requests()); n != 1 {
		t.Errorf("asked the server %d times, want once (cached)", n)
	}
	cachePath := filepath.Join(dir, LiveCacheDir, liveCacheName(""))
	data, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	var c liveCache
	if err := json.Unmarshal(data, &c); err != nil || c.All == nil {
		t.Fatalf("the cache %s: %v", data, err)
	}
	c.All.At = c.All.At.Add(-liveListAge - time.Second)
	if data, err = json.Marshal(c); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, LiveCacheDir), liveCacheName(""), string(data))
	if err := ShellBefore(t.Context(), o, ShellCall{Agent: "x", SessionID: "me", Cwd: dir, CallID: "3"}); err != nil {
		t.Fatal(err)
	}
	if n := len(route.requests()); n != 2 {
		t.Errorf("a stale cache was used: %d requests", n)
	}
	// A cache that doesn't read back is asked again.
	write(t, filepath.Join(dir, LiveCacheDir), liveCacheName(""), "{")
	if _, ok := readLiveList(dir, ""); ok {
		t.Error("a broken cache was read")
	}
}

// Bounds: no call ID, a relative or outside folder, no note or a broken
// one cost nothing (no request, nothing told); a command that changed
// nothing asks nothing.
func TestShellBounds(t *testing.T) {
	dir, route := shellEnv(t, listed{bob, "Pi", bobAccount, []string{aGo}})
	for i, c := range []ShellCall{
		{Agent: "x", SessionID: "s", Cwd: dir},
		{Agent: "x", SessionID: "s", Cwd: "rel", CallID: "1"},
		{Agent: "x", SessionID: "s", Cwd: t.TempDir(), CallID: "1"},
		{Agent: "x", SessionID: "s", Cwd: dir, CallID: "no-note"},
	} {
		if i < 3 {
			if err := ShellBefore(t.Context(), Options{}, c); err != nil {
				t.Errorf("%+v: before: %v", c, err)
			}
		}
		if told, err := ShellAfter(t.Context(), Options{}, c); told != nil || err != nil {
			t.Errorf("%+v: %q %v", c, ids(told), err)
		}
	}
	if n := len(route.requests()); n != 0 {
		t.Errorf("%d requests", n)
	}
	c := ShellCall{Agent: "x", SessionID: "s", Cwd: dir, CallID: "broken"}
	if err := ShellBefore(t.Context(), Options{}, c); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, EditChecksDir, shellCallsDir), callNote(c), "not json")
	if told, err := ShellAfter(t.Context(), Options{}, c); told != nil || err != nil {
		t.Errorf("a broken note: %q %v", ids(told), err)
	}
	c.CallID = "quiet"
	before := len(route.requests())
	if told := shell(t, Options{}, c, func() {}); told != nil {
		t.Errorf("nothing changed: %q", ids(told))
	}
	for _, asked := range route.requests()[before:] {
		if len(asked) > 0 {
			t.Errorf("asked about %q after a command that changed nothing", asked)
		}
	}
}

// A large working tree (40k changed files) is noted as its first
// maxNotedFiles paths in order, and only the range both notes cover is
// compared: a new file sorting first, which shifts the window, is the one
// change found, with no false "gone" file at the window's end; a change
// past the window is missed rather than mistaken.
func TestChangedFilesOverTheCap(t *testing.T) {
	t.Parallel()
	var paths []string
	for d := range 300 {
		for f := range 100 {
			paths = append(paths, fmt.Sprintf("d%d/f%d", d, f))
		}
	}
	for u := range 100 {
		for g := range 100 {
			paths = append(paths, fmt.Sprintf("build/u%d/g%d", u, g))
		}
	}
	sizes := map[string]int64{}
	stat := func(p string) (fileState, bool) { return fileState{Size: sizes[p] + 1, MTime: 1}, true }
	before := noteFiles(paths, stat)
	if len(before.Files) != maxNotedFiles || before.Limit == "" {
		t.Fatalf("noted %d files, limit %q", len(before.Files), before.Limit)
	}
	sizes["build/u1/g5"] = 9 // in the window
	sizes["d1/f1"] = 9       // past it: missed
	after := noteFiles(append(slices.Clone(paths), "a/new"), stat)
	start := time.Now()
	if got, want := changedFiles(before, after), []string{"a/new", "build/u1/g5"}; !slices.Equal(got, want) {
		t.Errorf("changed %q, want %q", got, want)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("took %v", d)
	}
	// Under the cap, a file gone from git status (changed back) counts.
	small := noteFiles([]string{"a", "b"}, stat)
	if got := changedFiles(small, noteFiles([]string{"a"}, stat)); !slices.Equal(got, []string{"b"}) {
		t.Errorf("changed back: %q", got)
	}
}

// Notes of commands whose after hook never ran are kept at most maxNotes.
func TestPruneNotesKeepsTheNewest(t *testing.T) {
	t.Parallel()
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for i := range maxNotes + 20 {
		name := fmt.Sprintf("n%03d", i)
		if err := dir.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		when := time.Now().Add(time.Duration(i-maxNotes-20) * time.Second)
		if err := dir.Chtimes(name, when, when); err != nil {
			t.Fatal(err)
		}
	}
	pruneNotes(dir)
	entries, err := os.ReadDir(dir.Name())
	if err != nil || len(entries) != maxNotes || entries[0].Name() != "n020" {
		t.Errorf("kept %d notes (first %v), want the newest %d", len(entries), entries[0].Name(), maxNotes)
	}
}
