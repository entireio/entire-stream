package agentrun

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// Values of the cache tests: the caller's account, a teammate's, a file
// and what ask names.
const (
	cacheAccount = "01CACHEACCOUNT"
	bobAcct      = "BOB"
	carolID      = "carol"
	carolAcct    = "CAROL"
	bobID        = "bob"
	aFile        = "a.go"
	bFile        = "b.go"
	bobOnA       = aFile + ":bob"
	aBobCarol    = bobOnA + ",carol"
)

// teammate is a live session the cache tests' route knows.
type teammate struct {
	id, account string
	edited      []string
}

// countingRoute is entire-api's live-session list, answering touching; it
// records each request's paths.
type countingRoute struct {
	mu       sync.Mutex
	sessions []teammate
	asked    [][]string
}

func (r *countingRoute) requests() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.asked)
}

func (r *countingRoute) add(s teammate) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions = append(r.sessions, s)
}

// cacheEnv is a git checkout (the current folder) with a.go and b.go, the
// route with sessions, an entire whose token names cacheAccount, and the
// refresh's start replaced: it counts the starts and keeps the last
// command. Tests using it don't run in parallel.
func cacheEnv(t *testing.T, sessions ...teammate) (string, *countingRoute, *refreshStarts) {
	t.Helper()
	dir := streamtest.Checkout(t)
	r := &countingRoute{sessions: sessions}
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
			items = append(items, map[string]any{"sessionId": s.id, "agent": "Pi", "touching": touching,
				"owner": map[string]any{"login": s.id, "identity": map[string]any{"account_id": s.account}}})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"sessions": items}) //nolint:errcheck // the test fails on what it reads
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	streamtest.LiveEnv(t, dir, "", srv.URL, filepath.Join(t.TempDir(), "home"))
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + cacheAccount + `"}`))
	login := streamtest.Script(t, "entire", `echo 'eyJhbGciOiJFUzI1NiJ9.`+claims+`.c2ln'`+"\n")
	t.Setenv("PATH", filepath.Dir(login)+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(SelfEnv, "")
	for _, f := range []string{aFile, bFile} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("package a\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	starts := &refreshStarts{}
	prev := LiveRefreshStart
	LiveRefreshStart = starts.start
	t.Cleanup(func() { LiveRefreshStart = prev })
	return dir, r, starts
}

// refreshStarts counts the refreshes started.
type refreshStarts struct {
	n    atomic.Int32
	mu   sync.Mutex
	last *exec.Cmd
}

func (s *refreshStarts) start(cmd *exec.Cmd) error {
	s.n.Add(1)
	s.mu.Lock()
	s.last = cmd
	s.mu.Unlock()
	return nil
}

// ask is CheckEdit asking (no pause memory in the way) about file in dir:
// the sessions named.
func ask(t *testing.T, dir, file string) string {
	t.Helper()
	got, err := CheckEdit(t.Context(), Options{}, EditCheck{Agent: "x", SessionID: "me", Cwd: dir, Paths: []string{filepath.Join(dir, file)}, Stage: EditAsk, CallID: "c"})
	if err != nil {
		t.Fatal(err)
	}
	return ids(got)
}

// ageLive makes every entry of dir's cache d older.
func ageLive(t *testing.T, dir string, d time.Duration) {
	t.Helper()
	path := filepath.Join(dir, LiveCacheDir, liveCacheName(""))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var c liveCache
	if err := json.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	for f, e := range c.Files {
		e.At = e.At.Add(-d)
		c.Files[f] = e
	}
	if data, err = json.Marshal(c); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// With no cache an edit is asked about at once and the answer cached;
// while it is fresh, the next edits of the file make no request.
func TestLiveCacheHitMakesNoRequest(t *testing.T) {
	dir, route, starts := cacheEnv(t, teammate{bobID, bobAcct, []string{aFile}})
	if got := ask(t, dir, aFile); got != bobOnA {
		t.Fatalf("first: %q", got)
	}
	if n := len(route.requests()); n != 1 {
		t.Fatalf("%d requests, want one", n)
	}
	for range 3 {
		if got := ask(t, dir, aFile); got != bobOnA {
			t.Errorf("from the cache: %q", got)
		}
	}
	if n := len(route.requests()); n != 1 || starts.n.Load() != 0 {
		t.Errorf("%d requests and %d refreshes with a fresh cache, want none more", n, starts.n.Load())
	}
	// Another file isn't in the cache: asked at once.
	if got := ask(t, dir, bFile); got != "" || len(route.requests()) != 2 {
		t.Errorf("another file: %q after %d requests", got, len(route.requests()))
	}
}

// A stale cache (past liveFresh, within liveUsable) answers the edit and
// starts one refresh, however many hooks run at once; another starts only
// once the marker is past refreshMarkAge. The refresh is check-edit
// --refresh-live with the checkout after its flags.
func TestLiveCacheStaleStartsOneRefresh(t *testing.T) {
	dir, route, starts := cacheEnv(t, teammate{bobID, bobAcct, []string{aFile}})
	ask(t, dir, aFile)
	ageLive(t, dir, liveFresh+5*time.Second)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if got := ask(t, dir, aFile); got != bobOnA {
				t.Errorf("from the stale cache: %q", got)
			}
		})
	}
	wg.Wait()
	if n := len(route.requests()); n != 1 || starts.n.Load() != 1 {
		t.Fatalf("%d requests and %d refreshes, want one each", n, starts.n.Load())
	}
	project, err := ResolveCheckout(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if args := starts.last.Args[1:]; !slices.Equal(args, []string{"check-edit", "--" + RefreshLiveFlag, project.Repo}) || starts.last.Dir != project.Repo {
		t.Errorf("started %q in %s", args, starts.last.Dir)
	}
	old := time.Now().Add(-refreshMarkAge - time.Second)
	if err := os.Chtimes(filepath.Join(dir, LiveCacheDir, liveMarkName("")), old, old); err != nil {
		t.Fatal(err)
	}
	ask(t, dir, aFile)
	if starts.n.Load() != 2 {
		t.Errorf("a dead refresh's marker kept the next one from starting")
	}
}

// Past liveUsable the cache isn't used: the edit is asked about at once,
// and sees a teammate who came since.
func TestLiveCacheTooOldAsksAtOnce(t *testing.T) {
	dir, route, starts := cacheEnv(t, teammate{bobID, bobAcct, []string{aFile}})
	ask(t, dir, aFile)
	route.add(teammate{carolID, carolAcct, []string{aFile}})
	ageLive(t, dir, liveUsable+time.Second)
	if got := ask(t, dir, aFile); got != aBobCarol {
		t.Errorf("past liveUsable: %q", got)
	}
	if n := len(route.requests()); n != 2 || starts.n.Load() != 0 {
		t.Errorf("%d requests and %d refreshes, want two and none", n, starts.n.Load())
	}
}

// A refresh asks about the files edits asked about and those git status
// lists, in one request, writes the answers and removes its marker; the
// next edit of either file makes no request.
func TestRefreshLive(t *testing.T) {
	dir, route, _ := cacheEnv(t, teammate{bobID, bobAcct, []string{aFile}})
	ask(t, dir, aFile)
	route.add(teammate{carolID, carolAcct, []string{aFile, bFile}})
	mark := filepath.Join(dir, LiveCacheDir, liveMarkName(""))
	if err := os.WriteFile(mark, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := RefreshLive(t.Context(), Options{}, dir); err != nil {
		t.Fatal(err)
	}
	reqs := route.requests()
	if len(reqs) != 2 || !slices.Equal(reqs[1], []string{aFile, bFile}) {
		t.Errorf("asked %q", reqs)
	}
	if _, err := os.Lstat(mark); !os.IsNotExist(err) {
		t.Errorf("the marker is left: %v", err)
	}
	if a, b := ask(t, dir, aFile), ask(t, dir, bFile); a != aBobCarol || b != "b.go:carol" || len(route.requests()) != 2 {
		t.Errorf("after the refresh: %q, %q, %d requests", a, b, len(route.requests()))
	}
}

// A cache folder that can't be written starts no refresh (one at every
// edit otherwise) and the edit is still checked from the cache.
func TestLiveRefreshNotStartedWithoutItsMarker(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a folder this user can't write")
	}
	dir, _, starts := cacheEnv(t, teammate{bobID, bobAcct, []string{aFile}})
	ask(t, dir, aFile)
	ageLive(t, dir, liveFresh+5*time.Second)
	live := filepath.Join(dir, LiveCacheDir)
	if err := os.Chmod(live, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(live, 0o700) }) //nolint:errcheck // the temp folder's removal
	if got := ask(t, dir, aFile); got != bobOnA || starts.n.Load() != 0 {
		t.Errorf("%q, %d refreshes started", got, starts.n.Load())
	}
}
