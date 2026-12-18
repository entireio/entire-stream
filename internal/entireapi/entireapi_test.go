package entireapi_test

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
)

const (
	testToken    = "eyJhbGciOiJIUzI1NiJ9.c2VjcmV0LXRva2Vu.c2lnbmF0dXJl"
	testRepoID   = "01M5CMNQ3J4T730J7VG190KSD0"
	testRepoPath = "/gh/acme/web"
	viewOut      = "view.out"
	localAPI     = "http://localhost:8082"
	viewJSON     = `{"repo":"` + testRepoPath + `","repoId":"` + testRepoID + `","apiUrl":"` + localAPI + `/"}`
)

// fakeEntire is a fake entire binary whose replies are files in dir: for each
// command name (token, view) <name>.out is printed to stdout, <name>.err to
// stderr, and <name>.code is the exit status. Every run appends
// "<cwd>|<args>" to calls.
type fakeEntire struct {
	t   *testing.T
	dir string
	bin string
}

func newFakeEntire(t *testing.T) *fakeEntire {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake entire is a shell script")
	}
	dir := t.TempDir()
	script := `#!/bin/sh
d='` + dir + `'
printf '%s|%s\n' "$(pwd -P)" "$*" >> "$d/calls"
case "$*" in
  *"auth token"*) n=token ;;
  *"repo view --json"*) n=view ;;
  version|*" version") n=version ;;
  *) echo "unexpected args: $*" >&2; exit 64 ;;
esac
[ -f "$d/$n.sleep" ] && sleep "$(cat "$d/$n.sleep")"
[ -f "$d/$n.out" ] && cat "$d/$n.out"
[ -f "$d/$n.err" ] && cat "$d/$n.err" >&2
[ -f "$d/$n.code" ] && exit "$(cat "$d/$n.code")"
exit 0
`
	f := &fakeEntire{t: t, dir: dir, bin: filepath.Join(dir, "entire")}
	if err := os.WriteFile(f.bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	f.set("token.out", testToken+"\n")
	f.set(viewOut, viewJSON+"\n")
	return f
}

func (f *fakeEntire) set(name, content string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(content), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

// calls returns each run as "<cwd>|<args>".
func (f *fakeEntire) calls() []string {
	f.t.Helper()
	b, err := os.ReadFile(filepath.Join(f.dir, "calls"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
}

func (f *fakeEntire) countCalls(args string) int {
	n := 0
	for _, c := range f.calls() {
		if strings.HasSuffix(c, "|"+args) {
			n++
		}
	}
	return n
}

func realDir(t *testing.T) string {
	t.Helper()
	d, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestTokenAndTargetAreCachedUntilRefreshed(t *testing.T) {
	f := newFakeEntire(t)
	repo := realDir(t)
	r := entireapi.New(f.bin, "", repo)
	ctx := t.Context()

	for range 3 {
		tok, err := r.Token(ctx)
		if err != nil || tok != testToken {
			t.Fatalf("Token = %q, %v; want the fake's token", tok, err)
		}
		apiURL, repoID, err := r.Target(ctx)
		if err != nil || apiURL != localAPI || repoID != testRepoID {
			t.Fatalf("Target = %q, %q, %v", apiURL, repoID, err)
		}
		if repoPath, err := r.Repo(ctx); err != nil || repoPath != testRepoPath {
			t.Fatalf("Repo = %q, %v; want repo view's repo", repoPath, err)
		}
	}
	if got := f.calls(); len(got) != 2 {
		t.Fatalf("entire ran %d times, want once per command: %q", len(got), got)
	}

	f.set("token.out", "second-token\n")
	f.set(viewOut, `{"repoId":"01NEWREPO","apiUrl":"https://aws-us-east-2.api.entire.io"}`)
	if tok, err := r.Token(ctx); err != nil || tok != testToken {
		t.Fatalf("Token before refresh = %q, %v; want the cached one", tok, err)
	}
	if err := r.RefreshToken(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.RefreshTarget(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if tok, err := r.Token(ctx); err != nil || tok != "second-token" {
			t.Fatalf("Token after refresh = %q, %v", tok, err)
		}
		apiURL, repoID, err := r.Target(ctx)
		if err != nil || apiURL != "https://aws-us-east-2.api.entire.io" || repoID != "01NEWREPO" {
			t.Fatalf("Target after refresh = %q, %q, %v", apiURL, repoID, err)
		}
		if repoPath, err := r.Repo(ctx); err != nil || repoPath != "" {
			t.Fatalf("Repo after refresh = %q, %v; want none, as repo view gave none", repoPath, err)
		}
	}
	if n, m := f.countCalls("auth token"), f.countCalls("repo view --json"); n != 2 || m != 2 {
		t.Fatalf("auth token ran %d times, repo view %d; want 2 each", n, m)
	}
}

func TestContextAndRepoDirArePassed(t *testing.T) {
	f := newFakeEntire(t)
	repo := realDir(t)
	r := entireapi.New(f.bin, "localhost:8180", repo)
	if _, err := r.Token(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Target(t.Context()); err != nil {
		t.Fatal(err)
	}
	calls := f.calls()
	if len(calls) != 2 {
		t.Fatalf("calls = %q", calls)
	}
	if !strings.HasSuffix(calls[0], "|--context localhost:8180 auth token") {
		t.Errorf("token call = %q", calls[0])
	}
	if calls[1] != repo+"|--context localhost:8180 repo view --json" {
		t.Errorf("target call = %q, want it run in %s", calls[1], repo)
	}
}

func TestAPIOverrideReplacesOnlyTheURL(t *testing.T) {
	f := newFakeEntire(t)
	r := entireapi.New(f.bin, "", realDir(t), entireapi.WithAPIURL("http://127.0.0.1:9999/"))
	apiURL, repoID, err := r.Target(t.Context())
	if err != nil || apiURL != "http://127.0.0.1:9999" || repoID != testRepoID {
		t.Fatalf("Target = %q, %q, %v", apiURL, repoID, err)
	}
}

// TestPlainHTTPOnlyToLoopback checks that the token can only go in clear text
// to this machine, whether the URL is the override or what repo view reports.
func TestPlainHTTPOnlyToLoopback(t *testing.T) {
	const plain = "uses plain http: only https, or http to localhost, 127.0.0.1 or ::1, is allowed"
	const notHTTP = "is not an http(s) URL"
	tests := []struct {
		url  string
		want string // "" when allowed, else part of the error
	}{
		{localAPI, ""},
		{"http://127.0.0.1:1", ""},
		{"http://[::1]:9", ""},
		{"https://api.example.com", ""},
		{"HTTP://localhost:8082", ""},
		{"http://api.example.com", plain},
		{"http://10.0.0.5", plain},
		{"http://localhost.evil.com", plain},
		{"http://localhost@evil.com", plain},
		{"http://127.0.0.2", plain},
		{"http://LOCALHOST:8082", plain},
		{"http://:8082", notHTTP},
		{"ftp://x", notHTTP},
		{"https:///v0", notHTTP},
		{"https://:443", notHTTP},
		{"localhost:8082", notHTTP},
	}
	sources := map[string]func(f *fakeEntire, apiURL string) *entireapi.Resolver{
		"override with repo ID": func(f *fakeEntire, apiURL string) *entireapi.Resolver {
			return entireapi.New(f.bin, "", realDir(t), entireapi.WithAPIURL(apiURL), entireapi.WithRepoID(testRepoID))
		},
		"override": func(f *fakeEntire, apiURL string) *entireapi.Resolver {
			return entireapi.New(f.bin, "", realDir(t), entireapi.WithAPIURL(apiURL))
		},
		"repo view": func(f *fakeEntire, apiURL string) *entireapi.Resolver {
			f.set(viewOut, `{"repoId":"`+testRepoID+`","apiUrl":"`+apiURL+`"}`)
			return entireapi.New(f.bin, "", realDir(t))
		},
	}
	for name, resolver := range sources {
		for _, tt := range tests {
			t.Run(name+"/"+tt.url, func(t *testing.T) {
				r := resolver(newFakeEntire(t), tt.url)
				apiURL, _, err := r.Target(t.Context())
				switch {
				case tt.want == "" && err != nil:
					t.Fatalf("Target = %v, want %q allowed", err, tt.url)
				case tt.want == "" && apiURL != tt.url:
					t.Fatalf("Target = %q, want %q", apiURL, tt.url)
				case tt.want != "" && (!errors.Is(err, entireapi.ErrAPIURLRefused) || !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), `"`+tt.url+`"`)):
					t.Fatalf("Target = %q, %v; want ErrAPIURLRefused naming %q with %q", apiURL, err, tt.url, tt.want)
				}
			})
		}
	}
}

func TestOverridesSkipRepoView(t *testing.T) {
	f := newFakeEntire(t)
	r := entireapi.New(f.bin, "", realDir(t),
		entireapi.WithAPIURL(localAPI), entireapi.WithRepoID("01ARZ3NDEKTSV4RRFFQ69G5FAV"))
	for range 2 {
		apiURL, repoID, err := r.Target(t.Context())
		if err != nil || apiURL != localAPI || repoID != "01ARZ3NDEKTSV4RRFFQ69G5FAV" {
			t.Fatalf("Target = %q, %q, %v", apiURL, repoID, err)
		}
		if repoPath, err := r.Repo(t.Context()); err != nil || repoPath != "" {
			t.Fatalf("Repo = %q, %v; want none without repo view", repoPath, err)
		}
		if err := r.RefreshTarget(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if calls := f.calls(); len(calls) != 0 {
		t.Fatalf("entire ran with both overrides set: %q", calls)
	}
}

func TestRepoIDOverrideStillAsksForTheURL(t *testing.T) {
	f := newFakeEntire(t)
	f.set(viewOut, `{"apiUrl":"https://aws-us-east-2.api.entire.io"}`)
	r := entireapi.New(f.bin, "", realDir(t), entireapi.WithRepoID("01ARZ3NDEKTSV4RRFFQ69G5FAV"))
	apiURL, repoID, err := r.Target(t.Context())
	if err != nil || apiURL != "https://aws-us-east-2.api.entire.io" || repoID != "01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("Target = %q, %q, %v", apiURL, repoID, err)
	}
	if n := f.countCalls("repo view --json"); n != 1 {
		t.Fatalf("repo view ran %d times, want 1", n)
	}
}

// A repo ID override naming another repo than the checkout's drops repo
// view's path, so no web page of the checkout's repo is linked; one naming
// the same repo keeps it.
func TestRepoIDOverrideOfAnotherRepoHasNoPath(t *testing.T) {
	f := newFakeEntire(t)
	f.set(viewOut, `{"apiUrl":"https://aws-us-east-2.api.entire.io","repoId":"01ARZ3NDEKTSV4RRFFQ69G5FAV","repo":"/gh/acme/web"}`)
	other := entireapi.New(f.bin, "", realDir(t), entireapi.WithRepoID("01BX5ZZKBKACTAV9WEVGEMMVRZ"))
	if repoPath, err := other.Repo(t.Context()); err != nil || repoPath != "" {
		t.Fatalf("Repo with another repo's ID = %q, %v; want none", repoPath, err)
	}
	same := entireapi.New(f.bin, "", realDir(t), entireapi.WithRepoID("01ARZ3NDEKTSV4RRFFQ69G5FAV"))
	if repoPath, err := same.Repo(t.Context()); err != nil || repoPath != testRepoPath {
		t.Fatalf("Repo with the checkout's own ID = %q, %v; want repo view's", repoPath, err)
	}
	lower := entireapi.New(f.bin, "", realDir(t), entireapi.WithRepoID("01arz3ndektsv4rrffq69g5fav"))
	if repoPath, err := lower.Repo(t.Context()); err != nil || repoPath != testRepoPath {
		t.Fatalf("Repo with lowercase checkout ID = %q, %v; want repo view's", repoPath, err)
	}
}

func TestRepoIDOverrideMustBeAULID(t *testing.T) {
	f := newFakeEntire(t)
	for _, id := range []string{"dev/entire-api", "01ARZ3NDEKTSV4RRFFQ69G5FA", "01ARZ3NDEKTSV4RRFFQ69G5FAI", "81ARZ3NDEKTSV4RRFFQ69G5FAV"} {
		r := entireapi.New(f.bin, "", realDir(t), entireapi.WithAPIURL(localAPI), entireapi.WithRepoID(id))
		if _, _, err := r.Target(t.Context()); err == nil || !strings.Contains(err.Error(), "not a ULID") {
			t.Errorf("Target with repo ID %q = %v, want a ULID error", id, err)
		}
	}
}

func TestErrors(t *testing.T) {
	tests := []struct {
		name    string
		files   map[string]string
		call    func(*entireapi.Resolver) error
		want    error // nil: neither sentinel
		wantMsg string
		ctxName string // the login context; "" for the active one
	}{
		{
			// The error says how to log in to the context that was used.
			name:    "not logged in",
			files:   map[string]string{"token.out": "", "token.err": "Not logged in. Run 'entire login' to authenticate.\n", "token.code": "1"},
			ctxName: "localhost:8180",
			call:    tokenErr, want: entireapi.ErrNotLoggedIn, wantMsg: "--context localhost:8180 login', then start again",
		},
		{
			// A context that isn't saved (a typo in --context or
			// ENTIRE_CONTEXT) is final, as a missing login is: the CLI's
			// own words name the saved ones and how to list them.
			name:    "unknown context",
			files:   map[string]string{"token.out": "", "token.err": "--context selected login context \"nope\", which is not saved.\nSaved contexts: one, two\nRun `entire auth contexts` to list them.\n", "token.code": "1"},
			ctxName: "nope",
			call:    tokenErr, want: entireapi.ErrUnknownContext, wantMsg: "Saved contexts: one, two",
		},
		{
			name: "token command fails otherwise",
			// The token on stdout of a failed run must not reach the error.
			files: map[string]string{"token.err": "refresh login: connection refused\n", "token.code": "1"},
			call:  tokenErr, wantMsg: "auth token: exit status 1: refresh login: connection refused",
		},
		{
			name:  "empty token",
			files: map[string]string{"token.out": "\n"},
			call:  tokenErr, wantMsg: "printed no single token",
		},
		{
			name:  "repo without coordinates",
			files: map[string]string{viewOut: `{"repo":"/gh/acme/web"}`},
			call:  targetErr, want: entireapi.ErrRepoNotOnboarded, wantMsg: "gave no repoId/apiUrl",
		},
		{
			name:  "repo unknown to the login",
			files: map[string]string{viewOut: "", "view.err": `no repo matching "acme/web" visible from your login` + "\n", "view.code": "1"},
			call:  targetErr, want: entireapi.ErrRepoNotOnboarded, wantMsg: "no repo matching \"acme/web\" visible from your login); only a GitHub origin remote resolves; onboard it with 'entire repo mirror add",
		},
		{
			// A checkout with no origin remote never resolves: it fails at
			// once instead of retrying while the agent runs.
			name:  "repo without an origin remote",
			files: map[string]string{viewOut: "", "view.err": `remote "origin" not found; pass /gh/<owner>/<repo> or /et/<project>/<repo> explicitly` + "\n", "view.code": "1"},
			call:  targetErr, want: entireapi.ErrRepoNotOnboarded, wantMsg: `remote "origin" not found; pass /gh/<owner>/<repo> or /et/<project>/<repo> explicitly); only a GitHub origin remote resolves`,
		},
		{
			name:  "repo view fails otherwise",
			files: map[string]string{viewOut: "", "view.err": "not in a git repository\n", "view.code": "1"},
			call:  targetErr, wantMsg: "repo view --json: exit status 1: not in a git repository",
		},
		{
			name:  "repo view prints garbage",
			files: map[string]string{viewOut: "Repo: acme/web\n"},
			call:  targetErr, wantMsg: "decode",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeEntire(t)
			for name, content := range tt.files {
				f.set(name, content)
			}
			err := tt.call(entireapi.New(f.bin, tt.ctxName, realDir(t)))
			if err == nil {
				t.Fatal("no error")
			}
			for _, sentinel := range []error{entireapi.ErrNotLoggedIn, entireapi.ErrUnknownContext, entireapi.ErrRepoNotOnboarded} {
				want := tt.want != nil && errors.Is(tt.want, sentinel)
				if got := errors.Is(err, sentinel); got != want {
					t.Errorf("errors.Is(%v, %v) = %v, want %v", err, sentinel, got, want)
				}
			}
			if !strings.Contains(err.Error(), tt.wantMsg) {
				t.Errorf("error %q does not contain %q", err, tt.wantMsg)
			}
			if strings.Contains(err.Error(), testToken) {
				t.Errorf("error leaks the token: %q", err)
			}
		})
	}
}

func tokenErr(r *entireapi.Resolver) error {
	_, err := r.Token(context.Background())
	return err
}

func targetErr(r *entireapi.Resolver) error {
	_, _, err := r.Target(context.Background())
	return err
}

func TestTimeout(t *testing.T) {
	f := newFakeEntire(t)
	f.set("token.sleep", "5")
	r := entireapi.New(f.bin, "", realDir(t))
	entireapi.SetTimeout(r, 100*time.Millisecond)
	start := time.Now()
	_, err := r.Token(t.Context())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Token = %v, want a deadline error", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("Token took %v after a 100ms timeout", d)
	}
}

func TestConcurrentCallsShareOneRun(t *testing.T) {
	f := newFakeEntire(t)
	f.set("token.sleep", "0.2")
	f.set("view.sleep", "0.2")
	r := entireapi.New(f.bin, "", realDir(t))
	ctx := t.Context()

	run := func() {
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if tok, err := r.Token(ctx); err != nil || tok == "" {
					t.Errorf("Token = %q, %v", tok, err)
				}
				if _, _, err := r.Target(ctx); err != nil {
					t.Errorf("Target: %v", err)
				}
			})
		}
		wg.Wait()
	}
	run()
	if err := r.RefreshToken(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.RefreshTarget(ctx); err != nil {
		t.Fatal(err)
	}
	run()
	if n, m := f.countCalls("auth token"), f.countCalls("repo view --json"); n != 2 || m != 2 {
		t.Fatalf("auth token ran %d times, repo view %d; want once each per refresh", n, m)
	}
}

// TestRealEntire checks the resolver against the installed entire and a real
// login. It runs only when ENTIRE_STREAM_REAL_REPO names a checkout;
// ENTIRE_STREAM_REAL_CONTEXT picks the login context, and
// ENTIRE_STREAM_REAL_API / ENTIRE_STREAM_REAL_REPO_ID set the overrides. With a
// target it GETs the repo's stream sessions to check the token is accepted.
func TestRealEntire(t *testing.T) {
	repo := os.Getenv("ENTIRE_STREAM_REAL_REPO")
	if repo == "" {
		t.Skip("set ENTIRE_STREAM_REAL_REPO to a checkout to run against the real entire")
	}
	r := entireapi.New("entire", os.Getenv("ENTIRE_STREAM_REAL_CONTEXT"), repo,
		entireapi.WithAPIURL(os.Getenv("ENTIRE_STREAM_REAL_API")),
		entireapi.WithRepoID(os.Getenv("ENTIRE_STREAM_REAL_REPO_ID")))
	tok, err := r.Token(t.Context())
	t.Logf("token: %d bytes, err %v", len(tok), err)
	apiURL, repoID, err := r.Target(t.Context())
	t.Logf("target: apiUrl %q repoId %q, err %v", apiURL, repoID, err)
	if tok == "" || err != nil {
		return
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, apiURL+"/api/v0/repos/"+repoID+"/stream/sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET stream sessions: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512)) //nolint:errcheck // only logged
	t.Logf("GET %s: %s %s", req.URL, resp.Status, body)
}

func TestCLIVersionReadsEntireVersion(t *testing.T) {
	t.Parallel()
	f := newFakeEntire(t)
	f.set("version.out", "Entire CLI 0.11.6-nightly.202610180623.a334cb698\nGo version: go1.27.1\nOS/Arch: darwin/arm64\n")
	r := entireapi.New(f.bin, "localhost:8180", t.TempDir())
	got, err := r.CLIVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got != "0.11.6-nightly.202610180623.a334cb698" {
		t.Fatalf("CLIVersion = %q", got)
	}
	if calls := f.calls(); len(calls) != 1 || !strings.HasSuffix(calls[0], "|--context localhost:8180 version") {
		t.Fatalf("calls = %q, want one `--context localhost:8180 version`", calls)
	}
}

func TestCLIVersionRefusesUnexpectedOutput(t *testing.T) {
	t.Parallel()
	for _, out := range []string{"", "something else\n", "Entire CLI \n"} {
		f := newFakeEntire(t)
		f.set("version.out", out)
		if v, err := entireapi.New(f.bin, "", t.TempDir()).CLIVersion(t.Context()); err == nil {
			t.Errorf("output %q: CLIVersion = %q, want an error", out, v)
		}
	}
}

// AccountID is the token's "sub", read from the token Token caches (no
// second `entire auth token`); a token that isn't a JWT with a plain sub
// names no account, and Token's error is AccountID's.
func TestAccountIDIsTheTokensSub(t *testing.T) {
	t.Parallel()
	jwt := func(claims string) string {
		return "eyJhbGciOiJFUzI1NiJ9." + base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".c2ln"
	}
	f := newFakeEntire(t)
	f.set("token.out", jwt(`{"sub":"01KSPWEZWS89N7M7Y97XMXP6JV","handle":"ann"}`)+"\n")
	r := entireapi.New(f.bin, "", t.TempDir())
	if _, err := r.Token(t.Context()); err != nil {
		t.Fatal(err)
	}
	if id, ok, err := r.AccountID(t.Context()); err != nil || !ok || id != "01KSPWEZWS89N7M7Y97XMXP6JV" {
		t.Fatalf("AccountID = %q, %v, %v", id, ok, err)
	}
	if n := f.countCalls("auth token"); n != 1 {
		t.Fatalf("auth token ran %d times", n)
	}
	for _, token := range []string{testToken, "opaque", jwt(`{"sub":""}`), jwt(`{"sub":1}`), jwt(`{"sub":"a b"}`), jwt(`{"sub":"` + strings.Repeat("a", 129) + `"}`), "a.!!.c"} {
		f := newFakeEntire(t)
		f.set("token.out", token+"\n")
		if id, ok, err := entireapi.New(f.bin, "", t.TempDir()).AccountID(t.Context()); err != nil || ok || id != "" {
			t.Errorf("token %q: AccountID = %q, %v, %v", token, id, ok, err)
		}
	}
	// An automation's sub carries a prefix the live list's owners don't.
	f = newFakeEntire(t)
	f.set("token.out", jwt(`{"sub":"automation:aut_01J0000000000000000000079"}`)+"\n")
	if id, ok, err := entireapi.New(f.bin, "", t.TempDir()).AccountID(t.Context()); err != nil || !ok || id != "aut_01J0000000000000000000079" {
		t.Errorf("automation: AccountID = %q, %v, %v", id, ok, err)
	}
	f = newFakeEntire(t)
	f.set("token.out", jwt(`{"sub":"automation:"}`)+"\n")
	if id, ok, err := entireapi.New(f.bin, "", t.TempDir()).AccountID(t.Context()); err != nil || ok || id != "" {
		t.Errorf("a bare prefix: AccountID = %q, %v, %v", id, ok, err)
	}
	f = newFakeEntire(t)
	f.set("token.err", "not logged in\n")
	f.set("token.code", "1")
	if _, _, err := entireapi.New(f.bin, "", t.TempDir()).AccountID(t.Context()); !errors.Is(err, entireapi.ErrNotLoggedIn) {
		t.Fatalf("AccountID without a login: %v", err)
	}
}
