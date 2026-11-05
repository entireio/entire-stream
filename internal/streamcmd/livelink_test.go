package streamcmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The live link is the session's page in the web app the entire CLI links
// to for the API's site, or ENTIRE_WEB_BASE_URL's; anything else keeps the
// API's viewer stream.
func TestLiveLink(t *testing.T) {
	t.Parallel()
	const (
		id   = "8a4f2c1e-0b7d-4e59-9c3a-2f6d1e8b7a90"
		cell = "https://aws-us-east-2.api.entire.io"
		repo = "/gh/entireio/entire-stream"
	)
	for _, tt := range []struct {
		name, id string
		where    linkTarget
		want     string
	}{
		{"production cell", id, linkTarget{apiURL: cell, repoID: testRepoID, repo: repo},
			"https://entire.com/gh/entireio/entire-stream/live/" + id},
		{"staging", id, linkTarget{apiURL: "https://eu-staging.api.entire.io", repoID: testRepoID, repo: repo},
			"https://entire.com/gh/entireio/entire-stream/live/" + id},
		{"partial.to", id, linkTarget{apiURL: "https://api.partial.to", repoID: testRepoID, repo: repo},
			"https://partial.to/gh/entireio/entire-stream/live/" + id},
		{"subagent keeps its colons", id + ":agent:a1b2", linkTarget{apiURL: cell, repoID: testRepoID, repo: repo},
			"https://entire.com/gh/entireio/entire-stream/live/" + id + ":agent:a1b2"},
		{"web override", id, linkTarget{apiURL: "http://localhost:8082", repoID: testRepoID, repo: repo, web: "http://localhost:5173/"},
			"http://localhost:5173/gh/entireio/entire-stream/live/" + id},
		{"path characters escaped", "a/b?c", linkTarget{apiURL: cell, repoID: testRepoID, repo: "/gh/acme/we b"},
			"https://entire.com/gh/acme/we%20b/live/a%2Fb%3Fc"},
		{"local API without override", id, linkTarget{apiURL: "http://localhost:8082", repoID: testRepoID, repo: repo},
			"http://localhost:8082/api/v0/repos/" + testRepoID + "/stream/sessions/" + id + "/events"},
		{"no repo path", id, linkTarget{apiURL: cell, repoID: testRepoID},
			cell + "/api/v0/repos/" + testRepoID + "/stream/sessions/" + id + "/events"},
		{"repo path not forge/project/repo", id, linkTarget{apiURL: cell, repoID: testRepoID, repo: "/gh/acme"},
			cell + "/api/v0/repos/" + testRepoID + "/stream/sessions/" + id + "/events"},
		{"unusable override", id, linkTarget{apiURL: cell, repoID: testRepoID, repo: repo, web: "localhost:5173"},
			cell + "/api/v0/repos/" + testRepoID + "/stream/sessions/" + id + "/events"},
		{"lookalike host", id, linkTarget{apiURL: "https://notentire.io", repoID: testRepoID, repo: repo},
			"https://notentire.io/api/v0/repos/" + testRepoID + "/stream/sessions/" + id + "/events"},
	} {
		if got, want := liveLink(tt.id, tt.where), "live: session "+tt.id+" at "+tt.want; got != want {
			t.Errorf("%s: liveLink = %q, want %q", tt.name, got, want)
		}
	}
	if got := liveLink(id, linkTarget{}); got != "live: session "+id {
		t.Errorf("unknown target: liveLink = %q", got)
	}
}

// With the target from `entire repo view --json` (no ENTIRE_STREAM_*
// overrides), the run prints the session's web page, built from the repo's
// path entire reports; without a known web app it keeps the API's URL.
func TestClaudePrintsTheSessionsWebPage(t *testing.T) {
	for _, tt := range []struct{ name, web, wantAt string }{
		{"web override", "http://localhost:5173", "http://localhost:5173/gh/acme/web/live/"},
		{"local API", "", "/api/v0/repos/" + testRepoID + "/stream/sessions/"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := checkout(t)
			in, api := newIngest(t)
			r := writingClaude(t, dir, api, `printf '%s\n' "$LINE" > "$TRANSCRIPT"`+"\n")
			entire := script(t, "entire", `case "$*" in
*"auth token"*) echo tok-SECRET-123 ;;
*"repo view --json"*) echo '{"repo":"/gh/acme/web","private":true,"status":"ready","repoId":"`+testRepoID+`","apiUrl":"`+api+`"}' ;;
*) echo "unexpected $*" >&2; exit 2 ;;
esac
`)
			t.Setenv("PATH", filepath.Dir(entire)+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv(apiEnv, "")
			t.Setenv(repoIDEnv, "")
			t.Setenv(webBaseEnv, tt.web)
			var term syncBuffer
			if err := Run(t.Context(), r.args, strings.NewReader(""), &term, &term); err != nil {
				t.Fatal(err)
			}
			ids := in.ids()
			if len(ids) != 1 {
				t.Fatalf("sessions %v, want one\n%s", ids, term.String())
			}
			want := "live: session " + ids[0] + " at "
			if tt.web == "" {
				want += api
			}
			want += tt.wantAt + ids[0]
			if logs := readLogs(t, dir); !strings.Contains(logs, want) {
				t.Errorf("status log has no %q:\n%s", want, logs)
			}
		})
	}
}

// readLogs returns the status logs of the runs in checkout dir, joined.
func readLogs(t *testing.T, dir string) string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, logsDir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		all.Write(data)
	}
	return all.String()
}
