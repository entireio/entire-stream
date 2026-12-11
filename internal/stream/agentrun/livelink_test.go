package agentrun

import "testing"

// The live link is the session's page in the web app the entire CLI links
// to for the API's site, or ENTIRE_WEB_BASE_URL's; anything else keeps the
// API's viewer stream.
func TestLiveLink(t *testing.T) {
	t.Parallel()
	const (
		id     = "8a4f2c1e-0b7d-4e59-9c3a-2f6d1e8b7a90"
		repoID = "01JABCDEFGHJKMNPQRSTVWXYZ0"
		cell   = "https://aws-us-east-2.api.entire.io"
		repo   = "/gh/entireio/entire-stream"
	)
	for _, tt := range []struct {
		name, id string
		where    linkTarget
		want     string
	}{
		{"production cell", id, linkTarget{apiURL: cell, repoID: repoID, repo: repo},
			"https://entire.com/gh/entireio/entire-stream/live/" + id},
		{"staging", id, linkTarget{apiURL: "https://eu-staging.api.entire.io", repoID: repoID, repo: repo},
			"https://entire.com/gh/entireio/entire-stream/live/" + id},
		{"partial.to", id, linkTarget{apiURL: "https://api.partial.to", repoID: repoID, repo: repo},
			"https://partial.to/gh/entireio/entire-stream/live/" + id},
		{"subagent keeps its colons", id + ":agent:a1b2", linkTarget{apiURL: cell, repoID: repoID, repo: repo},
			"https://entire.com/gh/entireio/entire-stream/live/" + id + ":agent:a1b2"},
		{"web override", id, linkTarget{apiURL: "http://localhost:8082", repoID: repoID, repo: repo, web: "http://localhost:5173/"},
			"http://localhost:5173/gh/entireio/entire-stream/live/" + id},
		{"path characters escaped", "a/b?c", linkTarget{apiURL: cell, repoID: repoID, repo: "/gh/acme/we b"},
			"https://entire.com/gh/acme/we%20b/live/a%2Fb%3Fc"},
		{"local API without override", id, linkTarget{apiURL: "http://localhost:8082", repoID: repoID, repo: repo},
			"http://localhost:8082/api/v0/repos/" + repoID + "/stream/sessions/" + id + "/events"},
		{"no repo path", id, linkTarget{apiURL: cell, repoID: repoID},
			cell + "/api/v0/repos/" + repoID + "/stream/sessions/" + id + "/events"},
		{"repo path not forge/project/repo", id, linkTarget{apiURL: cell, repoID: repoID, repo: "/gh/acme"},
			cell + "/api/v0/repos/" + repoID + "/stream/sessions/" + id + "/events"},
		{"unusable override", id, linkTarget{apiURL: cell, repoID: repoID, repo: repo, web: "localhost:5173"},
			cell + "/api/v0/repos/" + repoID + "/stream/sessions/" + id + "/events"},
		{"lookalike host", id, linkTarget{apiURL: "https://notentire.io", repoID: repoID, repo: repo},
			"https://notentire.io/api/v0/repos/" + repoID + "/stream/sessions/" + id + "/events"},
	} {
		if got, want := liveLink(tt.id, tt.where), "live: session "+tt.id+" at "+tt.want; got != want {
			t.Errorf("%s: liveLink = %q, want %q", tt.name, got, want)
		}
	}
	if got := liveLink(id, linkTarget{}); got != "live: session "+id {
		t.Errorf("unknown target: liveLink = %q", got)
	}
}
