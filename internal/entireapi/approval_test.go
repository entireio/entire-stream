package entireapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

const testApprovalCell = "https://cell.example"

func TestApprovalOrigin(t *testing.T) {
	for cell, want := range map[string]string{
		"https://aws-us-east-2.api.entire.io": "https://aws-us-east-2.api.entire.io",
		"https://cell.example/":               testApprovalCell,
		"http://127.0.0.1:8080":               "http://127.0.0.1:8080",
		"http://[::1]:8080":                   "http://[::1]:8080",
		"http://cell.example":                 "", "https://user@cell.example": "", "https://cell.example/path": "", "https://cell.example?token=x": "",
	} {
		got, err := approvalOrigin(cell)
		if got != want || (err != nil) != (want == "") {
			t.Errorf("approvalOrigin(%q) = %q, %v; want %q", cell, got, err, want)
		}
	}
}

func TestBrowserApprovalDecision(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	const changed = "changed"
	const repoField = "repo"
	const cellField = "cell"
	scope := ApprovalScope{Cell: testApprovalCell, Repo: "repo-a", Session: "session-a"}
	for _, tc := range []struct{ name, field, value, wantErr string }{
		{"approved after temporary outage", "", "", ""},
		{"different session", "session", "session-b", changed},
		{"different repository", repoField, "repo-b", changed},
		{"different cell", cellField, "https://alternate.example", changed},
		{"unrecognized decision", "status", "unknown", "invalid"},
		{"redirect", "", "", "HTTP 307"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			polls := 0
			mux := http.NewServeMux()
			mux.HandleFunc("POST "+approvalPath(scope.Repo), func(w http.ResponseWriter, r *http.Request) {
				var submitted ApprovalScope
				if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil || submitted != scope {
					t.Errorf("submitted scope = %+v, err = %v", submitted, err)
				}
				if r.Header.Get("Authorization") != "Bearer token" {
					t.Error("missing cell credential")
				}
				if err := json.NewEncoder(w).Encode(map[string]string{"id": id, "browser_url": "https://browser.example/stream-approvals/" + id + "?" + url.Values{repoField: {scope.Repo}, cellField: {"http://" + r.Host}}.Encode()}); err != nil {
					t.Error(err)
				}
			})
			mux.HandleFunc("GET "+approvalPath(scope.Repo)+"/"+id, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer token" {
					t.Error("missing poll credential")
				}
				polls++
				if polls == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if tc.name == "redirect" {
					http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
					return
				}
				response := map[string]string{cellField: scope.Cell, repoField: scope.Repo, "session": scope.Session, "status": "approved"}
				if tc.field != "" {
					response[tc.field] = tc.value
				}
				if err := json.NewEncoder(w).Encode(response); err != nil {
					t.Error(err)
				}
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := awaitDecision(ctx, server.URL, "token", scope, func(link string) {
				u, err := url.Parse(link)
				if err != nil || u.Host != "browser.example" || u.Path != "/stream-approvals/"+id || u.Query().Get(cellField) != server.URL || u.Query().Get(repoField) != scope.Repo {
					t.Errorf("approval link = %q", link)
				}
			}, func() error { return nil }, time.Millisecond)
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("decision error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// A pending request that expires must never be treated as permission to upload.
func TestBrowserApprovalPendingDeadline(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	scope := ApprovalScope{Cell: testApprovalCell, Repo: "repo-a", Session: "session-a"}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+approvalPath(scope.Repo), func(w http.ResponseWriter, _ *http.Request) {
		if err := json.NewEncoder(w).Encode(map[string]string{"id": id}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET "+approvalPath(scope.Repo)+"/"+id, func(w http.ResponseWriter, _ *http.Request) {
		if err := json.NewEncoder(w).Encode(struct {
			ApprovalScope

			Status string `json:"status"`
		}{scope, "pending"}); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := awaitDecision(ctx, server.URL, "token", scope, func(string) {}, func() error { return nil }, time.Hour)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pending approval: %v", err)
	}
}

func TestBrowserApprovalRejectsInvalidRoutesBeforeShowingLink(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	const path = "/stream-approvals/" + id
	for _, suffix := range []string{"?", "?repo=wrong", "?cell=foreign", "?repo=a&repo=b", "?extra=1", "#fragment", "/extra", "%2f"} {
		t.Run(suffix, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Error("polled after invalid URL")
				}
				if err := json.NewEncoder(w).Encode(map[string]string{"id": id, "browser_url": "https://browser.example" + path + suffix}); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			err := awaitDecision(t.Context(), server.URL, "token", ApprovalScope{Repo: "a"}, func(string) { t.Error("showed invalid URL") }, func() error { return nil }, time.Millisecond)
			if err == nil || !strings.Contains(err.Error(), "invalid browser approval link") {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
}
