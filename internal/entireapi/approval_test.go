package entireapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBrowserApprovalDecision(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	const changed = "changed"
	scope := ApprovalScope{Cell: "https://cell.example", Repo: "repo-a", Session: "session-a"}
	for _, tc := range []struct{ name, field, value, wantErr string }{
		{"approved after temporary outage", "", "", ""},
		{"different session", "session", "session-b", changed},
		{"different repository", "repo", "repo-b", changed},
		{"different cell", "cell", "https://alternate.example", changed},
		{"unrecognized decision", "status", "unknown", "invalid"},
		{"redirect", "", "", "HTTP 307"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			polls := 0
			mux := http.NewServeMux()
			mux.HandleFunc("POST "+approvalPath, func(w http.ResponseWriter, r *http.Request) {
				var submitted ApprovalScope
				if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil || submitted != scope {
					t.Errorf("submitted scope = %+v, err = %v", submitted, err)
				}
				if err := json.NewEncoder(w).Encode(map[string]string{"id": id}); err != nil {
					t.Error(err)
				}
			})
			mux.HandleFunc("GET "+approvalPath+"/"+id, func(w http.ResponseWriter, r *http.Request) {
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
				response := map[string]string{"cell": scope.Cell, "repo": scope.Repo, "session": scope.Session, "status": "approved"}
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
				if link != server.URL+"/stream-approvals/"+id {
					t.Errorf("approval link = %q", link)
				}
			}, func() error { return nil }, time.Millisecond)
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("decision error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
