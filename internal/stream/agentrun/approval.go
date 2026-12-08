package agentrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"regexp"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
)

const approvalPath = "/api/v1/live-stream-approvals"

var approvalID = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

type approvalDetails struct {
	Cell    string `json:"cell"`
	Repo    string `json:"repo"`
	Session string `json:"session"`
	Status  string `json:"status,omitempty"`
}

// StartOwnStreaming claims the session before waiting and pins the upload
// destination to the one displayed in the approval request.
func StartOwnStreaming(ctx context.Context, o Options, project *Checkout, own Own, status *Status, command string, validate func() error) (*Streaming, error) {
	id := own.SessionID
	creds := newCredentials(o, project.Repo)
	cell, repo, err := creds.Target(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve approval destination: %w", err)
	}
	pinned := entireapi.New(entireBin, o.Context, project.Repo, entireapi.WithAPIURL(cell), entireapi.WithRepoID(repo))
	s, err := startStreaming(ctx, pinned, project, id, status, command)
	if err != nil {
		return nil, err
	}
	err = waitForApproval(ctx, pinned, approvalDetails{Cell: cell, Repo: repo, Session: id}, func() error {
		if !sameStart(ctx, own) {
			return errors.New("agent window closed before approval")
		}
		return validate()
	})
	if err != nil {
		s.Client.Close()
		return nil, err
	}
	return s, nil
}

func waitForApproval(ctx context.Context, creds *entireapi.Resolver, scope approvalDetails, validate func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	// Hosted cells use the production web app. For other logins keep the
	// token on the origin the CLI resolved, including local development.
	origin := scope.Cell
	u, err := url.Parse(scope.Cell)
	if err != nil {
		return fmt.Errorf("parse approval destination: %w", err)
	}
	if u.Scheme == "https" && strings.HasSuffix(u.Hostname(), ".api.entire.io") {
		origin = "https://entire.com"
	}
	token, err := creds.Token(ctx)
	if err != nil {
		return fmt.Errorf("get approval credential: %w", err)
	}
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	body, err := json.Marshal(scope)
	if err != nil {
		return fmt.Errorf("encode approval scope: %w", err)
	}
	var created struct {
		ID string `json:"id"`
	}
	endpoint := origin + approvalPath
	if err := approvalRequest(ctx, client, http.MethodPost, endpoint, token, body, &created); err != nil {
		return err
	}
	if !approvalID.MatchString(created.ID) {
		return errors.New("invalid approval request ID")
	}
	ownSignal("pending " + origin + "/stream-approvals/" + created.ID)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		if err := validate(); err != nil {
			return err
		}
		var decision approvalDetails
		if err := approvalRequest(ctx, client, http.MethodGet, endpoint+"/"+created.ID, token, nil, &decision); err != nil {
			return err
		}
		if decision.Cell != scope.Cell || decision.Repo != scope.Repo || decision.Session != scope.Session {
			return errors.New("approval destination or session changed")
		}
		switch decision.Status {
		case "approved":
			return validate()
		case "pending":
		case "declined":
			return errors.New("stream sharing declined")
		default:
			return errors.New("invalid stream approval status")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for approval: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func approvalRequest(ctx context.Context, client *http.Client, method, endpoint, token string, body []byte, result any) error {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build approval request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("stream approval: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("stream approval: HTTP %d", res.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(result); err != nil {
		return fmt.Errorf("decode approval response: %w", err)
	}
	return nil
}
