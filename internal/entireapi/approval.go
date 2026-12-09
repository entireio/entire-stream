package entireapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

func approvalPath(repo string) string {
	return "/api/v1/repos/" + url.PathEscape(repo) + "/stream/approvals"
}

var approvalID = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

// ApprovalScope identifies the transcript and destination displayed in the browser.
type ApprovalScope struct {
	Cell    string `json:"cell"`
	Repo    string `json:"repo"`
	Session string `json:"session"`
}

// WaitForApproval requests a browser decision bound to the resolved upload destination.
func (creds *Resolver) WaitForApproval(ctx context.Context, scope ApprovalScope, pending func(string), validate func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	// Create and poll only on the origin resolved by the login. The browser
	// receives a separate, credential-free decision link.
	origin, err := approvalOrigin(scope.Cell)
	if err != nil {
		return err
	}
	token, err := creds.Token(ctx)
	if err != nil {
		return fmt.Errorf("get approval credential: %w", err)
	}
	return awaitDecision(ctx, origin, token, scope, pending, validate, 2*time.Second)
}

// approvalOrigin accepts an HTTPS cell origin, or a loopback development server.
func approvalOrigin(cell string) (string, error) {
	u, err := url.Parse(cell)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", errors.New("approval destination must be a cell origin")
	}
	if err := checkAPIURL(cell); err != nil {
		return "", err
	}
	return u.Scheme + "://" + u.Host, nil
}

func awaitDecision(ctx context.Context, origin, token string, scope ApprovalScope, pending func(string), validate func() error, interval time.Duration) error {
	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	body, err := json.Marshal(scope)
	if err != nil {
		return fmt.Errorf("encode approval scope: %w", err)
	}
	var created struct {
		ID         string `json:"id"`
		BrowserURL string `json:"browser_url"`
	}
	endpoint := origin + approvalPath(scope.Repo)
	if err := approvalRequest(ctx, client, http.MethodPost, endpoint, token, body, &created); err != nil {
		return err
	}
	if !approvalID.MatchString(created.ID) {
		return errors.New("invalid approval request ID")
	}
	route := url.Values{"repo": {scope.Repo}, "cell": {origin}}.Encode()
	link := origin + "/stream-approvals/" + created.ID
	if created.BrowserURL != "" {
		u, err := url.Parse(created.BrowserURL)
		if err != nil || u.User != nil || u.RawPath != "" || u.ForceQuery || (u.RawQuery != "" && u.RawQuery != route) || u.Fragment != "" || u.Path != "/stream-approvals/"+created.ID || checkAPIURL(created.BrowserURL) != nil {
			return errors.New("invalid browser approval link")
		}
		u.RawQuery = ""
		link = u.String()
	}
	pending(link + "?" + route)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := validate(); err != nil {
			return err
		}
		var decision struct {
			ApprovalScope

			Status string `json:"status"`
		}
		if err := approvalRequest(ctx, client, http.MethodGet, endpoint+"/"+created.ID, token, nil, &decision); err != nil {
			if !errors.Is(err, errTemporaryApproval) {
				return err
			}
		} else if decision.ApprovalScope != scope {
			return errors.New("approval destination or session changed")
		} else {
			switch decision.Status {
			case "approved":
				return validate()
			case "pending":
			case "declined":
				return errors.New("stream sharing declined")
			default:
				return errors.New("invalid stream approval status")
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for approval: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

var errTemporaryApproval = errors.New("approval service temporarily unavailable")

func approvalRequest(ctx context.Context, client *http.Client, method, endpoint, token string, body []byte, result any) error {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build approval request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %w", errTemporaryApproval, err)
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusTooManyRequests || res.StatusCode >= 500 {
		return fmt.Errorf("%w: HTTP %d", errTemporaryApproval, res.StatusCode)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("stream approval: HTTP %d", res.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(result); err != nil {
		return fmt.Errorf("decode approval response: %w", err)
	}
	return nil
}
