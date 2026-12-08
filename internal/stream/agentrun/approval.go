package agentrun

import (
	"context"
	"errors"
	"fmt"

	"github.com/entireio/entire-stream/internal/entireapi"
)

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
	err = pinned.WaitForApproval(ctx, entireapi.ApprovalScope{Cell: cell, Repo: repo, Session: id}, func(link string) { ownSignal("pending " + link) }, func() error {
		if !sameStart(ctx, own) {
			return errors.New("agent window closed before approval")
		}
		return validate()
	})
	if err != nil {
		s.Client.Close()
		return nil, fmt.Errorf("approve stream: %w", err)
	}
	return s, nil
}
