package agentrun

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/entireio/entire-stream/internal/livestream"
)

// AttachSession streams session id of status's agent (it ran in dir) with
// follow, which has no end signal, until Ctrl-C or SIGTERM, or until the
// client stopped for good (its login refused: nothing more would be sent);
// then it writes the summary, leaving the stream open. Status goes to the
// session's log. A client that stopped for good is the error (said once:
// the summary leaves it to the error), with a hint when no --context was
// given.
func AttachSession(ctx context.Context, o Options, project *Checkout, status *Status, id, dir string,
	follow func(ctx context.Context, st *LinkStarter) error,
) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := StartStreaming(ctx, o, project, id, status, "entire stream attach "+status.program+":"+id)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	if err := status.toSessionLog(project.Repo, id); err != nil {
		return err
	}
	status.Printf("attached to %s session %s (it ran in %s); Ctrl-C stops streaming and leaves the stream open", status.agent, id, dir)
	followCtx, cancel := context.WithCancel(ctx)
	defer context.AfterFunc(s.Client.Context(), cancel)()
	err = follow(followCtx, s.Starter)
	cancel()
	fatal := s.Client.Fatal()
	s.Client.Close()
	if fatal != nil {
		status.dropProblem(fatal.Error())
	}
	status.Summary(s.Starter.Started(), project.Repo, false)
	switch {
	case fatal != nil:
		hint := ""
		if o.Context == "" && errors.Is(fatal, livestream.ErrUnauthorized) {
			hint = " (no --context was given: the default login's token was sent)"
		}
		return fmt.Errorf("streaming stopped: %w%s", fatal, hint)
	case err != nil:
		return fmt.Errorf("follow %s session %s: %w", status.agent, id, err)
	}
	return nil
}
