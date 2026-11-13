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
// follow, which has no end signal, until Ctrl-C or SIGTERM, until the
// client stopped for good (its login refused: nothing more would be sent),
// or until the session's own stream ended (a refusal, its transcript
// deleted: nothing more would be sent either, or the server has its
// close); then it writes the summary, leaving the stream open. Status goes
// to the session's log. A client that stopped for good, or the session's
// stream stopping, is the error (said once: the summary leaves it to the
// error), with a hint when no --context was given. With headsUp, the
// session's overlaps are told to its person (the status log, the desktop).
func AttachSession(ctx context.Context, o Options, project *Checkout, status *Status, id, dir string, headsUp bool,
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
	// The session's stream ending ends the follow; end then says how (nil:
	// it did not, the follow ended otherwise).
	ended := s.Starter.watch(id)
	endc := make(chan *error, 1)
	go func() {
		select {
		case e := <-ended:
			endc <- &e
			cancel()
		case <-followCtx.Done():
			endc <- nil
		}
	}()
	stopHeadsUp := func() {}
	if headsUp {
		_, stopHeadsUp = StartHeadsUp(followCtx, s, id, status.Line)
	}
	err = follow(followCtx, s.Starter)
	cancel()
	stopHeadsUp() // before the client closes: it saves through the client
	end := <-endc
	fatal := s.Client.Fatal()
	s.Client.Close()
	switch {
	case fatal != nil:
		status.dropProblem(fatal.Error())
	case end != nil && *end != nil:
		status.dropProblem("live stream " + id + " stopped: ")
	}
	status.Summary(s.Starter.Started(), project.Repo, false)
	switch {
	case fatal != nil:
		hint := ""
		if o.Context == "" && errors.Is(fatal, livestream.ErrUnauthorized) {
			hint = " (no --context was given: the default login's token was sent)"
		}
		return fmt.Errorf("streaming stopped: %w%s", fatal, hint)
	case end != nil && *end != nil:
		return fmt.Errorf("streaming stopped: %s session %s: %w", status.agent, id, *end)
	case err != nil && end == nil:
		return fmt.Errorf("follow %s session %s: %w", status.agent, id, err)
	}
	return nil
}
