package streamcmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"sync"

	"github.com/entireio/entire-stream/internal/streamobserver"
)

// launchAgents are the agents 'entire stream <agent>' starts: the ones that
// opt in with ENTIRE_STREAM (Claude's hooks, Pi's extension).
var launchAgents = []string{"claude", "pi"}

// maxHeldReports bounds the observer messages held while the agent runs.
const maxHeldReports = 50

// runAgent runs the observer in the background and the agent in the
// foreground with ENTIRE_STREAM set: one terminal and nothing to paste. The
// agent owns the terminal, so the observer's messages are held and printed
// when it exits; then the observer stops, closing the agent's sessions.
func runAgent(ctx context.Context, cfg streamobserver.Config, agent []string, errout io.Writer) error {
	path, err := exec.LookPath(agent[0])
	if err != nil {
		return fmt.Errorf("%s is not on PATH: %w", agent[0], err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	var held []string
	holding, dropped := false, 0
	cfg.Report = func(message string) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case !holding:
			fmt.Fprintln(errout, message)
		case len(held) < maxHeldReports:
			held = append(held, message)
		default:
			dropped++
		}
	}
	ready := make(chan string, 1)
	cfg.Ready = func(endpoint string) { ready <- endpoint }
	done := make(chan error, 1)
	go func() { done <- streamobserver.Run(ctx, cfg) }()
	var endpoint string
	select {
	case endpoint = <-ready:
	case err := <-done:
		return fmt.Errorf("run stream observer: %w", err)
	}

	mu.Lock()
	holding = true
	mu.Unlock()
	// Ctrl-C reaches the agent too (same process group); it decides what an
	// interrupt means. This process only waits for it to exit. Caught, not
	// ignored: an ignored signal would stay ignored in the agent.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	cmd := exec.CommandContext(context.WithoutCancel(ctx), path, agent[1:]...) //nolint:gosec // the user's own agent command
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	cmd.Env = append(os.Environ(), streamobserver.Env+"="+endpoint)
	agentErr := cmd.Run()

	cancel()
	observerErr := <-done
	mu.Lock()
	holding = false
	for _, message := range held {
		fmt.Fprintln(errout, message)
	}
	if dropped > 0 {
		fmt.Fprintf(errout, "(%d more observer messages not shown)\n", dropped)
	}
	mu.Unlock()
	if observerErr != nil && !errors.Is(observerErr, context.Canceled) {
		fmt.Fprintf(errout, "The observer stopped while %s ran: %v\n", agent[0], observerErr)
	}
	var exit *exec.ExitError
	if errors.As(agentErr, &exit) {
		return exitCodeError{exit.ExitCode()}
	}
	if agentErr != nil {
		return fmt.Errorf("run %s: %w", agent[0], agentErr)
	}
	return nil
}

// isLaunchAgent reports whether name is an agent 'entire stream' can start.
func isLaunchAgent(name string) bool { return slices.Contains(launchAgents, name) }

// exitCodeError passes the agent's exit status on, without a message.
type exitCodeError struct{ code int }

func (e exitCodeError) Error() string { return fmt.Sprintf("exit status %d", e.code) }

// ExitCode is the agent's exit status.
func (e exitCodeError) ExitCode() int { return e.code }
