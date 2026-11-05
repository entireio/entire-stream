package streamcmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionfiles"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The live stream's local state, relative to the checkout. .entire/tmp/ is
// ignored by the CLI's .entire/.gitignore; without it, excludeRule goes into
// git's info/exclude.
const (
	stateDir     = ".entire/tmp"
	streamsDir   = stateDir + "/streams" // a stream state file per session
	logsDir      = stateDir + "/logs"    // a status log per run (runLog)
	maxLogBytes  = 1 << 20               // then a run's log moves to <log>.1
	excludeRule  = "/.entire/tmp/"
	statusPrefix = "entire stream: "
)

// agentOptions are `entire stream <agent>`'s flags and the arguments after
// them, which go to the agent.
type agentOptions struct {
	streamOptions

	args []string
}

func parseAgentFlags(a *agent, args []string, errout io.Writer) (agentOptions, error) {
	var o agentOptions
	flags := newFlagSet("entire stream "+a.program, a.usage, a.about, errout)
	o.define(flags) // streamOptions'
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// runAgent is `entire stream <agent>`: it runs the agent in this terminal
// and streams the session its arguments choose to entire-api, exiting with
// the agent's exit code (an *ExitCodeError when it isn't 0).
func runAgent(ctx context.Context, a *agent, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseAgentFlags(a, args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream %s flags: %w", a.program, err)
	}
	bin, err := exec.LookPath(a.program)
	if err != nil {
		return fmt.Errorf("find %s on PATH: %w", a.program, err)
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	status := newStatusWriter(errout, a)
	agentSessions, err := a.open(project.Repo, status.line)
	if err != nil {
		return err
	}
	p, err := agentSessions.launch(launchDir(project.Repo), o.args)
	if err != nil {
		return err
	}
	if p.note != "" {
		status.line(p.note)
	}
	// A new Pi or Droid session has no ID until its file is written: its
	// stream claims it when it opens.
	s, err := startStreaming(ctx, o.streamOptions, project, p.id, status, a.name)
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath, err := runLog(project.Repo, a.program, time.Now())
	if err != nil {
		return err
	}
	status.printf("status while %s runs: %s", a.program, logPath)
	if p.before != nil {
		if err := p.before(); err != nil {
			return err
		}
	}
	err = launch(ctx, launchConfig{
		bin: bin, args: p.args, dir: p.dir, env: p.env, in: in, out: out, errout: errout,
		agent: a.program,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := p.follow(ctx, s.starter, end); err != nil {
				return fmt.Errorf("follow %s session %s: %w", a.name, p.label, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, logPath)
	return err
}

// checkCredentials gets the token and the target once before anything
// starts, so a missing login, an unknown repo or a refused API URL fails at
// once. Other
// failures (entire or the network briefly failing) are only reported: the
// client retries them.
func checkCredentials(ctx context.Context, creds *entireapi.Resolver, status *statusWriter) (apiURL, repoID string, err error) {
	if _, err := creds.Token(ctx); errors.Is(err, entireapi.ErrNotLoggedIn) {
		return "", "", err //nolint:wrapcheck // its message says what to do
	} else if err != nil {
		status.printf("cannot get a token yet (retrying while streaming): %v", err)
	}
	apiURL, repoID, err = creds.Target(ctx)
	if errors.Is(err, entireapi.ErrRepoNotOnboarded) || errors.Is(err, entireapi.ErrAPIURLRefused) {
		return "", "", err //nolint:wrapcheck // as above
	} else if err != nil {
		status.printf("cannot resolve the stream target yet (retrying while streaming): %v", err)
	}
	return apiURL, repoID, nil
}

// launchConfig is what launch needs.
type launchConfig struct {
	bin         string
	args        []string // the agent's, e.g. chosen by chooseSession
	dir         string   // the agent's working directory
	env         []string // set in the agent's environment, over this process's
	in          io.Reader
	out, errout io.Writer
	agent       string                                               // the program run, for messages: "claude", "pi"
	follow      func(ctx context.Context, end <-chan struct{}) error // follows its session until ctx ends or end closes
	status      *statusWriter
	log         string // status log while the agent runs
}

// launch runs the agent in this terminal and follows its session (c.follow).
// Ctrl-C reaches the agent from the terminal and is left to it; the first
// SIGTERM or SIGHUP is forwarded, and a second one kills the agent. When the
// agent exits, the session's last lines are read, it is closed and flushed
// (c.follow's end), and the agent's exit code is returned. A SIGINT, SIGTERM
// or SIGHUP during that wind-down stops the streams at once, leaving them
// open for the next run.
func launch(ctx context.Context, c launchConfig) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	end := make(chan struct{})
	observed := make(chan error, 1)
	go func() { observed <- c.follow(ctx, end) }()

	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	cmd := exec.CommandContext(context.WithoutCancel(ctx), c.bin, c.args...) //nolint:gosec // the user's agent and arguments
	cmd.Dir = c.dir
	if len(c.env) > 0 {
		cmd.Env = append(os.Environ(), c.env...) // the last of a name wins
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = c.in, c.out, c.errout
	// The agent owns the terminal from now until it exits: status goes to the
	// log, never into its TUI.
	if err := c.status.toLog(c.log); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	if err := cmd.Start(); err != nil {
		c.status.toTerminal()
		return fmt.Errorf("start %s: %w", c.agent, err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	var waitErr error
	forwarded := false
	for running := true; running; {
		select {
		case waitErr = <-exited:
			running = false
			c.status.toTerminal()
		case sig := <-signals:
			switch {
			case sig == os.Interrupt: // Ctrl-C reached the agent from the terminal
			case !forwarded:
				forwarded = true
				_ = cmd.Process.Signal(sig) //nolint:errcheck // the agent may have exited already
			default:
				// The agent ignored the first one: whoever sent them wants it gone.
				c.status.printf("%v again: killing %s", sig, c.agent)
				_ = cmd.Process.Kill() //nolint:errcheck // the agent may have exited already
			}
		case err := <-observed:
			c.status.printf("streaming stopped: %v; %s keeps running unobserved", err, c.agent)
			observed = nil
		}
	}
	close(end)
	for observed != nil {
		select {
		case err := <-observed:
			if err != nil {
				c.status.printf("%v", err)
			}
			observed = nil
		case sig := <-signals:
			// The agent has exited: stop streaming now rather than after the
			// settle and the final flush. c.follow only stops the streams.
			c.status.printf("%v: stopping the streams without closing them; the next run resumes them", sig)
			cancel()
		}
	}
	return exitCode(c.agent, waitErr)
}

// launchDir is where the agent runs: this process's directory when it is in
// the checkout, else the checkout root.
func launchDir(repo string) string {
	wd, err := os.Getwd()
	if err != nil {
		return repo
	}
	for _, d := range []string{wd, sessionfiles.Resolved(wd)} {
		if rel, err := filepath.Rel(repo, d); err == nil && filepath.IsLocal(rel) {
			return d
		}
	}
	return repo
}

// ensureStateDir creates <repo>/.entire/tmp (0700) if missing, and refuses
// it when .entire or .entire/tmp is a symbolic link: the stream state, its
// locks and the status logs go there, and a link committed to
// a cloned checkout must not send them elsewhere.
func ensureStateDir(repo string) error {
	dir, err := openStateDir(repo, stateDir)
	if err != nil {
		return err
	}
	_ = dir.Close()
	return nil
}

// openStateDir opens folder rel of the checkout (stateDir or a folder in
// it), creating each of its folders (0700) if missing and refusing any that
// is a symbolic link. The caller closes it.
func openStateDir(repo, rel string) (*os.Root, error) {
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	path := ""
	for _, name := range strings.Split(rel, "/") {
		path = filepath.Join(path, name)
		if err := dir.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			_ = dir.Close()
			return nil, fmt.Errorf("create %s: %w", filepath.Join(repo, path), err)
		}
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if err != nil {
			return nil, fmt.Errorf("refusing the live stream's state directory %s: %w; remove it (a symbolic link there would write outside the checkout)", filepath.Join(repo, path), err)
		}
		dir = child
	}
	return dir, nil
}

// exitCode turns the agent's Wait result into the command's result: nil for
// status 0, an *ExitCodeError otherwise (128+N when a signal killed it).
func exitCode(agent string, err error) error {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		if err != nil {
			return fmt.Errorf("run %s: %w", agent, err)
		}
		return nil
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return &ExitCodeError{Code: 128 + int(ws.Signal()), Agent: agent}
	}
	return &ExitCodeError{Code: exit.ExitCode(), Agent: agent}
}

// linkStarter prints a session's live link the first time it starts and
// remembers the sessions started, in order, for the summary.
type linkStarter struct {
	*sessionsource.Starter

	link func(sessionID string)
	mu   sync.Mutex
	ids  []string
}

// started returns the IDs of the sessions started so far.
func (s *linkStarter) started() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ids)
}

// Start starts t and prints its link once.
func (s *linkStarter) Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
	sess, err := s.Starter.Start(ctx, t)
	if err != nil {
		return nil, err //nolint:wrapcheck // claude reports it with the session
	}
	s.mu.Lock()
	first := !slices.Contains(s.ids, t.SessionID)
	if first {
		s.ids = append(s.ids, t.SessionID)
	}
	s.mu.Unlock()
	if first {
		s.link(t.SessionID)
	}
	return sess, nil
}

// liveLink describes where session id can be watched: the API's viewer
// stream, once the target is known.
func liveLink(id, apiURL, repoID string) string {
	if apiURL == "" {
		return "live: session " + id
	}
	return "live: session " + id + " at " + apiURL + "/api/v0/repos/" + url.PathEscape(repoID) + "/stream/sessions/" + url.PathEscape(id) + "/events"
}

// cliVersionEnv is set by the entire CLI's external-command dispatcher to its
// own version when it runs a plugin.
const cliVersionEnv = "ENTIRE_CLI_VERSION"

// cliVersion is session.open's cliVersion: the version of the entire CLI
// installed here, as checkpoints record it, not this plugin's. The
// dispatcher passes it in ENTIRE_CLI_VERSION; run directly, the CLI is asked
// (`entire version`), and "unknown" is used if that fails.
func cliVersion(ctx context.Context, creds *entireapi.Resolver, report func(string)) string {
	if v := strings.TrimSpace(os.Getenv(cliVersionEnv)); v != "" {
		return v
	}
	v, err := creds.CLIVersion(ctx)
	if err != nil {
		report(fmt.Sprintf("session.open's cliVersion is unknown: %v", err))
		return "unknown"
	}
	return v
}
