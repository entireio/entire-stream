package livecmd

import (
	"bufio"
	"context"
	"encoding/json"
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

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The live stream's local state, relative to the checkout. .entire/tmp/ is
// ignored by the CLI's .entire/.gitignore; without it, excludeRule goes into
// git's info/exclude.
const (
	stateDir      = ".entire/tmp"
	streamState   = stateDir + "/streaming.json"
	hookState     = stateDir + "/claude-hooks.json"
	statusLog     = stateDir + "/stream.log" // status while claude runs
	maxLogBytes   = 1 << 20                  // then stream.log moves to stream.log.1
	excludeRule   = "/.entire/tmp/"
	statusPrefix  = "entire live: "
	sessionEndMax = 2 * time.Second // how long to wait for Claude's SessionEnd after it exits
)

// claudeOptions are `entire live claude`'s flags and the arguments after
// them, which go to claude.
type claudeOptions struct {
	cwd, context, entire, api, repoID, home, claude, viewer string
	install, noLaunch                                       bool
	args                                                    []string
}

// claudeFlags defines `entire live claude`'s flags on o.
func claudeFlags(o *claudeOptions, errout io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet("entire live claude", flag.ContinueOnError)
	flags.SetOutput(errout)
	flags.Usage = func() {
		fmt.Fprintf(errout, "Usage: entire live claude [flags] [-- claude-args...]\n\n%s\nFlags:\n", claudeAbout)
		flags.PrintDefaults()
	}
	flags.StringVar(&o.cwd, "cwd", ".", "checkout `DIR` to stream")
	flags.StringVar(&o.context, "context", "", "entire CLI login context `NAME` (default: the active one)")
	flags.StringVar(&o.entire, "entire", "entire", "the entire CLI `BIN` that gives the token ('entire auth token') and the repo target ('entire repo view --json')")
	flags.StringVar(&o.api, "api", "", "entire-api base `URL` instead of the repo's cell, for a local entire-api (e.g. http://localhost:8082)")
	flags.StringVar(&o.repoID, "repo-id", "", "repo `ULID` instead of the resolved one; with --api as well, 'entire repo view' is not run")
	flags.StringVar(&o.home, "claude-config-dir", os.Getenv("CLAUDE_CONFIG_DIR"), "Claude home `DIR` (default $CLAUDE_CONFIG_DIR, then ~/.claude; Entire filters CLAUDE_CONFIG_DIR unless ENTIRE_PLUGIN_ENV=CLAUDE_CONFIG_DIR)")
	flags.StringVar(&o.claude, "claude", "claude", "the claude `BIN` to run (on PATH)")
	flags.BoolVar(&o.install, "install-hooks", false, "consent to installing the local hooks (or refresh them) without asking")
	flags.BoolVar(&o.noLaunch, "no-launch", false, "run only the observer and print the "+claude.Env+" export until Ctrl-C: start Claude with it yourself, restart an observer for a Claude that keeps running, or serve several Claudes in one checkout")
	flags.StringVar(&o.viewer, "viewer", "", "a live viewer `URL` printed with each session's ID")
	return flags
}

func parseClaudeFlags(args []string, errout io.Writer) (claudeOptions, error) {
	var o claudeOptions
	flags := claudeFlags(&o, errout)
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	if o.noLaunch && len(o.args) > 0 {
		return o, fmt.Errorf("--no-launch runs no claude; unexpected arguments %q", o.args)
	}
	return o, nil
}

// runClaude is `entire live claude`: it streams the checkout's opted-in
// Claude sessions to entire-api and runs claude opted in, in this terminal,
// exiting with claude's exit code (an *ExitCodeError when it isn't 0). With
// --no-launch it runs only the observer until interrupted.
func runClaude(ctx context.Context, args []string, in io.Reader, out, errout io.Writer, interactive bool) error {
	o, err := parseClaudeFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse live claude flags: %w", err)
	}
	claudeBin := ""
	if !o.noLaunch {
		if claudeBin, err = exec.LookPath(o.claude); err != nil {
			return fmt.Errorf("find claude (pass --claude BIN): %w", err)
		}
	}
	project, err := claude.ResolveCheckout(ctx, o.cwd)
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := claudeHome(o.home)
	if err != nil {
		return err
	}
	install, err := hooksConsent(ctx, project, o.install, interactive, in, errout)
	if err != nil {
		return err
	}
	if install {
		if _, err := project.ChangeHooks(ctx, true); err != nil {
			return fmt.Errorf("install live stream hooks: %w", err)
		}
	}
	if err := ensureStateDir(project.Repo); err != nil {
		return err
	}
	if err := project.EnsureExcluded(ctx, streamState, excludeRule, "# Live stream state (entire-live)"); err != nil {
		return fmt.Errorf("keep %s out of git: %w", stateDir, err)
	}

	status := &statusWriter{w: errout}
	var opts []entireapi.Option
	if o.api != "" {
		opts = append(opts, entireapi.WithAPIURL(o.api))
	}
	if o.repoID != "" {
		opts = append(opts, entireapi.WithRepoID(o.repoID))
	}
	creds := entireapi.New(o.entire, o.context, project.Repo, opts...)
	apiURL, repoID, err := checkCredentials(ctx, creds, status)
	if err != nil {
		return err
	}
	if apiURL != "" {
		status.printf("streaming Claude sessions of %s to %s (repo %s); content is NOT redacted", project.Repo, apiURL, repoID)
	}
	client := livestream.NewClient(livestream.Config{
		Credentials: creds,
		StatePath:   filepath.Join(project.Repo, streamState),
		Report:      status.line,
	})
	defer client.Close()
	if err := client.Err(); errors.Is(err, livestream.ErrStateLocked) {
		return fmt.Errorf("start the live stream: %w; stop that 'entire live claude' first (for several Claudes in one checkout, run one 'entire live claude --no-launch' and start each claude with its export)", err)
	} else if err != nil {
		return fmt.Errorf("start the live stream: %w", err)
	}
	starter := &linkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{CLIVersion: cliVersion(ctx, creds, status.line)}),
		link:    func(id string) { status.line(liveLink(id, o.viewer, apiURL, repoID)) },
	}

	if o.noLaunch {
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
		return observe(ctx, project.Repo, home, starter, status, func(env string) {
			fmt.Fprintf(out, "In another terminal inside %q (the checkout root or any folder in it), set:\n\n  export %s='%s'\n\nThen start Claude normally (with the same config directory). Claude sessions started with the previous observer's value keep streaming.\nStop this observer with Ctrl-C (the streams stay open).\n", project.Repo, claude.Env, env)
		}, nil)
	}
	logPath := filepath.Join(project.Repo, statusLog)
	status.printf("status while claude runs: %s", logPath)
	err = launch(ctx, launchConfig{
		bin: claudeBin, args: o.args, in: in, out: out, errout: errout,
		repo: project.Repo, home: home, starter: starter, status: status, log: logPath,
	})
	client.Close() // its last reports go to stderr, before the summary
	status.summary(starter.started(), filepath.Join(project.Repo, streamState), logPath)
	return err
}

// hooksConsent says whether to install the local hooks: they are missing
// and the user consented (--install-hooks, or yes at the prompt on a
// terminal), or --install-hooks asks to refresh them. It fails when they are
// missing without consent.
func hooksConsent(ctx context.Context, project *claude.Checkout, install, interactive bool, in io.Reader, errout io.Writer) (bool, error) {
	installed, err := project.HooksInstalled(ctx)
	if err != nil {
		return false, fmt.Errorf("inspect live stream hook installation: %w", err)
	}
	if installed || install {
		return install, nil
	}
	if !interactive {
		return false, errors.New("live stream hooks are not installed; run 'entire live hooks install' or pass --install-hooks")
	}
	fmt.Fprintf(errout, "Install the live stream's read-only hooks ('%s') into %s? Existing settings and hooks are preserved; a local git exclusion will be added. [y/N]\n", claude.HookCommand, claude.SettingsPath)
	answer, err := confirm(ctx, in)
	if err != nil {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(answer)) {
	case "y", "yes":
		return true, nil
	default:
		return false, errors.New("hook installation declined; nothing changed")
	}
}

// checkCredentials gets the token and the target once before anything
// starts, so a missing login or an unknown repo fails at once. Other
// failures (entire or the network briefly failing) are only reported: the
// client retries them.
func checkCredentials(ctx context.Context, creds *entireapi.Resolver, status *statusWriter) (apiURL, repoID string, err error) {
	if _, err := creds.Token(ctx); errors.Is(err, entireapi.ErrNotLoggedIn) {
		return "", "", err //nolint:wrapcheck // its message says what to do
	} else if err != nil {
		status.printf("cannot get a token yet (retrying while streaming): %v", err)
	}
	apiURL, repoID, err = creds.Target(ctx)
	if errors.Is(err, entireapi.ErrRepoNotOnboarded) {
		return "", "", err //nolint:wrapcheck // as above
	} else if err != nil {
		status.printf("cannot resolve the stream target yet (retrying while streaming): %v", err)
	}
	return apiURL, repoID, nil
}

// launchConfig is what launch needs.
type launchConfig struct {
	bin         string
	args        []string
	in          io.Reader
	out, errout io.Writer
	repo, home  string
	starter     claude.Starter
	status      *statusWriter
	log         string // status log while claude runs
}

// launch runs the observer and, once its receiver listens, claude opted in,
// sharing the terminal. Ctrl-C reaches claude from the terminal and is left
// to it; SIGTERM and SIGHUP are forwarded. When claude exits it waits up to
// sessionEndMax for its SessionEnd hook, stops the observer (which sends
// the ended sessions' last events within finalFlush) and returns claude's
// exit code.
func launch(ctx context.Context, c launchConfig) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ready := make(chan string, 1)
	active := newActiveSessions()
	observed := make(chan error, 1)
	go func() {
		observed <- observe(ctx, c.repo, c.home, c.starter, c.status, func(env string) { ready <- env }, active.set)
	}()
	var env string
	select {
	case env = <-ready:
	case err := <-observed:
		return err
	}

	signals := make(chan os.Signal, 4)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	cmd := exec.CommandContext(context.WithoutCancel(ctx), c.bin, c.args...) //nolint:gosec // the user's claude and arguments
	cmd.Stdin, cmd.Stdout, cmd.Stderr = c.in, c.out, c.errout
	cmd.Env = append(withoutEnv(os.Environ(), claude.Env), claude.Env+"="+env)
	// Claude owns the terminal from now until it exits: status goes to the
	// log, never into its TUI.
	if err := c.status.toLog(c.log); err != nil {
		return fmt.Errorf("the status log: %w", err)
	}
	if err := cmd.Start(); err != nil {
		c.status.toTerminal()
		return fmt.Errorf("start claude: %w", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	var waitErr error
	for running := true; running; {
		select {
		case waitErr = <-exited:
			running = false
			c.status.toTerminal()
		case sig := <-signals:
			if sig != os.Interrupt { // Ctrl-C reached claude from the terminal
				_ = cmd.Process.Signal(sig) //nolint:errcheck // claude may have exited already
			}
		case err := <-observed:
			c.status.printf("streaming stopped: %v; claude keeps running unobserved (run 'entire live claude --no-launch' in another terminal at the checkout to stream it again)", err)
			observed = nil
		}
	}

	// Claude ran its SessionEnd hook before exiting; give the observer a
	// moment to take it (or to receive it, if Claude didn't wait for it).
	if idle := active.idle(); idle != nil && observed != nil {
		select {
		case <-idle:
		case <-time.After(sessionEndMax):
			c.status.printf("no SessionEnd from claude within %v; its stream stays open and resumes on the next 'entire live claude' in this checkout", sessionEndMax)
		case <-signals:
		}
	}
	cancel()
	if observed != nil {
		if err := <-observed; err != nil {
			c.status.printf("%v", err)
		}
	}
	return exitCode(waitErr)
}

// activeSessions is the count claude.Config.Active reports: the sessions
// that got a hook and no SessionEnd yet.
type activeSessions struct {
	mu   sync.Mutex
	n    int
	zero chan struct{} // closed while n is 0; replaced when n rises
}

func newActiveSessions() *activeSessions {
	zero := make(chan struct{})
	close(zero)
	return &activeSessions{zero: zero}
}

// set is claude.Config.Active.
func (a *activeSessions) set(n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case n == 0 && a.n > 0:
		close(a.zero)
	case n > 0 && a.n == 0:
		a.zero = make(chan struct{})
	}
	a.n = n
}

// idle returns nil when no session is active, else a channel closed once
// none is: a 0 reported before the current sessions became active never
// satisfies it.
func (a *activeSessions) idle() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.n == 0 {
		return nil
	}
	return a.zero
}

// ensureStateDir creates <repo>/.entire/tmp (0700) if missing, and refuses
// it when .entire or .entire/tmp is a symbolic link: the stream state, its
// lock, the hook state and the status log go there, and a link committed to
// a cloned checkout must not send them elsewhere.
func ensureStateDir(repo string) error {
	dir, err := os.OpenRoot(repo)
	if err != nil {
		return fmt.Errorf("open the checkout: %w", err)
	}
	rel := ""
	for _, name := range strings.Split(stateDir, "/") {
		rel = filepath.Join(rel, name)
		if err := dir.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			_ = dir.Close()
			return fmt.Errorf("create %s: %w", filepath.Join(repo, rel), err)
		}
		child, err := localfs.Child(dir, name)
		_ = dir.Close()
		if err != nil {
			return fmt.Errorf("refusing the live stream's state directory %s: %w; remove it (a symbolic link there would write outside the checkout)", filepath.Join(repo, rel), err)
		}
		dir = child
	}
	_ = dir.Close()
	return nil
}

// observe runs the Claude agent package on the checkout until ctx ends.
func observe(ctx context.Context, repo, home string, starter claude.Starter, status *statusWriter, ready func(string), active func(int)) error {
	err := claude.Run(ctx, claude.Config{
		Repo: repo, ClaudeHome: home,
		HookState: filepath.Join(repo, hookState),
		Ready:     ready,
		Active:    active,
		Report:    status.line,
	}, starter)
	if err != nil {
		return fmt.Errorf("observe Claude sessions: %w", err)
	}
	return nil
}

// exitCode turns claude's Wait result into the command's result: nil for
// status 0, an *ExitCodeError otherwise (128+N when a signal killed it).
func exitCode(err error) error {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		if err != nil {
			return fmt.Errorf("run claude: %w", err)
		}
		return nil
	}
	if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return &ExitCodeError{Code: 128 + int(ws.Signal())}
	}
	return &ExitCodeError{Code: exit.ExitCode()}
}

// withoutEnv drops name from env.
func withoutEnv(env []string, name string) []string {
	kept := env[:0:0]
	for _, e := range env {
		if !strings.HasPrefix(e, name+"=") {
			kept = append(kept, e)
		}
	}
	return kept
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

// liveLink describes where session id can be watched: the viewer when one
// was given (it lists open sessions), else the API's viewer stream.
func liveLink(id, viewer, apiURL, repoID string) string {
	switch {
	case viewer != "":
		return "live: " + strings.TrimRight(viewer, "/") + "/ (session " + id + ")"
	case apiURL != "":
		return "live: session " + id + " at " + apiURL + "/api/v0/repos/" + url.PathEscape(repoID) + "/stream/sessions/" + url.PathEscape(id) + "/events"
	default:
		return "live: session " + id
	}
}

// statusWriter prints prefixed status lines, one at a time: to the
// terminal (stderr), or, while claude runs, to a log file. Lines that mean
// streaming stopped are also kept for the summary when they went to the log.
type statusWriter struct {
	mu      sync.Mutex
	w       io.Writer // the terminal
	log     *os.File  // non-nil while claude runs
	dir     *os.Root  // the log's directory, while claude runs
	logPath string
	logSize int64
	logErr  error    // the log couldn't be written: lines are dropped
	serious []string // lines that went to the log and mean streaming stopped
}

func (s *statusWriter) line(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logPath == "" {
		fmt.Fprintln(s.w, statusPrefix+msg)
		return
	}
	if stopsStreaming(msg) && len(s.serious) < 32 {
		s.serious = append(s.serious, msg)
	}
	s.writeLog(time.Now().Format(time.RFC3339) + " " + msg + "\n")
}

func (s *statusWriter) printf(format string, args ...any) { s.line(fmt.Sprintf(format, args...)) }

// toLog sends the lines to path (appended, 0600) until toTerminal. It
// fails, keeping the lines on the terminal, when path can't be opened: its
// directory or path itself is a symbolic link (refused), or it can't be
// created.
func (s *statusWriter) toLog(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := filepath.Dir(path)
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("inspect the status log's directory: %w", err)
	}
	if info.Mode().Type() != fs.ModeDir {
		return fmt.Errorf("%s must be a real directory (symbolic links are refused)", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open %s: %w", dir, err)
	}
	s.dir, s.logPath = root, path
	s.openLog()
	if s.log == nil {
		err := s.logErr
		s.closeLog()
		return err
	}
	return nil
}

// toTerminal sends the lines to the terminal again.
func (s *statusWriter) toTerminal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLog()
}

func (s *statusWriter) closeLog() {
	if s.log != nil {
		_ = s.log.Close()
		s.log = nil
	}
	if s.dir != nil {
		_ = s.dir.Close()
		s.dir = nil
	}
	s.logPath = ""
}

// openLog opens the log for appending, never through a symbolic link.
func (s *statusWriter) openLog() {
	name := filepath.Base(s.logPath)
	if info, err := s.dir.Lstat(name); err == nil && !info.Mode().IsRegular() {
		s.logErr = fmt.Errorf("%s is not a regular file (symbolic links are refused); remove it", s.logPath)
		return
	}
	f, err := s.dir.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE|noFollow, 0o600)
	if err != nil {
		s.logErr = err
		return
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		s.logErr = err
		return
	}
	s.log, s.logSize = f, info.Size()
}

// writeLog appends text, moving a log over maxLogBytes to <log>.1 first.
func (s *statusWriter) writeLog(text string) {
	if s.log != nil && s.logSize+int64(len(text)) > maxLogBytes {
		_ = s.log.Close()
		s.log = nil
		// Rename replaces the name itself, never a link's target.
		name := filepath.Base(s.logPath)
		if err := s.dir.Rename(name, name+".1"); err != nil {
			s.logErr = err
		}
		s.openLog()
	}
	if s.log == nil {
		return
	}
	n, err := s.log.WriteString(text)
	s.logSize += int64(n)
	if err != nil {
		s.logErr = err
	}
}

// stopsStreaming tells the status lines that mean a stream, or all of
// them, stopped (as opposed to retries and progress).
func stopsStreaming(msg string) bool {
	for _, m := range []string{" stopped: ", "streaming stopped", livestream.ErrUnauthorized.Error(), "cannot start its stream", "were not all sent", "Gave up sending"} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// summary prints, after claude exited, each streamed session's delivery
// from the stream state, the lines that meant streaming stopped while
// claude ran, and where the full log is.
func (s *statusWriter) summary(ids []string, statePath, logPath string) {
	s.mu.Lock()
	serious, logErr := s.serious, s.logErr
	s.mu.Unlock()
	if len(ids) == 0 {
		s.line("no Claude session was streamed")
	}
	state := map[string]struct {
		LastSeq int64 `json:"lastSeq"`
		LastAck int64 `json:"lastAck"`
		Closed  bool  `json:"closed"`
	}{}
	if data, err := os.ReadFile(statePath); err == nil { //nolint:gosec // the checkout's own state file
		_ = json.Unmarshal(data, &state) //nolint:errcheck // a bad file shows as unknown below
	}
	for _, id := range ids {
		e, ok := state[id]
		switch {
		case !ok:
			s.printf("session %s: delivery unknown", id)
		case e.Closed:
			s.printf("session %s: closed, %d events acked", id, e.LastAck)
		default:
			s.printf("session %s: open (resumes on the next run), %d of %d events acked", id, e.LastAck, e.LastSeq)
		}
	}
	for _, msg := range serious {
		s.line(msg)
	}
	if logErr != nil {
		s.printf("the status log %s could not be written: %v", logPath, logErr)
	} else {
		s.printf("status while claude ran: %s", logPath)
	}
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

// claudeHome resolves Claude's home: home, else ~/.claude.
func claudeHome(home string) (string, error) {
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = filepath.Join(userHome, ".claude")
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Claude home: %w", err)
	}
	return abs, nil
}

// confirm reads one answer line synchronously: an arbitrary caller-owned
// io.Reader cannot be interrupted by context cancellation, so cancellation is
// checked before and after the read, and no goroutine is left blocked on
// input. Ctrl-C keeps its normal process exit during consent.
func confirm(ctx context.Context, in io.Reader) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("confirm hook installation: %w", err)
	}
	text, readErr := bufio.NewReader(io.LimitReader(in, 1024)).ReadString('\n')
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("confirm hook installation: %w", err)
	}
	if readErr != nil {
		return "", errors.New("hook installation was not confirmed")
	}
	return text, nil
}
