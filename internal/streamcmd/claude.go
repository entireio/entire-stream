package streamcmd

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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
	"github.com/entireio/entire-stream/internal/cursor"
	"github.com/entireio/entire-stream/internal/droid"
	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/pi"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The live stream's local state, relative to the checkout. .entire/tmp/ is
// ignored by the CLI's .entire/.gitignore; without it, excludeRule goes into
// git's info/exclude.
const (
	stateDir    = ".entire/tmp"
	streamsDir  = stateDir + "/streams" // a stream state file per session
	logsDir     = stateDir + "/logs"    // a status log per session (runLog)
	maxLogBytes = 1 << 20               // then a run's log moves to <log>.1
	excludeRule = "/.entire/tmp/"
	// claudeBinName is the claude launched, from PATH.
	claudeBinName = "claude"
	// piBinName is the pi launched, from PATH.
	piBinName = "pi"
)

// claudeOptions are `entire stream claude`'s flags and the arguments after
// them, which go to claude.
type claudeOptions struct {
	streamOptions

	args []string
}

// claudeFlags defines `entire stream claude`'s flags on o.
func claudeFlags(o *claudeOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire stream claude", claudeUsage, claudeAbout, errout)
	o.define(flags) // streamOptions'
	return flags
}

func parseClaudeFlags(args []string, errout io.Writer) (claudeOptions, error) {
	var o claudeOptions
	flags := claudeFlags(&o, errout)
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// runClaude is `entire stream claude`: it runs claude in this terminal and
// streams the session claude's arguments choose (chooseSession) to
// entire-api, exiting with claude's exit code (an *ExitCodeError when it
// isn't 0).
func runClaude(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseClaudeFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream claude flags: %w", err)
	}
	claudeBin, err := exec.LookPath(claudeBinName)
	if err != nil {
		return fmt.Errorf("find claude on PATH: %w", err)
	}
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	status := &statusWriter{w: errout, agent: "Claude", program: claudeBinName}
	dir := launchDir(project.Repo)
	cfg := claude.Config{Repo: project.Repo, ClaudeHome: home, Report: status.line}
	latest := func() (string, error) {
		l, err := claude.Latest(cfg, dir)
		if errors.Is(err, claude.ErrUnknownSession) {
			return "", fmt.Errorf("--continue: there is no Claude session to continue in %s; start one without --continue: %w", dir, err)
		}
		if err != nil {
			return "", fmt.Errorf("--continue: %w", err)
		}
		return l.ID, nil
	}
	id, claudeArgs, resumed, err := chooseSession(o.args, latest, newSessionID)
	if err != nil {
		return err
	}
	session, err := resumeSession(cfg, id, resumed, &dir, status)
	if err != nil {
		return err
	}

	s, err := startStreaming(ctx, o.streamOptions, project, id, status, "Claude", "entire stream "+claudeBinName)
	if err != nil {
		return err
	}
	defer s.client.Close()
	logPath, err := runLog(project.Repo, claudeBinName, id)
	if err != nil {
		return err
	}
	err = launch(ctx, launchConfig{
		bin: claudeBin, args: claudeArgs, dir: dir, in: in, out: out, errout: errout,
		agent: claudeBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := claude.Follow(ctx, cfg, session, s.starter, end); err != nil {
				return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, true)
	return err
}

// resumeSession is the session claude is launched with in *dir. A session
// --resume names is found where it is (claude.Locate), and claude runs in
// the folder it ran in, whose project store holds its transcript (claude
// resumes it from any folder but keeps appending to that transcript); *dir
// becomes that folder when it differs and still exists, which is reported.
// It must be in the checkout. One that doesn't exist yet, one whose
// transcript doesn't say where it ran (claude.ErrUnreadable: claude still
// resumes it, so it isn't refused), and any other session, is expected in
// *dir (claude.Expect).
func resumeSession(cfg claude.Config, id string, resumed bool, dir *string, status *statusWriter) (claude.Session, error) {
	if resumed {
		session, err := claude.Locate(cfg, id)
		switch {
		case err == nil:
			if info, err := os.Stat(session.Dir); err == nil && info.IsDir() && resolved(session.Dir) != resolved(*dir) {
				*dir = session.Dir
				status.printf("resuming Claude session %s in %s, where it ran", id, relativeDir(cfg.Repo, session.Dir))
			}
			return session, nil
		case !errors.Is(err, claude.ErrUnknownSession) && !errors.Is(err, claude.ErrUnreadable):
			return claude.Session{}, fmt.Errorf("the Claude session to resume: %w", err)
		}
	}
	session, err := claude.Expect(cfg, *dir, id)
	if err != nil {
		return claude.Session{}, fmt.Errorf("the Claude session to launch: %w", err)
	}
	return session, nil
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
	log         string // the session's status log; "" until its ID is known
}

// launch runs the agent in this terminal and follows its session (c.follow).
// Ctrl-C reaches the agent from the terminal and is left to it; the first
// SIGTERM or SIGHUP is forwarded, and a second one kills the agent. When the
// agent exits, the session's last lines are read, it is closed and flushed
// (c.follow's end), and the agent's exit code is returned. A SIGTERM or
// SIGHUP during that wind-down stops the streams at once, leaving them
// open for the next run, and so does a Ctrl-C (SIGINT) after the first
// interruptGrace: one sooner is the rest of the Ctrl-C presses that quit
// the agent, and the session is closed as usual.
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
	// Status goes to the session's log, never to the terminal (the agent's
	// TUI from now until it exits).
	if c.log != "" { // else a new Pi or Droid session's, opened once its ID is known
		if err := c.status.toLog(c.log); err != nil {
			return fmt.Errorf("the status log: %w", err)
		}
	}
	if err := cmd.Start(); err != nil {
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
	exitedAt := time.Now()
	for observed != nil {
		select {
		case err := <-observed:
			if err != nil {
				c.status.printf("%v", err)
			}
			observed = nil
		case sig := <-signals:
			if sig == os.Interrupt && time.Since(exitedAt) < interruptGrace {
				continue // the Ctrl-C that quit the agent, pressed twice
			}
			// The agent has exited: stop streaming now rather than after the
			// settle and the final flush. c.follow only stops the streams.
			c.status.printf("%v: stopping the streams without closing them; the next run resumes them", sig)
			cancel()
		}
	}
	return exitCode(c.agent, waitErr)
}

// interruptGrace is how long after the agent exits a Ctrl-C is taken for
// one of those that quit it, not a request to stop streaming.
const interruptGrace = 2 * time.Second

// launchDir is where claude runs: this process's directory when it is in
// the checkout, else the checkout root.
func launchDir(repo string) string {
	wd, err := os.Getwd()
	if err != nil {
		return repo
	}
	for _, d := range []string{wd, resolved(wd)} {
		if rel, err := filepath.Rel(repo, d); err == nil && filepath.IsLocal(rel) {
			return d
		}
	}
	return repo
}

func resolved(path string) string {
	if r, err := filepath.EvalSymlinks(path); err == nil {
		return r
	}
	return path
}

// newSessionID is a random (version 4) UUID, as claude's --session-id needs.
func newSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate a session ID: %w", err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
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

// linkTarget is what a session's live link is built from: the stream target,
// the repo's path on Entire ("/gh/OWNER/REPO", "" when unknown) and the
// ENTIRE_WEB_BASE_URL override ("" when unset).
type linkTarget struct{ apiURL, repoID, repo, web string }

// liveLink describes where session id can be watched, once the target is
// known: its page in the Entire web app, else the API's viewer stream.
func liveLink(id string, t linkTarget) string {
	if t.apiURL == "" {
		return "live: session " + id
	}
	if page := livePage(id, t); page != "" {
		return "live: session " + id + " at " + page
	}
	return "live: session " + id + " at " + t.apiURL + "/api/v0/repos/" + url.PathEscape(t.repoID) + "/stream/sessions/" + url.PathEscape(id) + "/events"
}

// livePage is session id's page in the web app,
// <web>/<forge>/<project>/<repo>/live/<id>, or "" when the web origin or the
// repo's path is unknown.
func livePage(id string, t linkTarget) string {
	web := webOrigin(t.apiURL, t.web)
	parts := strings.Split(strings.Trim(t.repo, "/"), "/")
	if web == "" || len(parts) != 3 || slices.Contains(parts, "") {
		return ""
	}
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return web + "/" + strings.Join(parts, "/") + "/live/" + url.PathEscape(id)
}

// webOrigin picks the web app's origin as the entire CLI does for its
// browser links (auth.WebBaseURL): the ENTIRE_WEB_BASE_URL override when set,
// else by the API host's site: https://entire.com for entire.io and its
// subdomains (the cells, staging), https://partial.to for partial.to. Any
// other host (loopback, custom) has no known web app: "".
func webOrigin(apiURL, override string) string {
	if override = strings.TrimRight(strings.TrimSpace(override), "/"); override != "" {
		if u, err := url.Parse(override); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" {
			return override
		}
		return ""
	}
	u, err := url.Parse(apiURL)
	if err != nil {
		return ""
	}
	switch host := strings.ToLower(u.Hostname()); {
	case host == "entire.io" || strings.HasSuffix(host, ".entire.io"):
		return "https://entire.com"
	case host == "partial.to" || strings.HasSuffix(host, ".partial.to"):
		return "https://partial.to"
	default:
		return ""
	}
}

// statusWriter writes the status lines, one at a time and timestamped, to
// the session's log only: the terminal (stderr) gets no status, so nothing
// lands in the agent's TUI and a run that went well prints nothing. Lines
// written before the log opened are kept (the first maxEarlyLines) and
// start it, so the log records the whole run. Lines that mean streaming
// stopped are also kept for the summary, the one time the terminal hears
// from it: when something went wrong.
type statusWriter struct {
	mu      sync.Mutex
	w       io.Writer // the terminal, for the summary's problems only
	agent   string    // the agent's name, "Claude" or "Pi"
	program string    // its program, "claude" or "pi"
	log     *os.File  // non-nil from toLog until the summary
	dir     *os.Root  // the log's directory, while it is open
	logPath string
	logSize int64
	logErr  error                       // the log couldn't be written: lines are dropped
	ended   bool                        // endLog ended the log: later lines are dropped
	began   time.Time                   // streaming started (baseline)
	before  map[string]livestream.Saved // the stream state then, to count this run's events
	early   []string                    // timestamped lines from before the log opened
	first   time.Time                   // when the first of them was written
	serious []string                    // lines that mean streaming stopped
}

// maxEarlyLines bounds the lines kept for a log that opens later.
const maxEarlyLines = 256

func (s *statusWriter) line(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	if stopsStreaming(msg) && len(s.serious) < 32 {
		s.serious = append(s.serious, msg)
	}
	s.dropStale(msg)
	if s.logPath == "" {
		if s.first.IsZero() {
			s.first = time.Now()
		}
		if len(s.early) < maxEarlyLines {
			s.early = append(s.early, stamped(msg))
		}
		return
	}
	s.writeLog(stamped(msg))
}

func (s *statusWriter) printf(format string, args ...any) { s.line(fmt.Sprintf(format, args...)) }

// toLog opens path (appended, 0600) as the session's log, starting it with
// the lines written so far. It fails when path can't be opened: its
// directory or path itself is a symbolic link (refused), or it can't be
// created; the lines are then kept for a later toLog.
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
		s.logErr = nil
		return err
	}
	// The run's part starts with the build and pid, so a log every run of the
	// session appends to tells its runs apart, and a log sent as feedback
	// says which build produced it.
	// It is stamped when the run's first line was, not when the log opened
	// (for a new session, once the agent wrote its file), so the lines kept
	// until then follow it in time order.
	at := time.Now()
	if !s.first.IsZero() {
		at = s.first
	}
	s.writeLog(stampedAt(at, fmt.Sprintf("entire-stream %s (pid %d): %s", Version(), os.Getpid(), runStarted)))
	for _, l := range s.early {
		s.writeLog(l)
	}
	s.early, s.first = nil, time.Time{}
	return nil
}

// endLog ends this run's part of the log (runEnded) and the log: later
// lines are dropped. s.mu is held.
func (s *statusWriter) endLog() {
	if s.log != nil {
		s.writeLog(stamped(runEnded))
	}
	s.closeLog()
	s.ended = true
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

// dropStale drops the kept lines that msg, a stream's start ("Streaming
// <agent> session <id>", after a retry), makes untrue: that session's own
// start failures and, for Pi, Droid and Cursor, which follow one session, every
// refusal of its file.
func (s *statusWriter) dropStale(msg string) {
	rest, ok := strings.CutPrefix(msg, "Streaming ")
	if !ok {
		return
	}
	agent, id, ok := strings.Cut(rest, " session ")
	if !ok {
		return
	}
	s.serious = slices.DeleteFunc(s.serious, func(l string) bool {
		return strings.Contains(l, "session "+id+": cannot start its stream") || (agent == pi.AgentName && strings.HasPrefix(l, pi.NotStreaming)) ||
			(agent == droidLabel && strings.HasPrefix(l, droid.NotStreaming)) || (agent == cursor.AgentName && strings.HasPrefix(l, cursor.NotStreaming))
	})
}

// dropProblem drops from the summary's problems the lines that contain msg,
// which the command's error says instead.
func (s *statusWriter) dropProblem(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.serious = slices.DeleteFunc(s.serious, func(l string) bool { return strings.Contains(l, msg) })
}

// stopsStreaming tells the status lines that mean a stream, or all of
// them, stopped (as opposed to retries and progress).
func stopsStreaming(msg string) bool {
	for _, m := range []string{" stopped: ", "streaming stopped", livestream.ErrUnauthorized.Error(), "cannot start its stream", "were not all sent", "Gave up sending", pi.NotStreaming, droid.NotStreaming, cursor.NotStreaming} {
		if strings.Contains(msg, m) {
			return true
		}
	}
	return false
}

// baseline records when streaming starts and the checkout's stream state
// then, so the summary counts what this run delivered.
func (s *statusWriter) baseline(repo string) {
	saved, _ := readSaved(repo) //nolint:errcheck // unreadable: every acked event counts as this run's
	s.mu.Lock()
	defer s.mu.Unlock()
	s.began, s.before = time.Now(), saved
}

// summary writes to the log, once streaming stopped, each streamed
// session's delivery from the checkout's stream state; then it ends the log.
// The terminal gets a closing line per session (its subagents counted in
// their session's), what this run delivered and how long it streamed
// (closeLine), then the problems, and where the log is when there are any
// : the lines that meant streaming stopped, a session whose delivery is
// unknown, or left open when the agent's exit should have closed it (closes:
// a launch's, not an attach's), or with events not acked (the next
// run or attach resumes it), and a log that couldn't be written.
func (s *statusWriter) summary(ids []string, repo string, closes bool) {
	if len(ids) == 0 {
		s.printf("no %s session was streamed", s.agent)
	}
	s.mu.Lock()
	began, before := s.began, s.before
	s.mu.Unlock()
	var problems []string
	type tally struct {
		events, subagents int64
		closed, problem   bool
	}
	tallies := map[string]*tally{}
	var roots []string
	saved, _ := readSaved(repo) //nolint:errcheck // an unreadable state shows as unknown below
	for _, id := range ids {
		root, _, sub := strings.Cut(id, ":agent:")
		t := tallies[root]
		if t == nil {
			t = &tally{}
			tallies[root] = t
			roots = append(roots, root)
		}
		if sub {
			t.subagents++
		}
		e, ok := saved[id]
		var msg string
		switch {
		case !ok:
			msg = fmt.Sprintf("session %s: delivery unknown", id)
			problems = append(problems, msg)
			t.problem = true
		case e.Closed:
			msg = fmt.Sprintf("session %s: closed, %d events acked", id, e.LastAck)
		case e.LastAck < e.LastSeq:
			msg = fmt.Sprintf("session %s: open, %d of %d events acked (the next run or attach sends the rest)", id, e.LastAck, e.LastSeq)
			problems = append(problems, msg)
			t.problem = true
		default:
			msg = fmt.Sprintf("session %s: open (the next run or attach resumes it), %d events acked", id, e.LastAck)
			if closes {
				problems = append(problems, msg)
				t.problem = true
			}
		}
		if ok {
			t.events += delivered(e, before[id])
			if !sub {
				t.closed = e.Closed
			}
		}
		s.line(msg)
	}
	var closing []string
	for _, root := range roots {
		if t := tallies[root]; !t.problem {
			closing = append(closing, closeLine(s.program, root, t.events, t.subagents, time.Since(began), t.closed))
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	problems = append(slices.Clone(s.serious), problems...)
	logPath, logErr := s.logPath, s.logErr
	for _, l := range closing {
		s.writeLog(stamped(l))
	}
	s.endLog()
	if logErr != nil {
		problems = append(problems, fmt.Sprintf("the status log %s could not be written: %v", logPath, logErr))
	}
	for _, msg := range closing {
		fmt.Fprintln(s.w, msg)
	}
	if len(problems) == 0 {
		return
	}
	for _, msg := range problems {
		fmt.Fprintln(s.w, msg)
	}
	if logPath != "" && logErr == nil {
		fmt.Fprintln(s.w, "details: "+logPath)
	}
}

// delivered is how many of now's events this run delivered: those acked
// since before, the same stream's state when the run started, or all of
// them on a stream the run started.
func delivered(now, before livestream.Saved) int64 {
	if before.StreamID == now.StreamID {
		return max(0, now.LastAck-before.LastAck)
	}
	return now.LastAck
}

// closeLine is the terminal's closing line for program's session id, which
// went well: what this run delivered (its subagents' included), in how long,
// and, when it is, that the stream is closed (one left open, for the next
// run or attach, is not said: that only confused).
func closeLine(program, id string, events, subagents int64, took time.Duration, closed bool) string {
	what := fmt.Sprintf("%d events", events)
	if events == 1 {
		what = "1 event"
	}
	switch subagents {
	case 0:
	case 1:
		what += " (1 subagent's included)"
	default:
		what += fmt.Sprintf(" (%d subagents' included)", subagents)
	}
	took = max(took.Round(time.Second), 0)
	if closed {
		return fmt.Sprintf("streamed %s:%s: %s delivered in %v; the stream is closed", program, id, what, took)
	}
	return fmt.Sprintf("stopped streaming %s:%s: %s delivered in %v", program, id, what, took)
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
