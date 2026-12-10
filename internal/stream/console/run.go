package console

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// RunConfig is the session host process of one console session.
type RunConfig struct {
	Names

	AgentName string // host/state's agent.name ("claude-code")
	// AgentVersion is the agent's version as the command found it (claude
	// --version): the status line's and host/state's until a turn reports
	// one.
	AgentVersion string
	Options      agentrun.Options
	Project      *agentrun.Checkout
	SessionID    string
	Driver       Driver
	// Follow streams the session's transcript, as the agent's passive
	// command does, until ctx ends or end is closed.
	Follow func(ctx context.Context, st *agentrun.LinkStarter, end <-chan struct{}) error
	// Refuse are the typed commands the console refuses, with their line.
	Refuse map[string]string
	// PageAllow are the typed slash commands the session's page may send
	// (lower case, with leading "/"); any other slash command from the
	// page is refused (fail-closed), except /exit which ends the session.
	PageAllow []string
	Status    *agentrun.Status
	// Handshake is the host's stdout: what StartHost reads.
	Handshake io.WriteCloser
	// StartPipe is the host's stdin, StartHost's pipe: its closing before a
	// terminal attached ends the host (nil: nothing to watch).
	StartPipe io.Reader
}

// How often a host retries the socket of a session whose previous host is
// finishing, and what it tells the terminal meanwhile.
const (
	socketRetryEvery   = 250 * time.Millisecond
	noticePreviousHost = "waiting for the session's previous host to finish"
)

// realClock is the host's clock outside tests.
type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// firstRegisterWait bounds the registration before the agent starts.
const firstRegisterWait = 20 * time.Second

// RunHost is the session host: it listens on the session's socket,
// streams the session, registers with entire-api (before the agent starts:
// a server without the console, another host or someone else's login
// refuses it there), starts the agent, says ready on its handshake, and
// runs the session until it ends.
func RunHost(ctx context.Context, c RunConfig) error {
	// Taken first: a SIGTERM while the host starts must not kill it with
	// the agent running unwatched.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, hostSignals...)
	defer signal.Stop(signals)
	if c.StartPipe != nil {
		go watchStartPipe(c.StartPipe, signals)
	}
	hs := &handshake{w: c.Handshake}
	logPath, _ := agentrun.RunLog(c.Project.Repo, c.Program, c.SessionID) //nolint:errcheck // only for the registry's entry; the host's stderr already goes there
	defer hs.fail(errors.New("the session host ended before it was ready"))
	machine := machineName()
	fail := func(f Failure) error {
		f.SessionID = c.SessionID
		hs.refuse(f)
		what, _ := f.Message(c.Names)
		return errors.New(what)
	}
	// The repo's redaction settings, before anything is sent: what the
	// host reports and the transcript stream redact with them. Settings
	// that can't be applied refuse the session rather than send with fewer
	// rules.
	redaction, err := ConfigureRedaction(ctx, c.Project.Repo, c.Status.Line)
	if err != nil {
		hs.fail(err)
		return err
	}
	started := time.Now()
	ln, socket, release, err := listen(ctx, c.SessionID)
	if errors.Is(err, errSocketHeld) {
		if answers(ctx, socket) { // its host runs here
			return fail(Failure{Kind: FailAlreadyRunning, Machine: machine})
		}
		// Not answering: a host whose session just ended still holds its
		// lock until its last calls went out (resuming right after /exit).
		ln, socket, release, err = listenWhenFree(ctx, c.SessionID, hostFinishWait, socketRetryEvery,
			func() { hs.notice(noticePreviousHost) }, func(socket string) bool { return answers(ctx, socket) })
		if errors.Is(err, errHostAnswers) { // another resume of the session took it meanwhile
			return fail(Failure{Kind: FailAlreadyRunning, Machine: machine})
		}
		if errors.Is(err, errSocketHeld) {
			err = fmt.Errorf("%w, but doesn't answer: stop that host, then try again", err)
		}
	}
	if err != nil {
		hs.fail(err)
		return err
	}
	defer release()
	defer ln.Close()
	if err := registerHost(hostEntry{Session: c.SessionID, Program: c.Program, Checkout: c.Project.Repo, Socket: socket,
		PID: os.Getpid(), Machine: machine, Started: started, Log: logPath}); err != nil {
		hs.fail(err)
		return err
	}
	defer unregisterHost(c.SessionID)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	hostID, err := livestream.NewID()
	if err != nil {
		err = fmt.Errorf("the host's id: %w", err)
		hs.fail(err)
		return err
	}
	var client *livestream.Client
	var running atomic.Pointer[host]
	var expiredAtStart, noLoginAtStart atomic.Bool
	lw := &loginWait{clock: realClock{}, ctx: ctx,
		probe: func(ctx context.Context, token string) error {
			return client.ProbeToken(ctx, c.SessionID, hostID, token)
		},
		delay: func(n int) time.Duration { return client.RetryDelay(n, 0) },
		expired: func(noLogin bool) {
			if h := running.Load(); h != nil {
				h.post(evLogin{expired: true, noLogin: noLogin})
			} else {
				noLoginAtStart.Store(noLogin)
				expiredAtStart.Store(true)
			}
		},
		back: func() {
			if h := running.Load(); h != nil {
				h.post(evLogin{expired: false})
			}
		},
	}
	s, err := agentrun.StartConsoleStreaming(ctx, c.Options, c.Project, c.SessionID, c.Status, "entire stream "+c.Program+" --console", redaction,
		func(inner livestream.Credentials) livestream.Credentials { lw.inner = inner; return lw })
	switch {
	case errors.Is(err, entireapi.ErrRepoNotOnboarded):
		return fail(Failure{Kind: FailRepoNotOnboarded})
	case errors.Is(err, entireapi.ErrNotLoggedIn):
		return fail(Failure{Kind: FailLoginExpired, NoLogin: true})
	case err != nil:
		hs.fail(err)
		return err
	}
	client = s.Client
	defer client.Close()

	ctl := webControl(false, "", false) // no poll yet: not_supported
	reg := livestream.HostRegister{HostID: hostID, Machine: sentMachine(machine),
		Agent: &livestream.HostAgent{Name: c.AgentName, Version: redactCut(c.AgentVersion, 128)}, Control: &ctl}
	registered, f, err := firstRegister(ctx, client, c.SessionID, reg)
	switch {
	case f != nil:
		return fail(*f)
	case err != nil && expiredAtStart.Load():
		return fail(Failure{Kind: FailLoginExpired, NoLogin: noLoginAtStart.Load()})
	case err != nil:
		hs.fail(err)
		return err
	}

	if err := endedBy(signals); err != nil { // before the agent starts
		hs.fail(err)
		return err
	}
	h := newHost(ctx, hostConfig{Names: c.Names, AgentName: c.AgentName, AgentVersion: c.AgentVersion, SessionID: c.SessionID, HostID: hostID, Machine: machine,
		Driver: c.Driver, API: client, Clock: realClock{}, Delay: client.RetryDelay, Refuse: c.Refuse, PageAllow: c.PageAllow, Log: c.Status.Line,
		Registered: registered, Checkout: c.Project.Repo})
	running.Store(h)
	queueCtx, stopQueue := context.WithCancel(context.WithoutCancel(ctx))
	defer stopQueue()
	if err := c.Driver.Start(h.onReport); err != nil {
		err = fmt.Errorf("start %s: %w", c.Program, err)
		hs.fail(err)
		return err
	}
	h.start(queueCtx)
	end := make(chan struct{})
	followed := make(chan error, 1)
	go func() { followed <- c.Follow(ctx, s.Starter, end) }()
	go func() {
		select {
		case sig := <-signals:
			h.post(evEnd{sig.String()})
		case <-h.ctx.Done():
		}
	}()
	go h.serve(ln)
	hs.ready(socket)

	h.run()
	_ = ln.Close() // no terminal attaches to an ended session
	close(end)     // the agent exited: the transcript's last lines, then its close
	if err := <-followed; err != nil {
		c.Status.Printf("console: %v", err)
	}
	if !h.calls.drain(drainBound) {
		c.Status.Line("console: the session's last calls to Entire did not all go out")
	}
	client.Close()
	c.Status.Summary(s.Starter.Started(), c.Project.Repo)
	return nil
}

// firstRegister registers the host before the agent starts. registered is
// false when the session isn't open on entire-api yet (a new session: its
// transcript stream opens it), which the host's queue retries. A refusal
// comes as f.
func firstRegister(ctx context.Context, api hostAPI, sessionID string, r livestream.HostRegister) (registered bool, f *Failure, err error) {
	ctx, cancel := context.WithTimeout(ctx, firstRegisterWait)
	defer cancel()
	_, err = api.RegisterHost(ctx, sessionID, r)
	he, _ := errors.AsType[*livestream.HostError](err)
	switch {
	case err == nil:
		return true, nil, nil
	case he != nil && he.Code == livestream.CodeNoLiveSession:
		return false, nil, nil
	case he != nil && he.Code == livestream.CodeAlreadyRunning:
		return false, &Failure{Kind: FailAlreadyRunning, Machine: or(he.Machine, "another machine")}, nil
	case he != nil && he.Code == livestream.CodeNotOwner:
		return false, &Failure{Kind: FailLoginExpired, NotOwner: true}, nil
	case he != nil && he.StatusCode == http.StatusForbidden:
		return false, nil, errNoPush
	case errors.Is(err, livestream.ErrRepoElsewhere):
		return false, nil, otherRegion(os.Getenv(agentrun.APIEnv) != "", os.Getenv(agentrun.RepoIDEnv) != "")
	case errors.Is(err, livestream.ErrConsoleUnsupported):
		return false, nil, errNoConsole
	}
	return false, nil, err
}

// otherRegion is what firstRegister says when the server's cell doesn't
// hold the repo, still after the target was asked of `entire repo view`
// again: the fix is the target's. With a local-development override set
// (ENTIRE_STREAM_API, ENTIRE_STREAM_REPO_ID), the override's; otherwise
// the login's (its context picks the region) and the entire CLI's (its
// `repo view` names the cell).
func otherRegion(api, repoID bool) error {
	const what = "This repository is served from another Entire region, not by the Entire server --console reached: "
	var fix string
	switch {
	case api && repoID:
		fix = agentrun.APIEnv + " and " + agentrun.RepoIDEnv + " are set: unset them, or set them to the repo's region and ID"
	case api:
		fix = agentrun.APIEnv + " is set: unset it, or set it to the repo's region"
	case repoID:
		fix = agentrun.RepoIDEnv + " is set: unset it, or set it to this repo's ID"
	default:
		fix = "check that your Entire login is for the repo's region (`entire login`; `--context NAME` or ENTIRE_CONTEXT picks the login), " +
			"and update the entire CLI so that `entire repo view --json` names the repo's region"
	}
	return errors.New(what + fix + ", then try again") // capitalized: printed as is, a sentence
}

// What firstRegister says of a refusal that isn't a failure of the
// catalogue: no push access to the repo (403 without not_owner), a server
// without the console's routes (a missing route: 404 without a code that
// isn't "not in this region", or 405).
var (
	errNoPush    = errors.New("your account can't push to this repo, so Entire refused this session: ask its owner for push access")
	errNoConsole = errors.New("--console needs a newer Entire server; stream without --console until it has one")
)

// machineName is this machine's name (at most 256 characters); what
// entire-api gets of it is sentMachine's.
func machineName() string {
	name, err := os.Hostname()
	if err != nil || name == "" {
		return "this machine"
	}
	return cutRunes(name, 256)
}

// sentMachine is machine as host/register's machine: redacted, then at
// most 256 characters.
func sentMachine(machine string) string {
	r, _ := redactText(machine)
	return cutRunes(r, 256)
}

// cutRunes is s cut to at most n characters.
func cutRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

// startPipeClosed is what ends a host whose start pipe closed before a
// terminal attached, in place of a signal.
type startPipeClosed struct{}

func (startPipeClosed) String() string { return "the command that started the host went away" }
func (startPipeClosed) Signal()        {}

// watchStartPipe reads the host's start pipe: the byte StartedHost.attached
// writes means a terminal attached, and the pipe's closing after it is the
// command leaving; its closing without it (or failing) ends the host, as a
// signal would, through signals.
func watchStartPipe(r io.Reader, signals chan<- os.Signal) {
	var b [1]byte
	if n, _ := r.Read(b[:]); n == 1 && b[0] == attachedByte { //nolint:errcheck // an error is the pipe's end too
		return
	}
	select {
	case signals <- startPipeClosed{}:
	default: // a signal is already waiting
	}
}

// endedBy is an error when a host signal came in (and takes it): the host
// was told to end before the agent started.
func endedBy(signals <-chan os.Signal) error {
	select {
	case sig := <-signals:
		return fmt.Errorf("the session host was ended (%s) before it started the agent", sig)
	default:
		return nil
	}
}
