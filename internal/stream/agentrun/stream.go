// Package agentrun is what entire stream's agent commands (claude, pi,
// droid, cursor) share: the checkout and its state folder, the stream to
// entire-api (StartStreaming), running the agent in this terminal (Launch),
// the status written
// to each session's log and the summary (Status), and the build's version.
// It knows no agent: each agent's command gives it its names, its session
// and how to follow it.
package agentrun

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The local-development overrides of the stream target, from the
// environment only (the dispatcher forwards ENTIRE_* to plugins).
const (
	APIEnv    = "ENTIRE_STREAM_API"     // entire-api base URL instead of the repo's cell
	repoIDEnv = "ENTIRE_STREAM_REPO_ID" // repo ULID instead of the resolved one
	webURLEnv = "ENTIRE_WEB_BASE_URL"   // web app origin instead of the API host's site
)

// entireBin is the entire CLI that gives the token ('entire auth token')
// and the repo target ('entire repo view --json'), from PATH.
const entireBin = "entire"

// Streaming is what the agent commands stream with: the stream client and
// the starter that prints each session's link.
type Streaming struct {
	Client  *livestream.Client
	Starter *LinkStarter
	link    func(string) string
}

// Link is the live link line for session id.
func (s *Streaming) Link(id string) string { return s.link(id) }

// StartStreaming prepares the state directory (kept out of git), checks
// the credentials, opens the stream client on the state directory for the
// sessions of status's agent and claims session id, so a session
// another observer streams is refused before anything starts. An empty id
// (a new Pi session, whose ID comes from its file) claims nothing yet: its
// stream claims it when it opens. The caller closes the client.
// command is who streams, as the lock file of a session claimed says (e.g.
// "entire stream claude"); a session another run streams fails with a
// *SessionStreamedError, before the credentials are checked, its detail in
// the session's log.
func StartStreaming(ctx context.Context, o Options, project *Checkout, id string, status *Status, command string) (*Streaming, error) {
	if err := ensureStateDir(project.Repo); err != nil {
		return nil, err
	}
	if err := project.ExcludeState(ctx); err != nil {
		return nil, err
	}
	redactionStatus, err := ConfigureRedaction(ctx, entireBin, project.Repo, status.Line)
	if err != nil {
		return nil, fmt.Errorf("start the live stream: %w", err)
	}
	creds := newCredentials(o, project.Repo)
	client := livestream.NewClient(livestream.Config{
		Credentials: creds,
		StateDir:    filepath.Join(project.Repo, StreamsDir),
		Holder:      command,
		Version:     Version(),
		Report:      status.Line,
	})
	if err := client.Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("start the live stream: %w", err)
	}
	if id != "" {
		if err := client.Claim(id); err != nil {
			client.Close()
			if errors.Is(err, livestream.ErrSessionLocked) {
				return nil, status.refused(project.Repo, id, err)
			}
			return nil, fmt.Errorf("start the live stream: %w", err)
		}
	}
	status.baseline(project.Repo)
	apiURL, repoID, err := checkCredentials(ctx, creds, status)
	if err != nil {
		client.Close()
		return nil, err
	}
	var repo string
	if apiURL != "" {
		repo, _ = creds.Repo(ctx) //nolint:errcheck // best effort: Target already cached it; empty falls back to the API URL
		status.Printf("streaming %s sessions of %s to %s (repo %s); secrets redacted (%s)", status.agent, project.Repo, apiURL, repoID, redactionStatus.Summary())
	}
	lt := linkTarget{apiURL: apiURL, repoID: repoID, repo: repo, web: os.Getenv(webURLEnv)}
	starter := &LinkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{
			CLIVersion:    cliVersion(ctx, creds, status.Line),
			StreamVersion: Version(),
			Report:        func(msg string) { status.Line(status.agent + " " + msg) },
		}),
		link: func(id string) {
			_ = status.toSessionLog(project.Repo, id) //nolint:errcheck // a new Pi or Droid session's log, now that its ID is known; else the lines stay kept
			status.Line(liveLink(id, lt))
		},
	}
	return &Streaming{
		Client:  client,
		Starter: starter,
		link:    func(id string) string { return liveLink(id, lt) },
	}, nil
}

// newCredentials is the token and target of checkout repo, for login
// o.Context, with the local-development overrides of the environment.
func newCredentials(o Options, repo string) *entireapi.Resolver {
	var opts []entireapi.Option
	if api := os.Getenv(APIEnv); api != "" {
		opts = append(opts, entireapi.WithAPIURL(api))
	}
	if repoID := os.Getenv(repoIDEnv); repoID != "" {
		opts = append(opts, entireapi.WithRepoID(repoID))
	}
	return entireapi.New(entireBin, o.Context, repo, opts...)
}

// SessionStreamedError is the command's error when the session it would
// stream is already streamed by another run on the checkout (it holds the
// session's stream state lock): which run, when it is known, and what to do.
// Err is the refusal itself, a *livestream.LockedError with the lock file
// (errors.Is finds livestream.ErrSessionLocked); it goes to the session's
// log, not to the terminal.
type SessionStreamedError struct {
	SessionID string
	Holder    livestream.Holder // the run streaming it; zero when unknown
	Err       error
}

// Error is short: the session, the pid streaming it when known, and what
// to do; the holder's command and since when are in Holder and the log.
func (e *SessionStreamedError) Error() string {
	msg := "session " + e.SessionID + " is already being streamed"
	if e.Holder.PID > 0 {
		msg += fmt.Sprintf(" by pid %d", e.Holder.PID)
	}
	return msg + ": stop that one first, or stream another session"
}

func (e *SessionStreamedError) Unwrap() error { return e.Err }

// refused is the *SessionStreamedError for session id, which err (Claim's
// ErrSessionLocked) refused, naming the run that holds it while that run is
// still running; err, the whole refusal, goes to the session's log with the
// lines so far, and the log ends.
func (s *Status) refused(repo, id string, err error) error {
	e := &SessionStreamedError{SessionID: id, Err: err}
	if le, ok := errors.AsType[*livestream.LockedError](err); ok && processRunning(le.Holder.PID) {
		e.Holder = le.Holder
	}
	s.Printf("not streaming: %v", err)
	_ = s.toSessionLog(repo, id) //nolint:errcheck // best effort: the error says what matters
	s.mu.Lock()
	s.endLog()
	s.mu.Unlock()
	return e
}

// checkCredentials gets the token and the target once before anything
// starts, so a missing login, a login context that isn't saved, an unknown
// repo or a refused API URL fails at once. Other
// failures (entire or the network briefly failing) are only reported: the
// client retries them.
func checkCredentials(ctx context.Context, creds *entireapi.Resolver, status *Status) (apiURL, repoID string, err error) {
	if _, err := creds.Token(ctx); errors.Is(err, entireapi.ErrNotLoggedIn) || errors.Is(err, entireapi.ErrUnknownContext) {
		return "", "", err //nolint:wrapcheck // its message says what to do
	} else if err != nil {
		status.Printf("cannot get a token yet (retrying while streaming): %v", err)
	}
	apiURL, repoID, err = creds.Target(ctx)
	if errors.Is(err, entireapi.ErrRepoNotOnboarded) || errors.Is(err, entireapi.ErrAPIURLRefused) {
		return "", "", err //nolint:wrapcheck // as above
	} else if err != nil {
		status.Printf("cannot resolve the stream target yet (retrying while streaming): %v", err)
	}
	return apiURL, repoID, nil
}

// LinkStarter prints a session's live link the first time it starts and
// remembers the sessions started, in order, for the summary.
type LinkStarter struct {
	*sessionsource.Starter

	link func(sessionID string)
	// delivered, when set before the follow starts, is called once, when the
	// server has acked the content session deliverID had when one of its
	// Starts returned (that Start's Flush returned nil). A stream stopped
	// first reports nothing; a later Start of the same session (an agent's
	// restart of its stream) tries again until one is acked. Content acked
	// by an earlier run counts: a resumed session with nothing new is
	// reported without a request.
	deliverID string
	delivered func()
	// failed, if set, is called when that Flush finds the stream ended
	// for good before the server acked its content so far (refused,
	// unauthorized, the transcript unreadable), with why; never for a
	// stop by the run or by the agent restarting its stream (ErrStopped).
	failed   func(error)
	reported atomic.Bool
	mu       sync.Mutex
	ids      []string
}

// Started returns the IDs of the sessions Started so far.
func (s *LinkStarter) Started() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ids)
}

// Start starts t and prints its link once.
func (s *LinkStarter) Start(ctx context.Context, t sessionsource.Transcript) (sessionsource.Session, error) {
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
	if s.delivered != nil && t.SessionID == s.deliverID && !s.reported.Load() {
		go func() {
			err := sess.Flush(ctx)
			switch {
			case err == nil:
				if s.reported.CompareAndSwap(false, true) {
					s.delivered()
				}
			case ctx.Err() != nil, errors.Is(err, livestream.ErrStopped):
				// Stopped: by the run, or by the agent restarting its
				// stream (the next Start tries again).
			case s.failed != nil && !s.reported.Load():
				s.failed(err)
			}
		}()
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
