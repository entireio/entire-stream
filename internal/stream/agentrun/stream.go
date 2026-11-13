// Package agentrun is what entire stream's agent commands (claude, pi,
// droid, cursor) share: the checkout and its state folder, the stream to
// entire-api (StartStreaming), running the agent in this terminal (Launch),
// attaching to a session already open (AttachSession), the status written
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

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// The local-development overrides of the stream target, from the
// environment only (the dispatcher forwards ENTIRE_* to plugins).
const (
	APIEnv    = "ENTIRE_STREAM_API"     // entire-api base URL instead of the repo's cell
	repoIDEnv = "ENTIRE_STREAM_REPO_ID" // repo ULID instead of the resolved one
)

// entireBin is the entire CLI that gives the token ('entire auth token')
// and the repo target ('entire repo view --json'), from PATH.
const entireBin = "entire"

// Streaming is what claude and attach stream with: the stream client and
// the starter that prints each session's link.
type Streaming struct {
	Client  *livestream.Client
	Starter *LinkStarter
	// edited is signalled (buffered, never blocking) when a session's
	// files.edited event is produced.
	edited chan struct{}
}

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
	if err := project.ensureExcluded(ctx, StreamsDir+"/session.json", ExcludeRule, "# Live stream state (entire-stream)"); err != nil {
		return nil, fmt.Errorf("keep %s out of git: %w", StateDir, err)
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
	if apiURL != "" {
		status.Printf("streaming %s sessions of %s to %s (repo %s); secrets redacted (built-in rules; the repo's redaction settings are not applied yet)", status.agent, project.Repo, apiURL, repoID)
	}
	edited := make(chan struct{}, 1)
	starter := &LinkStarter{
		Starter: sessionsource.NewStarter(client, sessionsource.Options{
			CLIVersion:    cliVersion(ctx, creds, status.Line),
			StreamVersion: Version(),
			Report:        func(msg string) { status.Line(status.agent + " " + msg) },
			// A signal waiting already covers this one: the heads-up asks
			// once after the latest.
			Edited: func(string) {
				select {
				case edited <- struct{}{}:
				default:
				}
			},
		}),
		link: func(id string) {
			_ = status.toSessionLog(project.Repo, id) //nolint:errcheck // a new Pi or Droid session's log, now that its ID is known; else the lines stay kept
			status.Line(liveLink(id, apiURL, repoID))
		},
	}
	return &Streaming{Client: client, Starter: starter, edited: edited}, nil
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
// starts, so a missing login, an unknown repo or a refused API URL fails at
// once. Other
// failures (entire or the network briefly failing) are only reported: the
// client retries them.
func checkCredentials(ctx context.Context, creds *entireapi.Resolver, status *Status) (apiURL, repoID string, err error) {
	if _, err := creds.Token(ctx); errors.Is(err, entireapi.ErrNotLoggedIn) {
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
	mu   sync.Mutex
	ids  []string

	// watched is the session whose stream's end ends the command (attach),
	// and ended gets that end once: why the stream stopped, or nil when
	// it finished (watch).
	watched string
	ended   chan error
}

// watch makes the end of session id's stream (other than a Stop) a value
// of the returned channel: nil when the stream finished, else why it
// stopped. Call it before any Start.
func (s *LinkStarter) watch(id string) <-chan error {
	s.watched, s.ended = id, make(chan error, 1)
	return s.ended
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
	if t.SessionID == s.watched {
		if d, ok := sess.(interface{ Done() <-chan struct{} }); ok {
			go func() {
				<-d.Done()
				// The stream ended: Flush returns why at once, wrapped with
				// the session (which the command's error names itself).
				err := sess.Flush(context.WithoutCancel(ctx))
				if u := errors.Unwrap(err); u != nil {
					err = u
				}
				if !errors.Is(err, livestream.ErrStopped) {
					select {
					case s.ended <- err:
					default:
					}
				}
			}()
		}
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
