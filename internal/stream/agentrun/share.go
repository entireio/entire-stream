package agentrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
)

// Public live share links: --share on the commands that stream, and
// entire stream share. The share's link is the whole capability: anyone
// with it watches the session, signed out, with only the redaction between
// the transcript and them.

// publicLinkPrefix starts the line that gives a session's public link.
const publicLinkPrefix = "Public link (anyone can watch): "

// shareWarning follows the first public link of a run, once.
const shareWarning = "Warning: anyone with this link can watch the session live, without signing in; redaction is the only filter."

// shareWait bounds how long a detached attach waits for its session's
// public link before it reports that it started (detachStartTimeout bounds
// the whole start).
const shareWait = 30 * time.Second

// sharer shares the root sessions a run streams, once the server acked
// each one's session.open, and tells the outcome (deliver).
type sharer struct {
	client  *livestream.Client
	creds   *entireapi.Resolver
	web     string // the ENTIRE_WEB_BASE_URL override, "" when unset
	program string // the agent's program, for the revoke hint ("claude")

	mu      sync.Mutex
	deliver func(id string, lines []string)
	warned  bool
}

// share waits for session id's session.open to be acked and shares the
// session, then delivers the lines that say how it went. It never stops
// the stream: a refusal is only told.
func (sh *sharer) share(id string) {
	ctx := context.Background() // AwaitOpen ends with the stream; Share is bounded
	var lines []string
	if err := sh.client.AwaitOpen(ctx, id); err != nil {
		lines = []string{fmt.Sprintf("Not shared publicly: session %s's stream ended before the server acknowledged it (%v)", id, err)}
	} else {
		lines = sh.create(ctx, id)
	}
	sh.mu.Lock()
	deliver := sh.deliver
	sh.mu.Unlock()
	deliver(id, lines)
}

// create shares session id and returns its link line, followed by the
// warning the first time, or the line saying why it isn't shared.
func (sh *sharer) create(ctx context.Context, id string) []string {
	share, err := sh.client.Share(ctx, id)
	if err != nil {
		return []string{shareRefusal(err, sh.program, id) + "; streaming goes on"}
	}
	apiURL, _, _ := sh.creds.Target(ctx) //nolint:errcheck // cached by the stream; "" leaves the link a path
	lines := []string{publicLinkPrefix + publicLink(apiURL, sh.web, share)}
	sh.mu.Lock()
	if !sh.warned {
		sh.warned = true
		lines = append(lines, shareWarning+" To revoke it: "+revokeHint(sh.program, id))
	}
	sh.mu.Unlock()
	return lines
}

// revokeHint is the command that revokes session id of program's share.
func revokeHint(program, id string) string {
	return "entire stream share --off " + program + ":" + id
}

// setDeliver replaces where the outcome of a share goes.
func (sh *sharer) setDeliver(deliver func(id string, lines []string)) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.deliver = deliver
}

// publicLink is share's link: its path on the web app's origin, as the live
// link picks it (webOrigin); with no known origin, the path and what sets
// one.
func publicLink(apiURL, web string, share livestream.Share) string {
	if origin := webOrigin(apiURL, web); origin != "" {
		return origin + share.Path()
	}
	return share.Path() + " (a path on this server's Entire web app; " + webURLEnv + " sets its origin)"
}

// shareRefusal says why session id of program wasn't shared, or its share
// not revoked, from err.
func shareRefusal(err error, program, id string) string {
	var re *livestream.ReadError
	switch {
	case errors.As(err, &re) && re.StatusCode == http.StatusConflict && (re.Code == livestream.CodePublicSharingDisabled || re.Message == livestream.CodePublicSharingDisabled):
		return "Not shared publicly: public sharing is off for this repo (a repo admin can allow it on Entire)"
	case errors.As(err, &re) && re.StatusCode == http.StatusNotFound:
		return fmt.Sprintf("Not shared publicly: the server has no live session %s of yours to share (or can't share live sessions yet)", id)
	default:
		return fmt.Sprintf("Not shared publicly: %v (to try again: entire stream share %s:%s)", err, program, id)
	}
}

// Announce writes lines to the session's log and, prefixed with "entire
// stream: ", to the terminal: the lines the user asked for (--share's
// link), which can't wait for the summary. Once the summary is written,
// they are dropped.
func (s *Status) Announce(lines []string) {
	for _, l := range lines {
		s.Line(l)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	for _, l := range lines {
		fmt.Fprintln(s.w, "entire stream: "+l)
	}
}

// ShareSession is entire stream share: it creates (or, with off, revokes)
// the public share of session id of program, which this checkout
// streamed, and prints the link (or that it is revoked) to out. The
// session's stream state must be in the checkout and name the checkout's
// repo: the share goes to the repo the checkout resolves now, never to a
// target read from the state file.
func ShareSession(ctx context.Context, o Options, project *Checkout, program, id string, off bool, out io.Writer) error {
	if strings.Contains(id, ":agent:") {
		return fmt.Errorf("%s:%s is a subagent: subagent sessions are not shared on their own", program, id)
	}
	saved, err := ReadSaved(project.Repo)
	if err != nil {
		return err
	}
	e, ok := saved[id]
	if !ok {
		return fmt.Errorf("session %s has not been streamed from this checkout: stream it first (entire stream %s:%s --share, or entire stream attach --share %s:%s)", id, program, id, program, id)
	}
	creds := newCredentials(o, project.Repo)
	if _, err := creds.Token(ctx); err != nil {
		return err //nolint:wrapcheck // its message says what to do
	}
	apiURL, repoID, err := creds.Target(ctx)
	if err != nil {
		return err //nolint:wrapcheck // as above
	}
	if e.RepoID != "" && !strings.EqualFold(e.RepoID, repoID) {
		return fmt.Errorf("session %s was streamed to repo %s, but this checkout streams to repo %s now: not shared", id, e.RepoID, repoID)
	}
	client := livestream.NewClient(livestream.Config{Credentials: creds})
	defer client.Close()
	if off {
		if err := client.Unshare(ctx, id); err != nil {
			return errors.New(strings.Replace(shareRefusal(err, program, id), "Not shared publicly", "Public link not revoked", 1))
		}
		fmt.Fprintf(out, "Public link of %s:%s revoked: it no longer opens the session, and viewers still watching are cut off shortly.\n", program, id)
		return nil
	}
	share, err := client.Share(ctx, id)
	if err != nil {
		return errors.New(shareRefusal(err, program, id))
	}
	fmt.Fprintln(out, publicLinkPrefix+publicLink(apiURL, os.Getenv(webURLEnv), share))
	fmt.Fprintln(out, shareWarning+" To revoke it: "+revokeHint(program, id))
	return nil
}

// logFile is the session's log, "" before it opened.
func (s *Status) logFile() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logPath
}
