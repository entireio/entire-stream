// Command live-session-fake plays a scripted agent session into entire-api's
// v0 live-session ingest, so entire.io's live viewer can be built and tried
// without a real agent. Each run creates a new session.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"sort"
	"strings"
	"time"
)

func main() {
	api := flag.String("api", "http://localhost:8082", "entire-api base URL")
	repoID := flag.String("repo-id", "", "the repo's id in entire-api, a ULID (required)")
	repoSlug := flag.String("repo-slug", "", "forge/project/repo, only to print the viewer URL")
	web := flag.String("web", "http://localhost:5173", "entire.io base URL for the printed viewer URL")
	token := flag.String("token", "", "bearer token (default: the output of 'entire auth token')")
	name := flag.String("scenario", "basic", "scenario: "+strings.Join(scenarioNames(), ", "))
	model := flag.String("model", defaultModel, "model id sent in session.open")
	speed := flag.Float64("speed", 1, "pacing multiplier: 2 plays twice as fast")
	flag.Parse()
	script, ok := scenarios[*name]
	switch {
	case !ok:
		usageError(fmt.Sprintf("unknown --scenario %q; want one of %s", *name, strings.Join(scenarioNames(), ", ")))
	case *speed <= 0:
		usageError(fmt.Sprintf("--speed must be above 0, got %v", *speed))
	case *repoID == "":
		usageError("--repo-id is required")
	case flag.NArg() > 0:
		usageError(fmt.Sprintf("unexpected arguments %q", flag.Args()))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *token == "" {
		t, err := entireAuthToken(ctx)
		if err != nil {
			fail(err)
		}
		*token = t
	}
	r := &runner{
		ctx: ctx, api: *api, repoID: *repoID, token: *token, model: *model,
		client: &http.Client{Timeout: 30 * time.Second},
		out:    os.Stdout,
		now:    time.Now,
		sleep: func(d time.Duration) {
			t := time.NewTimer(time.Duration(float64(d) / *speed))
			defer t.Stop()
			select {
			case <-t.C:
			case <-ctx.Done():
			}
		},
	}
	if *repoSlug != "" {
		r.viewerBase = strings.TrimRight(*web, "/") + "/" + strings.Trim(*repoSlug, "/") + "/live/"
	}
	id, err := newULID(time.Now(), rand.Reader)
	if err != nil {
		fail(err)
	}
	if err := r.run("fake-"+strings.ToLower(id), "", script); err != nil {
		fail(err)
	}
}

func usageError(problem string) {
	fmt.Fprintln(os.Stderr, "live-session-fake:", problem)
	fmt.Fprintln(os.Stderr, "usage: live-session-fake --repo-id ULID [--scenario NAME] [--speed N] [--repo-slug forge/project/repo]")
	flag.PrintDefaults()
	os.Exit(2)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "live-session-fake:", err)
	os.Exit(1)
}

func scenarioNames() []string {
	names := make([]string, 0, len(scenarios))
	for n := range scenarios {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func entireAuthToken(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, "entire", "auth", "token").Output()
	if err != nil {
		return "", fmt.Errorf("entire auth token: %w (log in with `entire login`, or pass --token)", err)
	}
	token := strings.TrimSpace(string(out))
	if token == "" {
		return "", errors.New("entire auth token printed nothing; pass --token")
	}
	return token, nil
}

// runner plays sessions against entire-api, each on a new stream.
type runner struct {
	ctx        context.Context
	api        string
	repoID     string
	token      string
	model      string
	client     *http.Client
	out        io.Writer
	now        func() time.Time
	sleep      func(time.Duration)
	viewerBase string // "" unless --repo-slug is set
}

func (r *runner) run(sessionID, parent string, script scenario) error {
	streamID, err := newULID(r.now(), rand.Reader)
	if err != nil {
		return err
	}
	fmt.Fprintf(r.out, "session %s (stream %s)\n", sessionID, streamID)
	if r.viewerBase != "" {
		fmt.Fprintf(r.out, "  viewer: %s%s\n", r.viewerBase, sessionID)
	}
	snd := &sender{client: r.client, url: r.eventsURL(sessionID, streamID), token: r.token, out: r.out}
	s := &session{
		id: sessionID, parent: parent, model: r.model, now: r.now, sleep: r.sleep,
		send:  func(b []event) error { return snd.send(r.ctx, b) },
		child: r.run,
	}
	err = play(s, script)
	if err != nil && r.ctx.Err() != nil {
		return errors.Join(err, r.detach(snd, s))
	}
	return err
}

// detachTimeout bounds the session.close sent after an interrupt.
const detachTimeout = 2 * time.Second

// detach closes an interrupted session as detached, so the viewer's list
// drops it instead of waiting for the server's idle timeout. A subagent's
// run detaches its own stream before its parent's does.
func (r *runner) detach(snd *sender, s *session) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), detachTimeout)
	defer cancel()
	var batch []event
	// Unless the interrupted batch already held the close, add one; send
	// also resends whatever was not acked.
	if n := len(snd.events); n == 0 || snd.events[n-1].Kind != kindClose {
		batch = []event{{Seq: s.seq + 1, TS: s.ts(), Kind: kindClose, Body: map[string]any{"reason": "detached"}}}
	}
	fmt.Fprintf(r.out, "session %s interrupted; closing it as detached\n", s.id)
	if err := snd.send(ctx, batch); err != nil {
		return fmt.Errorf("close %s as detached: %w", s.id, err)
	}
	return nil
}

func (r *runner) eventsURL(sessionID, streamID string) string {
	return fmt.Sprintf("%s/api/v0/repos/%s/stream/sessions/%s/streams/%s/events",
		strings.TrimRight(r.api, "/"), url.PathEscape(r.repoID), url.PathEscape(sessionID), streamID)
}
