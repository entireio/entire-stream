// Command live-session-fake plays a scripted agent session into entire-api's
// live-session ingest, so entire.io's live viewer can be built and tried
// without a real agent. The scripts send what the Claude stream does not yet:
// turn.start and turn.end, replies growing a few words at a time, and drop
// records (a Pi branch move). Each run creates a new session.
//
//	live-session-fake --context localhost:8180 --api http://localhost:8082 \
//	    --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --repo-slug et/dev/live-demo --scenario tools
//
// A scenario is written down in full before anything is sent, and played as a
// livestream.Source that hands out each event once it is due; livestream
// delivers it (seq, acks, resends, backoff) and entireapi gives the token and
// target, as for `entire stream`. Ctrl-C closes every open session as
// detached.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
)

// options are the command's flags.
type options struct {
	api      string
	repoID   string
	context  string
	entire   string
	repoSlug string
	web      string
	scenario string
	model    string
	speed    float64
}

const (
	// flushDelay is livestream's batching delay: short, so each piece of a
	// reply reaches the viewer about when it is due.
	flushDelay = 20 * time.Millisecond
	// detachTimeout bounds the wait for the acks of the closes sent after
	// an interrupt.
	detachTimeout = 5 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "live-session-fake:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("live-session-fake", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.api, "api", "http://localhost:8082", "entire-api base `URL` (empty: from `entire repo view --json`)")
	fs.StringVar(&o.repoID, "repo-id", "", "repo `ULID` (empty: from `entire repo view --json` in the current directory)")
	fs.StringVar(&o.context, "context", "", "entire CLI login context `NAME` (empty: the active one)")
	fs.StringVar(&o.entire, "entire", "entire", "the entire CLI `BIN` that gives the token (and the target without --api and --repo-id)")
	fs.StringVar(&o.repoSlug, "repo-slug", "", "`forge/project/repo`, only to print the viewer URL")
	fs.StringVar(&o.web, "web", "http://localhost:5173", "entire.io base `URL` for the printed viewer URL")
	fs.StringVar(&o.scenario, "scenario", "basic", "`NAME` of the script: "+strings.Join(scenarioNames(), ", "))
	fs.StringVar(&o.model, "model", defaultModel, "model `ID` sent in session.open")
	fs.Float64Var(&o.speed, "speed", 1, "pacing multiplier: 2 plays twice as fast")
	if err := fs.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag already printed the error; ErrHelp must stay recognizable
	}
	switch {
	case fs.NArg() > 0:
		return o, fmt.Errorf("unexpected arguments: %v", fs.Args())
	case scenarios[o.scenario] == nil:
		return o, fmt.Errorf("unknown --scenario %q; want one of %s", o.scenario, strings.Join(scenarioNames(), ", "))
	case !(o.speed > 0) || math.IsInf(o.speed, 1):
		return o, fmt.Errorf("--speed must be a finite number above 0, got %v", o.speed)
	}
	return o, nil
}

func scenarioNames() []string {
	names := make([]string, 0, len(scenarios))
	for n := range scenarios {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("current directory: %w", err)
	}
	logf := func(format string, args ...any) {
		fmt.Fprintf(stdout, "%s "+format+"\n", append([]any{time.Now().Format("15:04:05.000")}, args...)...)
	}
	client := livestream.NewClient(livestream.Config{
		Credentials: entireapi.New(o.entire, o.context, cwd, entireapi.WithAPIURL(o.api), entireapi.WithRepoID(o.repoID)),
		Report:      func(line string) { logf("%s", line) },
		FlushDelay:  flushDelay,
	})
	defer client.Close()

	start := time.Now()
	id := "fake-" + start.UTC().Format("20060102-150405.000")
	sessions := write(id, o.model, version(), start, o.speed, scenarios[o.scenario])
	srcs := make([]*source, len(sessions))
	streams := make([]*livestream.Stream, len(sessions))
	for i, s := range sessions {
		srcs[i] = newSource(s, time.Now)
		if streams[i], err = client.Open(ctx, s.id, srcs[i]); err != nil {
			return fmt.Errorf("start the stream: %w", err)
		}
		logf("session %s (%d events, %s)", s.id, len(s.steps), s.at.Round(time.Millisecond))
		if o.repoSlug != "" {
			logf("  viewer: %s/%s/live/%s", strings.TrimRight(o.web, "/"), strings.Trim(o.repoSlug, "/"), s.id)
		}
	}

	for _, st := range streams {
		select {
		case <-st.Done():
		case <-ctx.Done():
			return detach(sessions, srcs, streams, logf)
		}
	}
	var errs []error
	for i, st := range streams {
		// The stream is done: Flush returns why it ended (nil: close acked).
		if err := st.Flush(context.Background()); err != nil {
			errs = append(errs, fmt.Errorf("session %s: %w", sessions[i].id, err))
		}
	}
	if len(errs) == 0 {
		logf("every session closed and acked")
	}
	return errors.Join(errs...)
}

// detach closes every session that opened as detached and waits a bounded
// time for the acks.
func detach(sessions []*session, srcs []*source, streams []*livestream.Stream, logf func(string, ...any)) error {
	ctx, cancel := context.WithTimeout(context.Background(), detachTimeout)
	defer cancel()
	errs := []error{errors.New("interrupted")}
	for i, src := range srcs {
		reason := src.detach()
		if reason == "" {
			continue
		}
		if err := streams[i].Flush(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close %s as %s: %w", sessions[i].id, reason, err))
			continue
		}
		logf("session %s closed as %s and acked", sessions[i].id, reason)
	}
	return errors.Join(errs...)
}

func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return "live-session-fake " + info.Main.Version
	}
	return "live-session-fake (devel)"
}
