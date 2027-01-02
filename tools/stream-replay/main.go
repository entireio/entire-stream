// Command stream-replay streams a Claude (or, with --agent pi, droid, cursor,
// codex, opencode or devin, a Pi, Factory AI Droid, Cursor, Codex, OpenCode or Devin)
// transcript file to entire-api's live-session ingest as if the agent were
// writing it: it copies the transcript into a working file line by line at
// a steady pace and streams that file through sessionsource and livestream,
// with the token and repo target from the entire CLI (entireapi). It is a developer tool for
// checking the stream against a real server (plan phase 4) and has no
// agent, hooks or file watching.
//
//	stream-replay --transcript internal/sessionsource/testdata/claude_full2.jsonl \
//	    --context localhost:8180 --api http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0
//
// After the last line it closes the session (session.close), waits a bounded
// time for the acks and exits. --stop-after N exits without closing once the
// working file has N lines; running again with --resume and the same --work
// keeps appending to that file and resumes the same stream from the state
// file. --check replays nothing: it compares the session's snapshot on the
// server with the transcript (the rules are in docs/specs/claude-stream.md,
// "When a snapshot matches a transcript").
//
// A stream the server refused for good is reported when it happens, but the
// replay keeps appending until the end and fails at the final flush.
//
// With the hidden flag --outage-proxy ADDR it runs only a TCP proxy from ADDR
// to --api's host instead, for simulating an outage without touching the
// server: SIGUSR1 drops every connection and refuses new ones, SIGUSR2 lets
// them through again. Point a replay's --api at the proxy.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/devin"
	"github.com/entireio/entire-stream/internal/entireapi"
	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/opencode"
	"github.com/entireio/entire-stream/internal/sessionsource"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// agent is what --agent selects: the transcript's adapter, the agent name
// session.open carries, and the agent label of transcript.Convert's lines.
type agent struct {
	name    string
	label   string // "" when Convert doesn't know the agent: no --check
	adapter func() sessionsource.Adapter
	// export, if set, turns the transcript into what transcript.Convert
	// reads (an OpenCode session log into the export it holds).
	export func([]byte) []byte
}

var agents = map[string]agent{
	// A Claude transcript is read as entire stream claude reads it: a prompt
	// Claude took mid-turn (a queued_command attachment) is a user message.
	"claude": {name: "Claude Code", label: "claude-code", adapter: claude.NewAdapter, export: claude.Export},
	"pi":     {name: "Pi", label: "pi", adapter: func() sessionsource.Adapter { return transcript.NewPiAdapter() }},
	"droid":  {name: "Factory AI Droid", label: "factoryai-droid", adapter: func() sessionsource.Adapter { return transcript.NewDroidAdapter() }},
	"cursor": {name: "Cursor", label: "cursor", adapter: func() sessionsource.Adapter { return transcript.NewCursorAdapter() }},
	// A Codex session's saved rollout (sessions/<y>/<m>/<d>/rollout-…-<id>.jsonl),
	// read as `entire stream codex` reads it.
	// A subagent's rollout takes the response_item path: parseFlags then
	// picks that adapter, as entire stream codex does (codexAdapter).
	codexAgent: {name: "Codex", label: codexAgent, adapter: func() sessionsource.Adapter { return transcript.NewCodexRolloutAdapter() }},
	// An OpenCode transcript is entire stream's session log
	// (.entire/tmp/opencode/<id>.redacted.jsonl), not an export.
	"opencode": {name: opencode.AgentName, label: "opencode", adapter: opencode.NewAdapter, export: opencode.LogExport},
	// A Devin transcript is entire stream's session log too
	// (.entire/tmp/devin/<id>.redacted.jsonl).
	"devin": {name: devin.AgentName, adapter: devin.NewAdapter},
}

// codexAgent is --agent codex, also the CLI's label for Codex lines.
const codexAgent = "codex"

// agentHelp is --agent's help.
const agentHelp = "the transcript's `AGENT`: claude, pi, droid, cursor, codex, opencode or devin. For codex the transcript is a " +
	"session's or a subagent's saved rollout, read as entire stream codex streams it (a subagent's, by its session_meta, " +
	"on the response_item path; stream it with --parent <root> and --session <root>:agent:<thread>); for opencode, entire stream's session log " +
	"(.entire/tmp/opencode/<id>.redacted.jsonl); for devin the same (.entire/tmp/devin/<id>.redacted.jsonl), without --check"

// options are the command's flags.
type options struct {
	agent        agent
	transcript   string   // the first --transcript
	transcripts  fileList // every --transcript, in order
	work         string
	session      string
	state        string
	api          string
	repoID       string
	context      string
	entire       string
	parent       string
	interval     time.Duration
	stopAfter    int
	resume       bool
	flushTimeout time.Duration
	outageProxy  string
	check        bool
	expectOpen   bool
}

// hiddenFlags are left out of -h.
var hiddenFlags = map[string]bool{"outage-proxy": true}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "stream-replay:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("stream-replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	agentName := fs.String("agent", "claude", agentHelp)
	fs.Var(&o.transcripts, "transcript", "transcript `FILE` to replay (required); for --agent codex, repeat it for a resumed "+
		"session's continuation files in order (rollout-…-<id>.jsonl, then each rollout-…-<id>_<window>.jsonl): their lines are read as one transcript, as entire stream codex streams them")
	fs.StringVar(&o.work, "work", "", "working transcript `FILE` the replay appends to (default: a new temporary directory); required with --resume")
	fs.StringVar(&o.session, "session", "", "session `ID` to stream as (default: replay-<time>)")
	fs.StringVar(&o.state, "state", "", "stream state `DIR` (default: streams next to the working file)")
	fs.StringVar(&o.api, "api", "http://localhost:8082", "entire-api base `URL` (empty: from `entire repo view --json`)")
	fs.StringVar(&o.repoID, "repo-id", "", "repo `ULID` (empty: from `entire repo view --json` in the current directory)")
	fs.StringVar(&o.context, "context", "", "entire CLI login context `NAME` (empty: the active one)")
	fs.StringVar(&o.entire, "entire", "entire", "the entire CLI `BIN` that gives the token (and the target without --api and --repo-id)")
	fs.StringVar(&o.parent, "parent", "", "stream as a subagent of parent `SESSION`")
	fs.DurationVar(&o.interval, "interval", 200*time.Millisecond, "pause between appended lines")
	fs.IntVar(&o.stopAfter, "stop-after", 0, "exit without closing the session once the working file has `N` lines (0: replay everything)")
	fs.BoolVar(&o.resume, "resume", false, "keep appending to the existing --work file instead of starting it over")
	fs.DurationVar(&o.flushTimeout, "flush-timeout", 30*time.Second, "how long to wait for the final acks")
	fs.BoolVar(&o.check, "check", false, "replay nothing: compare --session's snapshot on the server with transcript.Convert of --transcript")
	fs.BoolVar(&o.expectOpen, "expect-open", false, "with --check: the session is still open (no session.close yet)")
	fs.StringVar(&o.outageProxy, "outage-proxy", "", "run only an outage proxy listening on `ADDR`, forwarding to --api's host")
	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: stream-replay --transcript FILE [flags]\n\n"+
			"Replays a Claude, Pi, Droid, Cursor or Codex transcript into a working file line by line and streams it\n"+
			"to entire-api's live-session ingest, imitating a live session.\n\nFlags:\n")
		fs.VisitAll(func(f *flag.Flag) {
			if hiddenFlags[f.Name] {
				return
			}
			name, usage := flag.UnquoteUsage(f)
			fmt.Fprintf(stderr, "  --%s\n    \t%s", strings.TrimSpace(f.Name+" "+name), usage)
			if f.DefValue != "" && f.DefValue != "0" && f.DefValue != "false" {
				fmt.Fprintf(stderr, " (default %q)", f.DefValue)
			}
			fmt.Fprintln(stderr)
		})
	}
	if err := fs.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag already printed the error; ErrHelp must stay recognizable
	}
	if len(o.transcripts) > 0 {
		o.transcript = o.transcripts[0]
	}
	var known bool
	if o.agent, known = agents[*agentName]; !known {
		return o, fmt.Errorf("--agent %q: want claude, pi, droid, cursor, codex, opencode or devin", *agentName)
	}
	switch {
	case fs.NArg() > 0:
		return o, fmt.Errorf("unexpected arguments: %v", fs.Args())
	case o.outageProxy != "":
		return o, nil
	case len(o.transcripts) > 1 && *agentName != codexAgent:
		return o, errors.New("--transcript is given once, except for --agent codex (a session's continuation files)")
	case o.transcript == "":
		return o, errors.New("--transcript is required (see -h)")
	case o.check && o.session == "":
		return o, errors.New("--check needs the --session to compare")
	case o.check && o.agent.label == "":
		return o, fmt.Errorf("--check can't compare a %s session: the Entire CLI converts none yet", o.agent.name)
	case o.resume && (o.work == "" || o.session == ""):
		return o, errors.New("--resume needs the --work file and --session of the run it continues")
	case o.stopAfter < 0:
		return o, errors.New("--stop-after must not be negative")
	}
	if *agentName == codexAgent {
		// A subagent's rollout takes another path than a session's: the
		// adapter is the one entire stream codex picks for it.
		adapter, err := codexAdapter(o.transcript)
		if err != nil {
			return o, err
		}
		o.agent.adapter = adapter
	}
	return o, nil
}

// codexAdapter is the adapter entire stream codex streams the saved rollout
// at path with (codex.RolloutAdapter, by its session_meta).
func codexAdapter(path string) (func() sessionsource.Adapter, error) {
	f, err := os.Open(path) //nolint:gosec // the user's own --transcript
	if err != nil {
		return nil, fmt.Errorf("--transcript: %w", err)
	}
	defer f.Close()
	adapter, err := codex.RolloutAdapter(f)
	if err != nil {
		return nil, fmt.Errorf("--transcript %s: %w", path, err)
	}
	return adapter, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	if o.outageProxy != "" {
		return runOutageProxy(ctx, o.outageProxy, o.api, stdout)
	}
	if o.check {
		cwd, err := os.Getwd()
		if err != nil {
			return fmt.Errorf("current directory: %w", err)
		}
		if _, err := agentrun.ConfigureRedaction(ctx, o.entire, cwd, func(line string) { fmt.Fprintln(stderr, line) }); err != nil {
			return err
		}
		return checkSnapshot(ctx, o, resolver(o, cwd), stdout)
	}
	return replay(ctx, o, stdout)
}

// fileList is a repeatable flag's files.
type fileList []string

func (l *fileList) String() string { return strings.Join(*l, ",") }

func (l *fileList) Set(v string) error {
	*l = append(*l, v)
	return nil
}

// source is the transcript to replay: the one file as it is, or several
// files' complete lines, in order.
func (o options) source() ([]byte, error) {
	if len(o.transcripts) == 1 {
		src, err := os.ReadFile(o.transcript)
		if err != nil {
			return nil, fmt.Errorf("read the transcript: %w", err)
		}
		return src, nil
	}
	return readTranscripts(o.transcripts)
}

// replay streams o.transcript through a working file.
func replay(ctx context.Context, o options, out io.Writer) error {
	src, err := o.source()
	if err != nil {
		return err
	}
	lines := splitLines(src)
	if o.session == "" {
		o.session = "replay-" + time.Now().UTC().Format("20060102-150405.000")
	}
	work, done, err := openWork(o, src)
	if err != nil {
		return err
	}
	defer work.Close()
	if o.state == "" {
		o.state = filepath.Join(filepath.Dir(work.Name()), "streams")
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("current directory: %w", err)
	}

	logf := func(format string, args ...any) {
		fmt.Fprintf(out, "%s "+format+"\n", append([]any{time.Now().Format("15:04:05.000")}, args...)...)
	}
	if _, err := agentrun.ConfigureRedaction(ctx, o.entire, cwd, func(line string) { logf("%s", line) }); err != nil {
		return err
	}
	client := livestream.NewClient(livestream.Config{
		Credentials: resolver(o, cwd),
		StateDir:    o.state,
		Report:      func(line string) { logf("%s", line) },
	})
	defer client.Close()

	t := sessionsource.Transcript{
		SessionID:  o.session,
		Agent:      o.agent.name,
		CWD:        cwd,
		NewAdapter: o.agent.adapter,
		Open:       func() (*os.File, error) { return os.Open(work.Name()) }, //nolint:gosec // the working file this command created

		ParentSessionID: o.parent,
	}
	sess, err := sessionsource.NewStarter(client, sessionsource.Options{
		CLIVersion: version(),
		Report:     func(line string) { logf("%s", line) },
	}).Start(ctx, t)
	if err != nil {
		return fmt.Errorf("start the stream: %w", err)
	}
	logf("session %s, transcript %s (%d lines, %d already in %s), state %s",
		o.session, o.transcript, len(lines), done, work.Name(), o.state)
	logf("stream: %s", stateLine(o.state, o.session))

	end := len(lines)
	if o.stopAfter > 0 {
		end = min(end, o.stopAfter)
	}
	tick := time.NewTicker(o.interval)
	defer tick.Stop()
	lastReport := time.Now()
	for i := done; i < end; i++ {
		select {
		case <-ctx.Done():
			sess.Stop()
			logf("interrupted after %d lines; stream left open: %s", i, stateLine(o.state, o.session))
			return ctx.Err() //nolint:wrapcheck // the caller sees the interruption as is
		case <-tick.C:
		}
		if _, err := work.Write(lines[i]); err != nil {
			sess.Stop()
			return fmt.Errorf("append line %d to the working file: %w", i+1, err)
		}
		sess.Changed()
		if time.Since(lastReport) >= time.Second || i+1 == end {
			lastReport = time.Now()
			logf("appended %d/%d lines; %s", i+1, len(lines), stateLine(o.state, o.session))
		}
	}
	if end < len(lines) {
		sess.Stop()
		logf("stopped after %d lines without closing the session (--stop-after); %s", end, stateLine(o.state, o.session))
		return nil
	}

	sess.Ended()
	fctx, cancel := context.WithTimeout(ctx, o.flushTimeout)
	defer cancel()
	ferr := sess.Flush(fctx)
	sess.Stop()
	if ferr != nil {
		logf("final flush failed: %v; %s", ferr, stateLine(o.state, o.session))
		return fmt.Errorf("final flush: %w", ferr)
	}
	logf("session closed and acked; %s", stateLine(o.state, o.session))
	return nil
}

// resolver gets the token and target through the entire CLI, with the
// --api and --repo-id overrides.
func resolver(o options, dir string) *entireapi.Resolver {
	return entireapi.New(o.entire, o.context, dir, entireapi.WithAPIURL(o.api), entireapi.WithRepoID(o.repoID))
}

// openWork opens the working file for appending and returns how many of the
// transcript's lines it already holds: none unless resuming, when it must
// hold a prefix of src that ends at a line.
func openWork(o options, src []byte) (*os.File, int, error) {
	path := o.work
	if path == "" {
		dir, err := os.MkdirTemp("", "stream-replay-")
		if err != nil {
			return nil, 0, fmt.Errorf("create the working directory: %w", err)
		}
		path = filepath.Join(dir, o.session+".jsonl")
	}
	if !o.resume {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600) //nolint:gosec // the --work path the developer chose
		if err != nil {
			return nil, 0, fmt.Errorf("create the working file: %w", err)
		}
		return f, 0, nil
	}
	have, err := os.ReadFile(path) //nolint:gosec // the --work path the developer chose
	if err != nil {
		return nil, 0, fmt.Errorf("read the working file to resume: %w", err)
	}
	if !bytes.HasPrefix(src, have) || (len(have) > 0 && have[len(have)-1] != '\n') {
		return nil, 0, fmt.Errorf("the working file %s is not a line-aligned prefix of %s; start over without --resume", path, o.transcript)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // the --work path the developer chose
	if err != nil {
		return nil, 0, fmt.Errorf("open the working file: %w", err)
	}
	return f, bytes.Count(have, []byte{'\n'}), nil
}

// splitLines splits b into lines, each with its newline; a last line
// without one is kept as is (the stream never sends it).
func splitLines(b []byte) [][]byte {
	var lines [][]byte
	for len(b) > 0 {
		n := bytes.IndexByte(b, '\n') + 1
		if n == 0 {
			n = len(b)
		}
		lines = append(lines, b[:n])
		b = b[n:]
	}
	return lines
}

// noState is stateLine's answer before the session has a stream entry.
const noState = "no stream state yet"

// stateLine describes the session's saved stream in the stream state directory.
func stateLine(dir, session string) string {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return noState
	}
	defer root.Close()
	saved, err := livestream.ReadSaved(root)
	e, ok := saved[session]
	if err != nil || !ok {
		return noState
	}
	return fmt.Sprintf("state stream %s, lastSeq %d, lastAck %d, closed %v", e.StreamID, e.LastSeq, e.LastAck, e.Closed)
}

// version is session.open's cliVersion: this binary's module version.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return "stream-replay " + info.Main.Version
	}
	return "stream-replay (devel)"
}
