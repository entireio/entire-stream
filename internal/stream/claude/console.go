package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/entireio/entire-stream/internal/stream/console"
)

// consoleNames are Claude's names in what the console says.
// consoleSupported is console.Supported; tests stand in for a system where
// the console isn't.
var consoleSupported = console.Supported

var consoleNames = console.Names{Agent: "Claude", Product: "Claude Code", Program: claudeBinName}

// agentName is Claude Code in host/state's agent.
const agentName = "claude-code"

// clearRefused is /clear's answer: the console doesn't follow Claude into
// the conversation /clear starts.
const clearRefused = "/clear starts a new conversation, which the console doesn't follow yet: exit and start a new console."

// refusedCommands are the typed commands the console refuses (in any
// case), with their answers: /clear, and /reset and /new as possible
// aliases of it.
var refusedCommands = map[string]string{
	"/clear": clearRefused,
	"/reset": "/reset may start a new conversation, as /clear does, which the console doesn't follow yet: exit and start a new console.",
	"/new":   "/new may start a new conversation, as /clear does, which the console doesn't follow yet: exit and start a new console.",
}

// pageAllowedCommands are the typed slash commands the session's page may
// send (/exit is handled separately by the console to end the session).
// Any other slash command from the page is refused (fail-closed), so setup-
// or permission-changing commands (including new ones added in future
// Claude versions) must be run in the terminal.
var pageAllowedCommands = []string{"/compact", "/cost", "/model"}

// driverOptions are claude's options the console's driver sets itself, or
// that choose the session: --resume <session-id> alone is taken (the
// session to resume), the others are refused.
var driverOptions = []string{"-p", "--print", "--input-format", "--output-format", "--permission-prompt-tool",
	sessionIDOption, resumeOption, "-r", "--continue", "-c", "--fork-session", "--replay-user-messages"}

// consoleArgs splits claude's arguments for the console: the session a
// --resume <session-id> names ("" for a new one), and the rest, which go to
// claude after the driver's own (--permission-mode, --model and
// --dangerously-skip-permissions included: Claude decides when to ask). It
// refuses a --resume whose value is not a session id, and the other options
// the driver owns, alone or in a cluster of short flags (-pc).
func consoleArgs(args []string) (resume string, rest []string, err error) {
	c := scanClaudeArgs(args)
	if c.resume != "" && !uuidPattern.MatchString(c.resume) {
		return "", nil, fmt.Errorf("--resume %q is not a session ID; resume a session in the console with entire stream claude:<session-id> --console ('entire stream list' shows them)", c.resume)
	}
	if c.hasResume && uuidPattern.MatchString(c.resume) && c.sessionID == "" && !c.hasFork && len(c.continues) == 0 && c.joinedResume == "" {
		resume, args = c.resume, withoutResume(args)
	}
	for i, a := range args {
		if a == "--" {
			break
		}
		name, value, attached := strings.Cut(a, "=")
		if short := inCluster(a); short != "" {
			a, name, attached = short, short, true // refused as the flag alone
		}
		if !slices.Contains(driverOptions, name) {
			continue
		}
		hint := "; resume a session in the console with entire stream claude:<session-id> --console ('entire stream list' shows them)"
		if name == resumeOption || name == "-r" {
			if !attached && i+1 < len(args) {
				value = args[i+1]
			}
			if uuidPattern.MatchString(value) {
				hint = "; resume it alone with entire stream claude:" + value + " --console"
			}
		}
		return "", nil, fmt.Errorf("%s: --console drives claude through stdin and stdout and sets it itself%s", a, hint)
	}
	return resume, args, nil
}

// inCluster is the first of the driver's short options in a cluster of
// short flags (-pc: -p), "" when a is none.
func inCluster(a string) string {
	if len(a) < 3 || a[0] != '-' || a[1] == '-' {
		return ""
	}
	for _, r := range a[1:] {
		if short := "-" + string(r); slices.Contains(driverOptions, short) {
			return short
		}
	}
	return ""
}

// withoutResume is args without their --resume <id> (or -r <id>,
// --resume=<id>), before "--".
func withoutResume(args []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			return append(out, args[i:]...)
		case a == resumeOption || a == "-r":
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
		case strings.HasPrefix(a, resumeOption+"="):
		default:
			out = append(out, a)
		}
	}
	return out
}

// checkClaude finds claude and its version, and refuses a missing or too
// old one with the catalogue's claude_version (before anything starts).
func checkClaude(ctx context.Context) (bin, version string, f *console.Failure) {
	f = &console.Failure{Kind: console.FailAgentVersion, MinVersion: agent.MinConsoleVersion}
	bin, err := exec.LookPath(claudeBinName)
	if err != nil {
		return "", "", f // Version "": not on PATH
	}
	v, err := agent.Version(ctx, bin)
	if err != nil || !agent.VersionAtLeast(v, agent.MinConsoleVersion) {
		f.Version = or(v, "(unknown version)")
		return "", "", f
	}
	return bin, v, nil
}

func or(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

// runConsole is entire stream claude --console: a new session, or the one
// --resume names (claude:<id> --console): when that session's host runs on
// this machine, this terminal reattaches to it, from any folder; else a new
// host resumes it. In the session host this command starts, it is the host.
// Only --console looks for a host: the plain stream never does. Where the
// console can't check who connects to its socket (consoleSupported), it is
// refused before anything starts.
func runConsole(ctx context.Context, o claudeOptions, raw []string, in io.Reader, out, errout io.Writer) error {
	if err := consoleSupported(); err != nil {
		return err
	}
	if id, resume, ok := console.IsHost(); ok {
		return runHost(ctx, o, id, resume)
	}
	resume, rest, err := consoleArgs(o.args)
	if err != nil {
		return err
	}
	if err := refuseExtraArgs(resume, rest, console.HostRunsHere); err != nil {
		return err
	}
	if resume != "" { // its host runs here: reattach, from any folder
		if attached, err := console.Reattach(ctx, consoleNames, resume, in, out); attached {
			return err
		}
	}
	if _, _, f := checkClaude(ctx); f != nil {
		console.PrintFailure(errout, *f, consoleNames)
		return &agentrun.ExitCodeError{Code: 1, Agent: "entire stream"}
	}
	id := resume
	if id == "" {
		if id, err = agentrun.NewSessionID(); err != nil {
			return err
		}
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	started, refusal, err := console.StartHost(ctx, console.StartConfig{Repo: project.Repo, Program: claudeBinName, SessionID: id,
		Resume: resume != "", Args: append([]string{Name}, raw...), Notices: errout})
	if err != nil {
		return err
	}
	if refusal != nil {
		console.PrintFailure(errout, *refusal, consoleNames)
		return &agentrun.ExitCodeError{Code: 1, Agent: "entire stream"}
	}
	fmt.Fprintln(out, console.StartNotice)
	return started.Attach(in, out)
}

// refuseExtraArgs refuses arguments beside a session whose console host
// runs here (claude:<id> --console --model x): a reattach has nobody to pass
// them to, and they would be dropped, or start a second Claude on the
// session.
func refuseExtraArgs(resume string, rest []string, runsHere func(string) bool) error {
	if resume == "" || len(rest) == 0 || !runsHere(resume) {
		return nil
	}
	return fmt.Errorf("session %s's console host runs here: reattach with `entire stream claude:%s --console` alone (not with %s)",
		resume, resume, strings.Join(rest, " "))
}

// runHost is the session host process of session id: it runs Claude
// headless and serves the terminals that attach.
func runHost(ctx context.Context, o claudeOptions, id string, resume bool) error {
	_, rest, err := consoleArgs(o.args)
	if err != nil {
		return err
	}
	bin, version, f := checkClaude(ctx)
	if f != nil {
		what, _ := f.Message(consoleNames)
		return fmt.Errorf("%s", what)
	}
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(os.Stderr, "Claude", claudeBinName, "")
	dir := agentrun.LaunchDir(project.Repo)
	cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line}
	session, err := resumeSession(cfg, id, resume, &dir, status)
	if err != nil {
		return err
	}
	d := &consoleDriver{bin: bin, dir: dir, args: agent.HeadlessArgs(id, resume, rest)}
	return console.RunHost(ctx, console.RunConfig{
		Names: consoleNames, AgentName: agentName, AgentVersion: version, Options: o.Options, Project: project, SessionID: id, Driver: d,
		Refuse: refusedCommands, PageAllow: pageAllowedCommands, Status: status, Handshake: os.Stdout, StartPipe: os.Stdin,
		Follow: func(ctx context.Context, st *agentrun.LinkStarter, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, session, st, end); err != nil {
				return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}

// consoleDriver drives the headless Claude for the console.
type consoleDriver struct {
	bin, dir string
	args     []string // agent.HeadlessArgs
	// endWait bounds each wait of End (zero: the headless default); tests
	// shorten it.
	endWait time.Duration

	mu     sync.Mutex
	h      *agent.Headless
	inputs map[string]json.RawMessage // permission inputs by request, given back on allow
}

var _ console.Driver = (*consoleDriver)(nil)

func (d *consoleDriver) Start(on func(console.Report)) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.inputs = map[string]json.RawMessage{}
	h, err := agent.StartHeadless(agent.HeadlessConfig{Bin: d.bin, Args: d.args, Dir: d.dir,
		Start: console.StartAgent, Stop: console.StopAgent, Kill: console.KillAgent, EndWait: d.endWait}, func(o agent.Output) {
		if o.Kind == agent.OutPermission {
			d.mu.Lock()
			d.inputs[o.Permission.RequestID] = o.Permission.Input
			d.mu.Unlock()
		}
		if r, ok := report(o); ok {
			on(r)
		}
	})
	if err != nil {
		return err //nolint:wrapcheck // StartHeadless says what
	}
	d.h = h
	return nil
}

func (d *consoleDriver) headless() *agent.Headless {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.h
}

func (d *consoleDriver) Prompt(text string) error { return d.headless().Send(text) }  //nolint:wrapcheck // the host says what
func (d *consoleDriver) Interrupt() error         { return d.headless().Interrupt() } //nolint:wrapcheck // as above
func (d *consoleDriver) Done() <-chan struct{}    { return d.headless().Done() }

func (d *consoleDriver) End(ctx context.Context) error { return d.headless().End(ctx) } //nolint:wrapcheck // as above

func (d *consoleDriver) Answer(a console.Answer) error {
	d.mu.Lock()
	input := d.inputs[a.RequestID]
	delete(d.inputs, a.RequestID)
	h := d.h
	d.mu.Unlock()
	if a.Allow {
		return h.Allow(a.RequestID, input) //nolint:wrapcheck // as above
	}
	return h.Deny(a.RequestID, a.Reason) //nolint:wrapcheck // as above
}

func (d *consoleDriver) Exit() console.Exit {
	h := d.headless()
	return console.Exit{Code: h.ExitCode(), LastLine: h.LastStderr(), Stopped: h.Stopped() || h.Ended()}
}

// report maps the headless Claude's output to the console's terms.
func report(o agent.Output) (console.Report, bool) {
	switch o.Kind {
	case agent.OutInit:
		return console.Report{Kind: console.ReportTurnStart, Version: o.Init.Version, PermissionMode: o.Init.PermissionMode, Model: o.Init.Model}, true
	case agent.OutMessage:
		m := console.Message{Role: o.Message.Role, Parent: o.Message.Parent}
		for _, b := range o.Message.Blocks {
			p := console.Part{Kind: b.Kind, Text: b.Text, Tool: b.Tool, ID: b.ToolUseID}
			if b.Kind == agent.BlockToolUse {
				p.Summary = agent.ToolSummary(b.Input)
			}
			m.Parts = append(m.Parts, p)
		}
		return console.Report{Kind: console.ReportMessage, Message: m}, true
	case agent.OutPermission:
		p := o.Permission
		return console.Report{Kind: console.ReportPermission, Permission: console.Permission{RequestID: p.RequestID, Tool: p.Tool,
			Summary: p.Summary, SubagentID: p.SubagentID, Subagent: p.Subagent}}, true
	case agent.OutTasks:
		r := console.Report{Kind: console.ReportTasks, Tasks: []console.Task{}}
		for _, t := range o.Tasks { // stream-JSON gives a description, not the command line
			r.Tasks = append(r.Tasks, console.Task{ID: t.ID, Command: t.Description})
		}
		return r, true
	case agent.OutResult:
		return console.Report{Kind: console.ReportTurnEnd, Reason: console.TurnReason(o.Result.Reason)}, true
	case agent.OutLocal:
		return console.Report{Kind: console.ReportOutput, Text: o.Text}, true
	case agent.OutSubagents:
		r := console.Report{Kind: console.ReportSubagents, Subagents: []console.Subagent{}}
		for _, s := range o.Subagents {
			r.Subagents = append(r.Subagents, console.Subagent{ID: s.ID, Description: s.Description, Type: s.Type, ToolUseID: s.ToolUseID})
		}
		return r, true
	}
	return console.Report{}, false
}
