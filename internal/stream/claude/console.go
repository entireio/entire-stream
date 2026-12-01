package claude

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// continueOption is claude's --continue.
const continueOption = "--continue"

// agentName is Claude Code in host/state's agent.
const agentName = "claude-code"

// modeLabel is Claude's permission mode as the terminal shows it.
func modeLabel(mode string) string {
	if l, ok := map[string]string{"default": "Ask", "acceptEdits": "Accept edits", "plan": "Plan",
		"bypassPermissions": "Bypass", "auto": "Auto mode"}[mode]; ok {
		return l
	}
	return mode
}

// The console's update and install commands, for its failures.
const (
	claudeUpdate  = "claude update"
	claudeInstall = "curl -fsSL https://claude.ai/install.sh | bash"
)

// driverOptions are claude's options the console's driver sets itself.
// --resume <session-id> is the one taken: the session to resume.
var driverOptions = []string{"-p", "--print", "--input-format", "--output-format", "--permission-prompt-tool",
	"--permission-prompts", sessionIDOption, resumeOption, "-r", continueOption, "-c", "--fork-session", "--replay-user-messages"}

// consoleArgs splits claude's arguments for the console: the session a
// --resume <session-id> names ("" for a new one), and the rest, which go
// to claude after the driver's own (--permission-mode and
// --dangerously-skip-permissions included). It refuses the other options
// the driver owns.
func consoleArgs(args []string) (resume string, rest []string, err error) {
	c := scanClaudeArgs(args)
	if c.hasResume && uuidPattern.MatchString(c.resume) && c.sessionID == "" && !c.hasFork && len(c.continues) == 0 && c.joinedResume == "" {
		resume, args = c.resume, withoutResume(args)
	}
	return resume, args, checkConsoleArgs(args)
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

// checkConsoleArgs refuses the arguments the driver needs to own.
func checkConsoleArgs(args []string) error {
	for i, a := range args {
		if a == "--" {
			return nil
		}
		name, value, attached := strings.Cut(a, "=")
		if !slices.Contains(driverOptions, name) {
			continue
		}
		hint := ""
		switch name {
		case resumeOption, "-r":
			if !attached && i+1 < len(args) {
				value = args[i+1]
			}
			hint = "; resume a session with entire stream claude:<session-id> ('entire stream list' shows them)"
			if uuidPattern.MatchString(value) {
				hint = "; resume it alone with entire stream claude:" + value + " --console"
			}
		case continueOption, "-c":
			hint = "; resume a session with entire stream claude:<session-id> --console ('entire stream list' shows them)"
		}
		return fmt.Errorf("%s: --console drives claude through stdin and stdout and sets it itself%s", a, hint)
	}
	return nil
}

// skipsPermissions is whether claude's arguments skip permission prompts.
func skipsPermissions(args []string) bool {
	for i, a := range args {
		switch {
		case a == "--dangerously-skip-permissions", a == "--permission-mode=bypassPermissions":
			return true
		case a == "--permission-mode" && i+1 < len(args) && args[i+1] == "bypassPermissions":
			return true
		}
	}
	return false
}

// resumedConsole is the session claude's arguments resume when it is a
// console session of this checkout: resuming it runs the console again.
func resumedConsole(ctx context.Context, args []string) (string, bool) {
	c := scanClaudeArgs(args)
	if !c.hasResume || !uuidPattern.MatchString(c.resume) {
		return "", false
	}
	if _, running := agentrun.FindHost(c.resume); running {
		return c.resume, true // its host runs on this machine: from any folder
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return "", false // the passive command says why
	}
	return c.resume, agentrun.IsConsoleSession(project.Repo, c.resume)
}

// checkClaude finds claude and refuses a missing or too old one with the
// catalogue's message (before anything starts).
func checkClaude(ctx context.Context, errout io.Writer) (string, error) {
	f := agentrun.Failure{Kind: agentrun.FailClaudeVersion, Agent: "Claude", Product: "Claude Code", Program: claudeBinName,
		MinVersion: agent.MinConsoleVersion, Update: claudeUpdate, Install: claudeInstall}
	bin, err := exec.LookPath(claudeBinName)
	if err != nil {
		agentrun.PrintFailure(errout, f) // Version "": not found
		return "", fmt.Errorf("find claude on PATH: %w", err)
	}
	v, err := agent.Version(ctx, bin)
	if err != nil || !agent.VersionAtLeast(v, agent.MinConsoleVersion) {
		f.Version = v
		if v == "" {
			f.Version = "(unknown version)"
		}
		agentrun.PrintFailure(errout, f)
		return "", fmt.Errorf("claude %s is older than %s, which --console needs", f.Version, agent.MinConsoleVersion)
	}
	return bin, nil
}

// runConsole is entire stream claude --console: a new session, or the one
// --resume names.
func runConsole(ctx context.Context, o claudeOptions, in io.Reader, out, errout io.Writer) error {
	resume, rest, err := consoleArgs(o.args)
	if err != nil {
		return err
	}
	o.args = rest
	if resume != "" {
		return console(ctx, o, resume, true, in, out, errout)
	}
	id, err := agentrun.NewSessionID()
	if err != nil {
		return err
	}
	return console(ctx, o, id, false, in, out, errout)
}

// resumeConsole is entire stream claude:<id> (claude -- --resume <id>) for
// a console session: it resumes in a new session host. (PR 2: attaches
// to the session's running host first.)
func resumeConsole(ctx context.Context, o claudeOptions, id string, in io.Reader, out, errout io.Writer) error {
	rest := withoutResume(o.args)
	if err := checkConsoleArgs(rest); err != nil {
		return err
	}
	o.args = rest
	return console(ctx, o, id, true, in, out, errout)
}

// console checks claude, starts the session's host (this command again,
// as a process of its own) and attaches this terminal to it. In the host,
// it runs the session.
func console(ctx context.Context, o claudeOptions, id string, resume bool, in io.Reader, out, errout io.Writer) error {
	if hostID, hostResume, ok := agentrun.IsHost(); ok {
		return host(ctx, o, hostID, hostResume, errout)
	}
	if e, running := agentrun.FindHost(id); running && resume {
		// Its host runs: reattach, from any folder (unless it's gone after all).
		if err := agentrun.AttachHost(ctx, e, in, out); !errors.Is(err, agentrun.ErrHostGone) {
			if errors.Is(err, agentrun.ErrDetached) {
				return nil
			}
			return err
		}
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	if _, err := checkClaude(ctx, errout); err != nil {
		return err
	}
	socket, refusal, err := agentrun.StartHost(ctx, project.Repo, claudeBinName, id, resume, append([]string{Name}, o.raw...))
	if err != nil {
		return err
	}
	if refusal != nil {
		agentrun.PrintFailure(out, *refusal)
		return &agentrun.ExitCodeError{Code: 1, Agent: "entire stream"} // said: nothing more to print
	}
	return attach(ctx, socket, in, out)
}

// attach runs this terminal on the host at socket; detaching is a clean
// exit (the session keeps running).
func attach(ctx context.Context, socket string, in io.Reader, out io.Writer) error {
	if err := agentrun.Attach(ctx, socket, "Claude", claudeBinName, in, out); !errors.Is(err, agentrun.ErrDetached) {
		return err
	}
	return nil
}

// host is the session host process of session id (the command started
// it): it runs Claude and serves the terminals that attach.
func host(ctx context.Context, o claudeOptions, id string, resume bool, errout io.Writer) error {
	bin, err := checkClaude(ctx, errout)
	if err != nil {
		return err
	}
	project, home, err := checkoutAndHome(ctx)
	if err != nil {
		return err
	}
	if resume && !o.noWeb && agentrun.SavedNoWeb(project.Repo, id) {
		o.noWeb = true // it ran with --no-web: still view-only
	}
	status := agentrun.NewStatus(errout, "Claude", claudeBinName, "")
	dir := agentrun.LaunchDir(project.Repo)
	nudge := make(chan struct{}, 1)
	cfg := agent.Config{Repo: project.Repo, ClaudeHome: home, Report: status.Line, Nudge: nudge}
	session, err := resumeSession(cfg, id, resume, &dir, status)
	if err != nil {
		return err
	}
	d := &consoleDriver{bin: bin, dir: dir, args: o.args, nudge: nudge, cfg: cfg}
	return agentrun.RunConsole(ctx, agentrun.ConsoleConfig{
		Options: o.Options, Project: project, Status: status, Agent: "Claude", Product: "Claude Code", Program: claudeBinName, AgentName: agentName,
		SessionID: id, Resume: resume, Web: !o.noWeb, Driver: d, SkipsPermissions: skipsPermissions(o.args),
		MinVersion: agent.MinConsoleVersion, Update: claudeUpdate, Install: claudeInstall, Out: errout, Handshake: os.Stdout,
		Follow: func(ctx context.Context, id string, st *agentrun.LinkStarter, end <-chan struct{}) error {
			session := session
			if id != session.ID { // the session /clear continued in, in the same folder
				next, err := agent.Expect(cfg, dir, id)
				if err != nil {
					return fmt.Errorf("the cleared Claude session's next: %w", err)
				}
				session = next
			}
			if err := agent.Follow(ctx, cfg, session, st, end); err != nil {
				return fmt.Errorf("follow Claude session %s: %w", session.ID, err)
			}
			return nil
		},
	})
}

// consoleDriver adapts the headless Claude to agentrun.Driver.
type consoleDriver struct {
	cfg      agent.Config
	bin, dir string
	args     []string
	nudge    chan struct{}

	mu     sync.Mutex
	h      *agent.Headless
	inputs map[string][]byte // permission inputs by request, for Allow
}

func (d *consoleDriver) Start(_ context.Context, id string, resume bool, on func(agentrun.Report)) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.inputs = map[string][]byte{}
	h, err := agent.StartHeadless(agent.HeadlessConfig{Bin: d.bin, Args: agent.HeadlessArgs(id, resume, d.args), Dir: d.dir,
		Start: agentrun.StartAgent, Stop: agentrun.StopAgent, Kill: agentrun.KillAgent, Nudge: d.nudge}, func(o agent.Output) {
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

func (d *consoleDriver) End(ctx context.Context) error {
	return d.headless().End(ctx) //nolint:wrapcheck // as above
}

func (d *consoleDriver) Answer(a agentrun.Answer) error {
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

// maxHistory is the most messages a resumed console shows of its
// conversation so far.
const maxHistory = 200

// History is resumed session id's conversation so far, from its
// transcript; nothing when it can't be read (the session still runs).
func (d *consoleDriver) History(id string) []agentrun.Message {
	s, err := agent.Locate(d.cfg, id)
	if err != nil {
		return nil
	}
	msgs, err := agent.History(s, maxHistory)
	if err != nil {
		return nil
	}
	out := make([]agentrun.Message, 0, len(msgs))
	for _, m := range msgs {
		if r, ok := report(agent.Output{Kind: agent.OutMessage, Message: m}); ok {
			out = append(out, r.Message)
		}
	}
	return out
}

func (d *consoleDriver) Exit() agentrun.AgentExit {
	h := d.headless()
	return agentrun.AgentExit{Code: h.ExitCode(), LastLine: h.LastStderr(), Err: h.Err()}
}

// report maps the headless Claude's output to the console's terms.
func report(o agent.Output) (agentrun.Report, bool) {
	cmds := func(cs []agent.Command) []agentrun.SlashCommand {
		out := make([]agentrun.SlashCommand, 0, len(cs))
		for _, c := range cs {
			out = append(out, agentrun.SlashCommand{Name: c.Name, Description: c.Description})
		}
		return out
	}
	switch o.Kind {
	case agent.OutInit:
		if !agent.VersionAtLeast(o.Init.Version, agent.MinConsoleVersion) {
			return agentrun.Report{Kind: agentrun.ReportTooOld, Version: o.Init.Version}, true
		}
		return agentrun.Report{Kind: agentrun.ReportTurnStart, Version: o.Init.Version, PermissionMode: o.Init.PermissionMode,
			ModeLabel: modeLabel(o.Init.PermissionMode), Model: o.Init.Model,
			Commands: cmds(o.Init.Commands), Hidden: o.Init.Hidden}, true
	case agent.OutCommands:
		return agentrun.Report{Kind: agentrun.ReportCommands, Commands: cmds(o.Init.Commands)}, true
	case agent.OutReplay:
		return agentrun.Report{Kind: agentrun.ReportRead, Text: o.Text}, true
	case agent.OutMessage:
		m := agentrun.Message{Role: o.Message.Role, Parent: o.Message.Parent, Subagent: o.Message.Subagent}
		for _, b := range o.Message.Blocks {
			p := agentrun.Part{Kind: b.Kind, Text: b.Text, Tool: b.Tool, ID: b.ToolUseID, IsError: b.IsError}
			if b.Kind == agent.BlockToolUse {
				p.Summary = agent.ToolSummary(b.Input)
			}
			m.Parts = append(m.Parts, p)
		}
		return agentrun.Report{Kind: agentrun.ReportMessage, Message: m}, true
	case agent.OutPermission:
		p := o.Permission
		return agentrun.Report{Kind: agentrun.ReportPermission, Permission: agentrun.Permission{RequestID: p.RequestID, Tool: p.Tool,
			Summary: p.Summary, SubagentID: p.SubagentID, Subagent: p.Subagent}}, true
	case agent.OutTasks:
		r := agentrun.Report{Kind: agentrun.ReportTasks, Tasks: []agentrun.BackgroundTask{}}
		for _, t := range o.Tasks { // stream-JSON gives a description, not the command line
			r.Tasks = append(r.Tasks, agentrun.BackgroundTask{ID: t.ID, Command: t.Description})
		}
		return r, true
	case agent.OutResult:
		return agentrun.Report{Kind: agentrun.ReportTurnEnd, Reason: agentrun.TurnReason(o.Result.Reason)}, true
	case agent.OutLocal:
		return agentrun.Report{Kind: agentrun.ReportOutput, Text: o.Text, Unavailable: o.Unavailable}, true
	case agent.OutSubagents:
		r := agentrun.Report{Kind: agentrun.ReportSubagents, Subagents: []agentrun.RunningSubagent{}}
		for _, s := range o.Subagents {
			r.Subagents = append(r.Subagents, agentrun.RunningSubagent{ID: s.ID, Description: s.Description, Type: s.Type, ToolUseID: s.ToolUseID, Background: s.Background})
		}
		return r, true
	case agent.OutReset:
		return agentrun.Report{Kind: agentrun.ReportCleared, SessionID: o.Text}, true
	}
	return agentrun.Report{}, false
}
