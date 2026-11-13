package claude

// The agent's note for entire stream claude: Claude's hooks for one run, on
// its command line (--settings; nothing is written to Claude's settings),
// and the hidden subcommand they run. The socket and the queue are
// agentrun's; the hooks' settings and their merge are internal/claude's.

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"

	agent "github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// noteHook is Claude's heads-up hook: its events, its input's bound, a
// hook of the streamed session's main agent, and its answer.
var noteHook = agentrun.NoteHook{
	Events:   []string{agent.UserPromptSubmit, agent.PostToolUse},
	MaxInput: agent.MaxHookInput,
	Accept:   agent.HookInMainAgent,
	Write:    agent.WriteHookContext,
}

// HeadsUp is the hidden `entire stream heads-up` Claude's hooks run: it
// prints the agent's note, or nothing, and always succeeds.
func HeadsUp(args []string, in io.Reader, out io.Writer) error {
	return noteHook.Run(args, in, out)
}

// Variables for tests, which never read the system's settings nor depend on
// the system's peer checks.
var (
	// hooksOff says why Claude won't run the hooks given on its command line,
	// or "".
	hooksOff = agent.HooksOff
	// peerChecked reports whether the socket's caller can be checked here.
	peerChecked = agentrun.PeerChecked
)

// claudeSubcommand is the claude subcommand args run (claude mcp …), which
// runs no session; false when they run a session.
func claudeSubcommand(args []string) (string, bool) {
	first := scanClaudeArgs(args).first
	return first, agent.Subcommand(first)
}

// headsUpHooks is the heads-up's hooks, each running exe's heads-up
// subcommand on socket for session (the streamed one: a hook of another
// conversation, after /clear or /resume, gets nothing).
func headsUpHooks(exe, socket, session string) map[string][]any {
	return agent.HeadsUpHooks(func(event string) string {
		return agentrun.NoteHookCommand(exe, socket, session, event)
	})
}

// withHeadsUp returns claude's arguments with hooks added for the run
// (agent.WithHooks, at the --settings scanClaudeArgs finds); an owner's
// --settings file is merged into settingsFile, written 0600 in the private
// socket folder (the caller removes it). The bool reports that the owner's
// --settings disable all hooks. A claude subcommand (claude mcp …), which
// runs no session, leaves the arguments as they are, with why.
func withHeadsUp(args []string, dir string, hooks map[string][]any, settingsFile string) ([]string, bool, error) {
	if sub, ok := claudeSubcommand(args); ok {
		return args, false, fmt.Errorf("claude %s runs no session", sub)
	}
	//nolint:wrapcheck // claude's errors say what is wrong with --settings, as reported
	return agent.WithHooks(args, scanClaudeArgs(args).settings, dir, hooks, func(data []byte) (string, error) {
		return settingsFile, agentrun.WritePrivate(settingsFile, data)
	})
}

// hookAgent gives claude, launched with args in dir, the heads-up hooks for
// this run (withHeadsUp) and serves them h's notes on session id's socket.
// When the agent can't be hooked (no socket: a folder refused, a path too
// long, a system that can't name a socket's peer; a --settings that
// can't be merged into) args are returned as they are, and that is
// reported: people are still told. Settings that keep Claude from running
// the hooks are only reported. The returned unhook stops serving and
// removes the socket and the merged settings file; calling it again does
// nothing.
func hookAgent(args []string, dir, repo, id string, cfg agent.Config, h *agentrun.HeadsUp, report func(string)) ([]string, func()) {
	const notTold = "; the agent won't be told of overlaps (people still are)"
	if !peerChecked() {
		report("heads-up: the agent isn't told of overlaps on " + runtime.GOOS + ": the socket's caller can't be verified")
		return args, func() {}
	}
	exe, err := os.Executable()
	if err != nil {
		report("heads-up: cannot find this program's path: " + agentrun.Strip(err.Error()) + notTold)
		return args, func() {}
	}
	sock, err := agentrun.ListenNotes(repo, id)
	if err != nil {
		report("heads-up: " + agentrun.Strip(err.Error()) + notTold)
		return args, func() {}
	}
	settingsFile := sock.SettingsPath()
	hooked, off, err := withHeadsUp(args, dir, headsUpHooks(exe, sock.Path(), id), settingsFile)
	if err != nil {
		sock.Close()
		_ = os.Remove(settingsFile) // a write that failed half way
		report("heads-up: " + agentrun.Strip(err.Error()) + notTold)
		return args, func() {}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		sock.Serve(h)
	}()
	switch why := hooksOff(cfg); {
	case why != "":
		report("heads-up: " + agentrun.Strip(why) + notTold)
	case off:
		report("heads-up: the --settings given disable all hooks" + notTold)
	default:
		report("heads-up: the agent is told of overlaps by a hook for this run (--no-heads-up turns it off)")
	}
	return hooked, sync.OnceFunc(func() {
		sock.Close()
		<-done
		_ = os.Remove(settingsFile) // there only for an owner's --settings file
	})
}
