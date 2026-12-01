// Package codex is entire stream codex, and list for Codex
// sessions (codex:<id>): which session codex's arguments choose (args.go),
// whether another interactive codex runs in the launch folder (proc_*.go),
// and following the session's saved rollout files with internal/codex.
package codex

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	agent "github.com/entireio/entire-stream/internal/codex"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

// codexBinName is the codex program, found on PATH.
const codexBinName = "codex"

// Name is the agent in entire stream: its command (entire stream codex) and
// its sessions' references (codex:<id>).
const Name = codexBinName

// Command is entire stream codex.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "Codex", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const codexUsage = "entire stream codex [--context NAME] [-- codex-args...]"

// codexAbout describes `entire stream codex` in its -h.
const codexAbout = `Runs codex in this terminal and streams its session to Entire, from the
session files Codex saves in its home ($CODEX_HOME, else ~/.codex): each
step appears once it completes. Exits with Codex's exit code. Arguments
after -- go to codex unchanged: resume <id> and resume --last resume a
session (the resume picker, resume by name, other subcommands, --remote,
-C/--cd, --worktree, -h and -V aren't supported). A new session is found
once Codex saves it, at the first prompt.

Examples:
  entire stream codex
  entire stream codex -- resume <session-id>
  entire stream codex -- resume --last

Log: .entire/tmp/logs/codex-<session-id>.log
`

// codexHomeEnv selects Codex's home, as it does for codex.
const codexHomeEnv = "CODEX_HOME"

// drainEnv, set to a session ID, makes `entire stream codex` the background
// follow of that session (runDrain) instead of running codex: the run that
// launched codex starts it so (handOff) when a Ctrl-C comes while Codex
// still runs a turn in the background.
const drainEnv = "ENTIRE_STREAM_CODEX_DRAIN"

// self is this program, which handOff runs again in the background; a var
// so tests run the test binary.
var self = os.Executable

// codexOptions are `entire stream codex`'s flags and the arguments after
// them, which go to codex.
type codexOptions struct {
	agentrun.Options

	args []string
}

// codexFlags defines `entire stream codex`'s flags on o.
func codexFlags(o *codexOptions, errout io.Writer) *flag.FlagSet {
	flags := agentrun.NewFlagSet("entire stream codex", codexUsage, codexAbout, errout)
	o.Define(flags) // agentrun.Options'
	return flags
}

func parseCodexFlags(args []string, errout io.Writer) (codexOptions, error) {
	var o codexOptions
	flags := codexFlags(&o, errout)
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// Run is `entire stream codex`: it runs plain codex in this terminal, with
// its arguments (resume --last made resume <id>), and streams the session
// they choose (chooseCodexSession) to entire-api from its saved rollout
// files, exiting with codex's exit code (an *ExitCodeError when it isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseCodexFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream codex flags: %w", err)
	}
	if id := os.Getenv(drainEnv); id != "" {
		return runDrain(ctx, o, id)
	}
	codexBin, err := exec.LookPath(codexBinName)
	if err != nil {
		return fmt.Errorf("find codex on PATH: %w", err)
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return err
	}
	var env []string
	if os.Getenv(codexHomeEnv) != "" {
		// codex resolves a relative one against its own folder, which may
		// not be this one: give it the home the stream watches.
		env = []string{codexHomeEnv + "=" + home}
	}
	status := agentrun.NewStatus(errout, agent.AgentName, codexBinName, agent.NotStreaming)
	status.KeepRefusals() // they concern other files and sessions than the one streaming
	cfg := agent.Config{Repo: project.Repo, CodexHome: home, Report: status.Line,
		// Once codex exited, so its TUI is gone: why the run goes on.
		Notice: func(s string) { fmt.Fprintln(errout, s) }}
	dir := agentrun.LaunchDir(project.Repo)
	resolver := codexResolver{
		expect: func(dir string) (agent.Session, error) { return agent.Expect(cfg, dir) },
		resume: func(id string) (agent.Session, error) { return agent.Resume(cfg, id) },
		latest: func(dir string) (agent.Listed, error) {
			l, err := agent.Latest(cfg, dir)
			if err == nil {
				status.Printf("resume --last: Codex session %s (in %s, last changed %s)", l.ID, printable(agentrun.RelativeDir(project.Repo, l.Dir)), l.Updated.Local().Format(time.DateTime))
			}
			return l, err //nolint:wrapcheck // codex's errors name Codex
		},
	}
	session, codexArgs, err := chooseCodexSession(o.args, dir, resolver)
	if err != nil {
		return err
	}
	// Run codex where a resumed session ran, as for the other agents.
	if session.ID != "" && agentrun.Resolved(session.Dir) != agentrun.Resolved(dir) {
		if info, err := os.Stat(session.Dir); err == nil && info.IsDir() {
			dir = session.Dir
			status.Printf("resuming Codex session %s in %s, where it ran", session.ID, printable(agentrun.RelativeDir(project.Repo, dir)))
		}
	}

	// A new session has no ID until Codex writes its file: its stream
	// claims it when it opens.
	s, err := agentrun.StartStreaming(ctx, o.Options, project, session.ID, status, "entire stream "+codexBinName)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	// A session's rollout log is touched only under its stream state lock,
	// and a new session can't be told apart while another codex runs here.
	cfg.Claim, cfg.OtherCodex = s.Client.Claim, otherCodex
	logPath, err := agentrun.RunLog(project.Repo, codexBinName, session.ID)
	if err != nil {
		return err
	}
	if session.ID == "" {
		// A new session is the first new rollout after the day folders'
		// files are noted: note them again, as late as possible, so a
		// session another codex starts there meanwhile isn't taken for it.
		if session, err = agent.Expect(cfg, dir); err != nil {
			return fmt.Errorf("the Codex session to launch: %w", err)
		}
	}
	label := cmp.Or(session.ID, "(new)")
	// A Ctrl-C once codex exited ends the wait for a turn Codex runs on in
	// the background: the session is closed if no turn runs, else handed
	// to a background follow (running), which closes it once the turn ends.
	quit := make(chan struct{})
	cfg.Quit = quit
	var running *agent.TurnRunningError
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: codexBin, Args: codexArgs, Dir: dir, Env: env, In: in, Out: out, Errout: errout,
		Program: codexBinName,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			err := agent.Follow(ctx, cfg, session, s.Starter, end)
			if errors.As(err, &running) {
				return nil // handed off below, once this run's lock is released
			}
			if err != nil {
				return fmt.Errorf("follow Codex session %s: %w", label, err)
			}
			return nil
		},
		Quit:   quit,
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary; releases the session's lock
	if running != nil {
		handOff(ctx, o, project.Repo, running.ID, status)
	}
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// handOff starts the background follow of session id (this program again,
// with drainEnv), which resumes its open stream and closes it once Codex
// ends the turn it runs on: the terminal is free, and the session shows live
// only while something follows it. A background follow that can't start
// leaves the stream open, and the summary says so.
func handOff(ctx context.Context, o codexOptions, repo, id string, status *agentrun.Status) {
	bin, err := self()
	var pid int
	if err == nil {
		var args []string
		if o.Context != "" {
			args = append(args, "--context", o.Context)
		}
		pid, err = agentrun.Detach(ctx, bin, append([]string{codexBinName}, args...), repo, []string{drainEnv + "=" + id})
	}
	if err != nil {
		status.Printf("Codex session %s: the background stream could not start: %v; the stream stays open ('entire stream codex -- resume %s' resumes it)", id, err, id)
		return
	}
	status.Printf("Codex session %s: handed over to a background stream (pid %d)", id, pid)
	status.HandedOff(id, pid, "until Codex ends the turn")
}

// runDrain is the background follow handOff starts: it resumes session
// id's open stream and follows the session (codex exited already) until the
// turn Codex runs on in the background ends, then closes it; a turn whose
// files don't grow for 5 minutes is left, the stream open. Its status goes
// to the session's log only: no terminal is left.
func runDrain(ctx context.Context, o codexOptions, id string) error {
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return err
	}
	status := agentrun.NewStatus(io.Discard, agent.AgentName, codexBinName, agent.NotStreaming)
	status.KeepRefusals()
	cfg := agent.Config{Repo: project.Repo, CodexHome: home, Report: status.Line}
	logPath, err := agentrun.RunLog(project.Repo, codexBinName, id)
	if err != nil {
		return err
	}
	s, err := agentrun.StartStreaming(ctx, o.Options, project, id, status, "entire stream codex (background)")
	if err != nil {
		return err
	}
	defer s.Client.Close()
	cfg.Claim = s.Client.Claim
	session, err := agent.Resume(cfg, id)
	if err != nil {
		return fmt.Errorf("the Codex session to follow: %w", err)
	}
	status.Printf("background stream (pid %d): following Codex session %s until Codex ends the turn", os.Getpid(), id)
	err = agentrun.Follow(ctx, agentrun.FollowConfig{
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			return agent.Follow(ctx, cfg, session, s.Starter, end)
		},
		Status: status, Log: logPath,
	})
	if err != nil {
		status.Printf("follow Codex session %s: %v", id, err)
	}
	s.Client.Close()
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// List is the checkout's Codex sessions, from their saved files in Codex's
// home ($CODEX_HOME, else ~/.codex), as rows; their size isn't known (-1).
// Nothing of Codex runs. report gets what can't be read.
func List(ctx context.Context, repo string, report func(string)) ([]agentrun.Listed, error) {
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := agent.List(ctx, agent.Config{Repo: repo, CodexHome: home, Report: report})
	if err != nil {
		return nil, err //nolint:wrapcheck // codex's errors name Codex
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, agentrun.Listed{Ref: Name + ":" + l.ID, ID: l.ID, Modified: l.Updated, Size: -1})
	}
	return rows, nil
}

// printable is s, quoted when it holds characters that aren't printable
// (a path from Codex's files, in a status line).
func printable(s string) string {
	if strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) >= 0 {
		return strconv.Quote(s)
	}
	return s
}

// codexHome is Codex's home: home ($CODEX_HOME) when set, else ~/.codex,
// made absolute.
func codexHome(home string) (string, error) {
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = filepath.Join(userHome, ".codex")
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Codex home: %w", err)
	}
	return abs, nil
}
