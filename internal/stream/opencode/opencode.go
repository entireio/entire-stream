// Package opencode is entire stream opencode, and list for
// OpenCode sessions (opencode:<id>): which session opencode's arguments
// choose (args.go), and following it with internal/opencode.
package opencode

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	agent "github.com/entireio/entire-stream/internal/opencode"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
	"github.com/spf13/cobra"
)

// IsSessionID reports whether id is an OpenCode session ID ("ses_…"), so
// a reference without an agent can be told OpenCode's.
func IsSessionID(id string) bool { return agent.ValidID(id) }

const (
	// openCodeBinName is the opencode launched, from PATH.
	openCodeBinName = "opencode"
	// xdgDataHomeEnv, else ~/.local/share, holds OpenCode's data folder.
	xdgDataHomeEnv = "XDG_DATA_HOME"
)

// Name is the agent in entire stream: its command (entire stream opencode)
// and its sessions' references (opencode:<id>).
const Name = openCodeBinName

// Command is entire stream opencode.
func Command(in io.Reader, out, errout io.Writer) *cobra.Command {
	return agentrun.Command(Name, "OpenCode", func(ctx context.Context, args []string) error {
		return Run(ctx, args, in, out, errout)
	})
}

const openCodeUsage = "entire stream opencode [--context NAME] [-- opencode-args...]"

// openCodeAbout describes `entire stream opencode` in its -h.
const openCodeAbout = `Runs OpenCode (1.x or 2.x) in this terminal and streams the session to
Entire while it runs. Arguments after -- go to OpenCode: --session <id> and
--continue resume a session (and, on OpenCode 1, --fork forks it); a project
path, subcommands and OpenCode 2's --server aren't supported. OpenCode keeps
sessions in its database, so each change is read with opencode's own export;
the redacted messages are logged to
.entire/tmp/opencode/<session-id>.redacted.jsonl. Subagents stream as
child sessions of the session, logged in
.entire/tmp/opencode/<session-id>.subagents/.

Examples:
  entire stream opencode
  entire stream opencode -- --session <session-id>
  entire stream opencode -- --continue

Log: .entire/tmp/logs/opencode-<session-id>.log
`

// openCodeOptions are `entire stream opencode`'s flags and the arguments
// after them, which go to opencode.
type openCodeOptions struct {
	agentrun.Options

	args []string
}

func parseOpenCodeFlags(args []string, errout io.Writer) (openCodeOptions, error) {
	var o openCodeOptions
	flags := agentrun.NewFlagSet("entire stream opencode", openCodeUsage, openCodeAbout, errout)
	o.Define(flags) // agentrun.Options'
	if err := flags.Parse(args); err != nil {
		return o, err //nolint:wrapcheck // flag printed it; ErrHelp must stay recognizable
	}
	o.args = flags.Args()
	return o, nil
}

// findOpenCode is opencode on PATH, absolute: internal/opencode runs it to
// list and export sessions, from any folder.
func findOpenCode() (string, error) {
	bin, err := exec.LookPath(openCodeBinName)
	if err == nil {
		bin, err = filepath.Abs(bin)
	}
	if err != nil {
		return "", fmt.Errorf("find opencode on PATH: %w", err)
	}
	return bin, nil
}

// openCodeConfig is the agent.Config of checkout repo, with bin as
// opencode: its version (`opencode --version`, which picks its commands),
// OpenCode's data folder, as OpenCode finds it (both versions keep it
// there), and its database file in it (agent.FindDatabase). When that file
// isn't there, it warns on errout: either OpenCode never ran, or it keeps
// its sessions elsewhere and nothing streams until it exits.
func openCodeConfig(ctx context.Context, repo, bin string, report func(string), errout io.Writer) (agent.Config, error) {
	data, err := openCodeDataDir()
	if err != nil {
		return agent.Config{}, err
	}
	cfg := agent.Config{Repo: repo, Bin: bin, Version: agent.DetectVersion(ctx, bin), DataDir: data, Report: report}
	if cfg.Database, err = agent.FindDatabase(ctx, cfg); err != nil {
		return agent.Config{}, err //nolint:wrapcheck // it names OpenCode
	}
	if _, err := os.Stat(cfg.Database); errors.Is(err, fs.ErrNotExist) {
		// Said before OpenCode takes the terminal, and logged.
		msg := "warning: OpenCode's database " + cfg.Database + " isn't there yet. If OpenCode keeps its sessions in another file, its changes stream only when it exits."
		fmt.Fprintln(errout, msg)
		report(msg)
	}
	return cfg, nil
}

// Run is `entire stream opencode`: it runs opencode in this terminal and
// streams the session its arguments choose (chooseOpenCodeSession) to
// entire-api, exiting with opencode's exit code (an *ExitCodeError when it
// isn't 0).
func Run(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseOpenCodeFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream opencode flags: %w", err)
	}
	bin, err := findOpenCode()
	if err != nil {
		return err
	}
	project, err := agentrun.ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	// opencode's output files go to .entire/tmp/opencode from its first
	// command on, before StartStreaming.
	if err := project.ExcludeState(ctx); err != nil {
		return err
	}
	if err := refuseTrackedLogs(ctx, project.Repo); err != nil {
		return err
	}
	status := agentrun.NewStatus(errout, agent.AgentName, openCodeBinName, agent.NotStreaming)
	cfg, err := openCodeConfig(ctx, project.Repo, bin, status.Line, errout)
	if err != nil {
		return err
	}
	dir := agentrun.LaunchDir(project.Repo)
	var chosen agent.Session
	resolver := openCodeResolver{
		resume: func(id string) error {
			s, err := agent.Locate(ctx, cfg, id)
			if err != nil {
				return fmt.Errorf("--session %s: %w", id, err)
			}
			chosen = s
			return nil
		},
		latest: func() (string, error) {
			s, err := agent.Latest(ctx, cfg, dir)
			if errors.Is(err, agent.ErrUnknownSession) {
				return "", fmt.Errorf("--continue: there is no OpenCode session to continue in %s; start one without --continue: %w", dir, err)
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			chosen = s
			return s.ID, nil
		},
	}
	spec := openCode2Args
	if cfg.Version.V1 {
		spec = openCode1Args
	}
	openCodeArgs, fresh, err := chooseOpenCodeSession(o.args, spec, resolver)
	if err != nil {
		return err
	}
	status.Printf("opencode %s: %s", cmp.Or(cfg.Version.Raw, "(version unreadable)"), openCodeCommands(cfg.Version))
	if fresh {
		chosen = agent.Session{} // a fork is a new session, run here
	} else if agentrun.Resolved(chosen.Dir) != agentrun.Resolved(dir) {
		// Run opencode where the session ran, as for the other agents.
		if info, err := os.Stat(chosen.Dir); err == nil && info.IsDir() {
			dir = chosen.Dir
			status.Printf("resuming OpenCode session %s in %s, where it ran", chosen.ID, agentrun.RelativeDir(project.Repo, dir))
		}
	}

	// A new session has no ID until OpenCode creates it: its stream claims
	// it when it opens.
	s, err := agentrun.StartStreaming(ctx, o.Options, project, chosen.ID, status, "entire stream "+openCodeBinName)
	if err != nil {
		return err
	}
	defer s.Client.Close()
	logPath, err := agentrun.RunLog(project.Repo, openCodeBinName, chosen.ID)
	if err != nil {
		return err
	}
	if fresh {
		// Note OpenCode's sessions as late as possible, so one another
		// opencode starts here meanwhile isn't taken for the new one.
		if chosen, err = agent.Expect(ctx, cfg, dir); err != nil {
			return fmt.Errorf("the OpenCode session to launch: %w", err)
		}
	}
	label := cmp.Or(chosen.ID, "(new)")
	err = agentrun.Launch(ctx, agentrun.LaunchConfig{
		Bin: bin, Args: openCodeArgs, Dir: dir, In: in, Out: out, Errout: errout,
		Program: openCodeBinName,
		Follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := agent.Follow(ctx, cfg, chosen, s.Starter, end); err != nil {
				return fmt.Errorf("follow OpenCode session %s: %w", label, err)
			}
			return nil
		},
		Status: status, Log: logPath,
	})
	s.Client.Close() // its last reports go to stderr, before the summary
	status.Summary(s.Starter.Started(), project.Repo)
	return err
}

// ExportFailed is the TRANSCRIPT of a session whose last export failed:
// its log, all sent or not, lacks the session's last changes.
const ExportFailed = "last export failed"

// List is the checkout's OpenCode sessions that have a session log here
// (were streamed from it), as rows: the log is what the stream reads, so
// its size and time are the row's; while its exports fail (or when the
// last one did), its TRANSCRIPT is ExportFailed. Nothing of OpenCode runs.
// When git tracks a file of the logs' folder, none is listed
// (refuseTrackedLogs).
func List(ctx context.Context, repo string) ([]agentrun.Listed, error) {
	if err := refuseTrackedLogs(ctx, repo); err != nil {
		return nil, err
	}
	sessions, err := agent.List(repo)
	if err != nil {
		return nil, err //nolint:wrapcheck // its errors name OpenCode
	}
	rows := make([]agentrun.Listed, 0, len(sessions))
	for _, l := range sessions {
		row := agentrun.Listed{Ref: Name + ":" + l.ID, ID: l.ID, Modified: l.Modified, Size: l.Size}
		if l.ExportFailed {
			row.Lacks = ExportFailed
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// openCodeDataDir is OpenCode's data folder, as OpenCode finds it
// ($XDG_DATA_HOME, else ~/.local/share, then opencode), absolute.
func openCodeDataDir() (string, error) {
	data := os.Getenv(xdgDataHomeEnv)
	if strings.TrimSpace(data) == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		data = filepath.Join(home, ".local", "share")
	}
	data, err := filepath.Abs(filepath.Join(data, "opencode"))
	if err != nil {
		return "", fmt.Errorf("resolve OpenCode's data folder: %w", err)
	}
	return data, nil
}

// ListUnstreamed is List with, for `list --unstreamed`, the checkout's
// sessions OpenCode itself lists (agent.Sessions: opencode runs), so a
// session started in OpenCode alone, which has no log here, is offered to
// attach. Without opencode on PATH there are none of those.
func ListUnstreamed(ctx context.Context, repo string) ([]agentrun.Listed, error) {
	rows, err := List(ctx, repo)
	if err != nil {
		return rows, err
	}
	bin, err := findOpenCode()
	if err != nil {
		return rows, nil //nolint:nilerr // no opencode here: no OpenCode sessions to list
	}
	data, err := openCodeDataDir()
	if err != nil {
		return rows, err
	}
	cfg := agent.Config{Repo: repo, Bin: bin, Version: agent.DetectVersion(ctx, bin), DataDir: data, OutputDir: os.TempDir()}
	sessions, err := agent.Sessions(ctx, cfg)
	if err != nil {
		return rows, err //nolint:wrapcheck // its errors name OpenCode
	}
	logged := make(map[string]bool, len(rows))
	for _, r := range rows {
		logged[r.ID] = true
	}
	for _, s := range sessions {
		if !logged[s.ID] {
			rows = append(rows, agentrun.Listed{Ref: Name + ":" + s.ID, ID: s.ID, Modified: s.Modified, Size: s.Size})
		}
	}
	return rows, nil
}

// openCodeCommands says which commands opencode is asked with.
func openCodeCommands(v agent.Version) string {
	switch {
	case v.V1:
		return "OpenCode 1's commands (export)"
	case v.Guessed:
		return "OpenCode 2's commands (session export --standalone), else OpenCode 1's"
	}
	return "OpenCode 2's commands (session export --standalone)"
}

// maxTrackedNamed bounds the tracked files an error names.
const maxTrackedNamed = 3

// refuseTrackedLogs refuses the checkout's OpenCode session logs when git
// tracks a file in their folder (agent.LogFolder). A log is trusted as the
// session's own: a run streams it from line 1, so a resumed
// session's log, if one is there, is streamed as the session. The folder is
// entire stream's own and kept out of git (ExcludeState); a file git tracks
// there was committed by someone, possibly to plant a session's log in a
// repository others clone, so nothing of the folder is used until it is
// removed. Files git doesn't track there were written by the user's own
// processes: cloning, checking out or pulling only writes tracked files.
func refuseTrackedLogs(ctx context.Context, repo string) error {
	tracked, err := agentrun.Tracked(ctx, repo, agent.LogFolder)
	if err != nil {
		return fmt.Errorf("check OpenCode's session logs: %w", err)
	}
	if len(tracked) == 0 {
		return nil
	}
	named := slices.Clone(tracked[:min(len(tracked), maxTrackedNamed)])
	if len(tracked) > len(named) {
		named = append(named, fmt.Sprintf("and %d more", len(tracked)-len(named)))
	}
	return fmt.Errorf("not streaming OpenCode sessions here: git tracks %s (%s), entire stream's own session logs, so they were committed by someone and aren't this user's sessions; remove them (git rm -r %s: the files git tracks only) to stream OpenCode here",
		agent.LogFolder, strings.Join(named, ", "), agent.LogFolder)
}
