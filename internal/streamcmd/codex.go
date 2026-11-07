package streamcmd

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

	"github.com/entireio/entire-stream/internal/codex"
)

// codexBinName is the codex program, found on PATH, and the command's name
// for Codex: entire stream codex, codex:<id>.
const codexBinName = "codex"

// codexOptions are `entire stream codex`'s flags and the arguments after
// them, which go to codex.
type codexOptions struct {
	streamOptions

	args []string
}

// codexFlags defines `entire stream codex`'s flags on o.
func codexFlags(o *codexOptions, errout io.Writer) *flag.FlagSet {
	flags := newFlagSet("entire stream codex", codexUsage, codexAbout, errout)
	o.define(flags) // streamOptions'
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

// runCodex is `entire stream codex`: it runs plain codex in this terminal,
// with its arguments (resume --last made resume <id>), and streams the
// session they choose (chooseCodexSession) to entire-api from its saved
// rollout files, exiting with codex's exit code (an *ExitCodeError when it
// isn't 0).
func runCodex(ctx context.Context, args []string, in io.Reader, out, errout io.Writer) error {
	o, err := parseCodexFlags(args, errout)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("parse stream codex flags: %w", err)
	}
	codexBin, err := exec.LookPath(codexBinName)
	if err != nil {
		return fmt.Errorf("find codex on PATH: %w", err)
	}
	project, err := resolveCheckout(ctx, ".")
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
	status := &statusWriter{w: errout, agent: codex.AgentName, program: codexBinName}
	cfg := codex.Config{Repo: project.Repo, CodexHome: home, Report: status.line}
	dir := launchDir(project.Repo)
	resolver := codexResolver{
		expect: func(dir string) (codex.Session, error) { return codex.Expect(cfg, dir) },
		resume: func(id string) (codex.Session, error) { return codex.Resume(cfg, id) },
		latest: func(dir string) (codex.Listed, error) {
			l, err := codex.Latest(cfg, dir)
			if err == nil {
				status.printf("resume --last: Codex session %s (in %s, last changed %s)", l.ID, printable(relativeDir(project.Repo, l.Dir)), l.Updated.Local().Format(time.DateTime))
			}
			return l, err //nolint:wrapcheck // codex's errors name Codex
		},
	}
	session, codexArgs, err := chooseCodexSession(o.args, dir, resolver)
	if err != nil {
		return err
	}
	// Run codex where a resumed session ran, as for the other agents.
	if session.ID != "" && resolved(session.Dir) != resolved(dir) {
		if info, err := os.Stat(session.Dir); err == nil && info.IsDir() {
			dir = session.Dir
			status.printf("resuming Codex session %s in %s, where it ran", session.ID, printable(relativeDir(project.Repo, dir)))
		}
	}

	// A new session has no ID until Codex writes its file: its stream
	// claims it when it opens.
	s, err := startStreaming(ctx, o.streamOptions, project, session.ID, status, codex.AgentName, "entire stream "+codexBinName)
	if err != nil {
		return err
	}
	defer s.client.Close()
	// A session's rollout log is touched only under its stream state lock,
	// and a new session can't be told apart while another codex runs here.
	cfg.Claim, cfg.OtherCodex = s.client.Claim, otherCodex
	logPath, err := runLog(project.Repo, codexBinName, session.ID)
	if err != nil {
		return err
	}
	if session.ID == "" {
		// A new session is the first new rollout after the day folders'
		// files are noted: note them again, as late as possible, so a
		// session another codex starts there meanwhile isn't taken for it.
		if session, err = codex.Expect(cfg, dir); err != nil {
			return fmt.Errorf("the Codex session to launch: %w", err)
		}
	}
	label := cmp.Or(session.ID, "(new)")
	err = launch(ctx, launchConfig{
		bin: codexBin, args: codexArgs, dir: dir, env: env, in: in, out: out, errout: errout,
		agent: codexBinName,
		follow: func(ctx context.Context, end <-chan struct{}) error {
			if err := codex.Follow(ctx, cfg, session, s.starter, end); err != nil {
				return fmt.Errorf("follow Codex session %s: %w", label, err)
			}
			return nil
		},
		status: status, log: logPath,
	})
	s.client.Close() // its last reports go to stderr, before the summary
	status.summary(s.starter.started(), project.Repo, true)
	return err
}

// attachCodex is runAttach for codex:<id>: any Codex session of the
// checkout (codex, codex exec, an IDE's or an app-server's), followed
// through its saved rollout file in Codex's home until Ctrl-C. It needs
// no codex.
func attachCodex(ctx context.Context, o streamOptions, ref, id string, errout io.Writer) error {
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return err
	}
	status := &statusWriter{w: errout, agent: codex.AgentName, program: codexBinName}
	cfg := codex.Config{Repo: project.Repo, CodexHome: home, Report: status.line}
	if lower := strings.ToLower(id); codex.ValidID(lower) {
		id = lower // Codex's IDs are lower case; accept them in any
	}
	rollout, err := codex.LocateRollout(cfg, id)
	if err != nil {
		return fmt.Errorf("attach %s: %w", ref, err)
	}

	return attachSession(ctx, o, project, status, id, printable(rollout.CWD), func(ctx context.Context, st *linkStarter) error {
		return codex.FollowRollout(ctx, cfg, rollout, st)
	})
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

// codexListed is the checkout's Codex sessions, from their saved files in
// Codex's home ($CODEX_HOME, else ~/.codex), as rows (size unknown).
// Nothing of Codex runs.
func codexListed(ctx context.Context, repo string, errout io.Writer) ([]listed, error) {
	home, err := codexHome(os.Getenv(codexHomeEnv))
	if err != nil {
		return nil, err
	}
	sessions, err := codex.List(ctx, codex.Config{Repo: repo, CodexHome: home,
		Report: func(msg string) { fmt.Fprintln(errout, msg) }})
	if err != nil {
		return nil, err //nolint:wrapcheck // codex's errors name Codex
	}
	rows := make([]listed, 0, len(sessions))
	for _, l := range sessions {
		rows = append(rows, listed{ref: "codex:" + l.ID, id: l.ID, dir: l.Dir, modified: l.Updated, size: -1})
	}
	return rows, nil
}
