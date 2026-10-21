package streamcmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/entireio/entire-stream/internal/claudehooks"
	"github.com/entireio/entire-stream/internal/stream"
	"golang.org/x/term"
)

// defaultServer is main's local debug endpoint, also the Codex default.
const defaultServer = "http://127.0.0.1:8787/acp"

// runList prints both providers' sessions; nothing is installed or started.
func runList(ctx context.Context, args []string, out, errout io.Writer) error {
	flags := flag.NewFlagSet("entire stream list", flag.ContinueOnError)
	flags.SetOutput(errout)
	cwd := flags.String("cwd", ".", "Checkout whose Claude transcripts to list")
	home := flags.String("claude-config-dir", os.Getenv("CLAUDE_CONFIG_DIR"), "Claude home (default ~/.claude)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse list flags: %w", err)
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	src := stream.ClaudeSource{}
	if project, err := claudehooks.Resolve(ctx, *cwd); err != nil {
		src.Err = err
	} else {
		src.Repo = project.Repo
		src.Home, src.Err = claudeHome(*home)
	}
	stream.List(ctx, out, src)
	return nil
}

// claudeHome is main's Claude home rule: the flag or CLAUDE_CONFIG_DIR, else ~/.claude.
func claudeHome(home string) (string, error) {
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = filepath.Join(userHome, ".claude")
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Claude home: %w", err)
	}
	return abs, nil
}

// runCodex streams one explicitly selected Codex thread and its subagents
// in the foreground, with the status screen on a terminal.
func runCodex(ctx context.Context, ref string, args []string, errout io.Writer) error {
	flags := flag.NewFlagSet("entire stream codex:<thread-id>", flag.ContinueOnError)
	flags.SetOutput(errout)
	server := flags.String("server", firstNonEmpty(os.Getenv("ENTIRE_STREAM_SERVER"), defaultServer), "ACP endpoint ($ENTIRE_STREAM_SERVER)")
	plain := flags.Bool("plain", false, "Print status lines instead of the status screen")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse codex flags: %w", err)
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	id := strings.TrimPrefix(ref, "codex:")
	if id == "" || strings.ContainsAny(id, " /\\:") {
		return fmt.Errorf("invalid Codex thread ID %q", id)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	opts := stream.Options{Ref: stream.Ref{Provider: "codex", ID: id}, Server: *server}
	var err error
	if !*plain && term.IsTerminal(int(os.Stdout.Fd())) && term.IsTerminal(int(os.Stdin.Fd())) {
		err = stream.RunScreen(ctx, opts)
	} else {
		err = stream.Run(ctx, opts, stream.PlainOutput(os.Stdout))
	}
	if err != nil {
		return fmt.Errorf("stream codex:%s: %w", id, err)
	}
	return nil
}

func firstNonEmpty(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}
