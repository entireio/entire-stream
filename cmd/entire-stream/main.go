// Command entire-stream is the Entire CLI plugin behind `entire stream`: it
// streams an existing Claude Code or Codex session to an ACP server. The
// Entire CLI runs it for `entire stream ...` with the arguments that follow.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/entireio/entire-stream/internal/stream"
	"golang.org/x/term"
)

const usage = `usage: entire stream [<session-id>] [--server URL] [--transcript PATH] [--plain]
       entire stream stop <session-id>
       entire stream list
       entire stream setup claude [--remove] [--settings PATH]

Streams an existing Claude Code or Codex session's new turns to an ACP
server until stopped. Without a session it shows a picker. The server
defaults to $ENTIRE_STREAM_SERVER.

  <session-id>         a Claude Code session seen by the entire-stream hooks,
                       or a thread loaded in the shared Codex app-server daemon
  claude:<id>, codex:<id>  the same, naming the provider explicitly
  --transcript PATH    Claude: the transcript of a session started before setup
  --plain              print status lines instead of the status screen
`

const (
	cmdHelp        = "help"
	providerClaude = "claude"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) > 0 && args[0] == "stream" { // tolerate a caller that passes it
		args = args[1:]
	}
	flags, pos, err := parseFlags(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "entire-stream:", err)
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	cmd := ""
	if len(pos) > 0 {
		cmd = pos[0]
	}
	switch cmd {
	case cmdHelp, "-h", "--help":
		fmt.Fprint(os.Stdout, usage)
		return 0
	case "version":
		fmt.Fprintln(os.Stdout, "entire-stream", stream.Version)
		return 0
	case "hook": // internal: Claude Code hook command
		if len(pos) == 2 && pos[1] == providerClaude {
			stream.Hook(os.Stdin)
		}
		return 0 // a hook must never fail the user's session
	case "setup":
		if len(pos) != 2 || pos[1] != providerClaude {
			fmt.Fprint(os.Stderr, usage)
			return 2
		}
		settings := flags["settings"]
		if settings == "" {
			var err error
			if settings, err = stream.DefaultClaudeSettings(); err != nil {
				return report(err)
			}
		}
		return report(stream.SetupClaude(os.Stdout, settings, flags["remove"] != ""))
	case "stop":
		if len(pos) != 2 {
			fmt.Fprint(os.Stderr, usage)
			return 2
		}
		ref, err := stream.RunningRef(pos[1])
		if err != nil {
			return report(err)
		}
		return report(stream.Stop(os.Stdout, ref))
	case "list":
		stream.List(context.Background(), os.Stdout)
		return 0
	case "probe-codex": // development: record a thread's raw daemon traffic
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		thread := ""
		if len(pos) > 1 {
			thread = pos[1]
		}
		return report(stream.ProbeCodex(ctx, thread, os.Stdout))
	}

	server := flags["server"]
	if server == "" {
		server = os.Getenv("ENTIRE_STREAM_SERVER")
	}
	opts := stream.Options{Server: server, Transcript: flags["transcript"]}
	tty := term.IsTerminal(int(os.Stdout.Fd())) && term.IsTerminal(int(os.Stdin.Fd())) && flags["plain"] == ""
	if cmd == "" {
		if !tty {
			fmt.Fprintln(os.Stderr, "entire-stream: no session given and no terminal for the picker; pass <provider>:<session-id>")
			return 2
		}
		ref, ok, err := stream.Pick(context.Background())
		if err != nil {
			return report(err)
		}
		if !ok {
			return 0
		}
		opts.Ref = ref
	} else {
		if len(pos) > 1 {
			fmt.Fprint(os.Stderr, usage)
			return 2
		}
		var ref stream.Ref
		if opts.Transcript != "" && !strings.Contains(cmd, ":") {
			ref = stream.Ref{Provider: providerClaude, ID: cmd} // --transcript is Claude's
		} else if ref, err = stream.FindRef(context.Background(), cmd); err != nil {
			return report(err)
		}
		opts.Ref = ref
	}
	if opts.Ref.Provider != providerClaude && opts.Transcript != "" {
		return report(errors.New("--transcript applies to claude sessions only"))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if tty {
		return report(stream.RunScreen(ctx, opts))
	}
	err = stream.Run(ctx, opts, stream.PlainOutput(os.Stdout))
	return report(err)
}

// parseFlags splits --name value / --name=value flags from positionals.
func parseFlags(args []string) (map[string]string, []string, error) {
	valued := map[string]bool{"server": true, "transcript": true, "settings": true}
	boolean := map[string]bool{"plain": true, "remove": true}
	flags := map[string]string{}
	var pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "--") || a == "--" {
			if a != "--" {
				pos = append(pos, a)
			}
			continue
		}
		name, val, hasVal := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		switch {
		case name == cmdHelp:
			pos = append([]string{cmdHelp}, pos...)
		case boolean[name]:
			flags[name] = "1"
		case valued[name] && hasVal:
			flags[name] = val
		case valued[name] && i+1 < len(args):
			i++
			flags[name] = args[i]
		case valued[name]:
			return nil, nil, fmt.Errorf("--%s needs a value", name)
		default:
			return nil, nil, fmt.Errorf("unknown flag --%s", name)
		}
	}
	return flags, pos, nil
}

func report(err error) int {
	if err != nil {
		fmt.Fprintln(os.Stderr, "entire-stream:", err)
		return 1
	}
	return 0
}
