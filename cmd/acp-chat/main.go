// Command acp-chat is a terminal chat client that spawns an ACP agent over
// stdio and mirrors the live session to an ACP debug server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/acpchat"
	"github.com/entireio/entire-stream/internal/acpclient"
)

const shutdownTimeout = 5 * time.Second

func main() {
	server := flag.String("server", "http://127.0.0.1:8787/acp", "ACP server URL to mirror the session to (empty disables mirroring)")
	agent := flag.String("agent", "npx -y @agentclientprotocol/claude-agent-acp", "agent command; split on whitespace, quoting is not supported")
	cwd := flag.String("cwd", "", "agent working directory (default: a new temp directory)")
	handle := flag.String("as", defaultHandle(), "handle to chat as")
	ask := flag.Bool("ask", false, "ask before granting agent permission requests")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %v\n", flag.Args())
		flag.Usage()
		os.Exit(2)
	}
	argv := strings.Fields(*agent)
	if len(argv) == 0 {
		fmt.Fprintln(os.Stderr, "acp-chat: --agent is empty")
		os.Exit(2)
	}
	if *cwd == "" {
		dir, err := os.MkdirTemp("", "acp-chat-")
		if err != nil {
			fmt.Fprintf(os.Stderr, "acp-chat: %v\n", err)
			os.Exit(1)
		}
		*cwd = dir
	}
	fmt.Printf("agent working directory: %s\n", *cwd)

	os.Exit(run(argv, acpchat.Options{
		In: os.Stdin, Out: os.Stdout, Server: *server, Cwd: *cwd, Handle: *handle, Ask: *ask,
	}))
}

func defaultHandle() string {
	if u := os.Getenv("USER"); u != "" {
		return u
	}
	return "user"
}

func run(argv []string, opts acpchat.Options) int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	chat := acpchat.New(opts)
	conn, cmd, err := acpclient.Spawn(ctx, chat, argv[0], argv[1:]...)
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			fmt.Fprintf(os.Stderr, "acp-chat: starting agent %q: %v (is Node/npx installed?)\n", argv[0], err)
		} else {
			fmt.Fprintf(os.Stderr, "acp-chat: starting agent %q: %v\n", argv[0], err)
		}
		return 1
	}

	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigs)
	go func() {
		<-sigs
		chat.Cancel()
		fmt.Fprintln(os.Stderr, "(cancelling — press Ctrl-C again to quit)")
		<-sigs
		cancel()
	}()

	runErr := chat.Run(ctx, conn)
	shutdownAgent(conn, cmd)

	closeCtx, closeCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer closeCancel()
	if err := chat.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "acp-chat: closing mirror: %v\n", err)
	}

	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		fmt.Fprintf(os.Stderr, "acp-chat: %v\n", runErr)
		return 1
	}
	return 0
}

// shutdownAgent closes the agent's stdin and waits up to shutdownTimeout for
// it to exit, killing it if it does not.
func shutdownAgent(conn *acpclient.Conn, cmd *exec.Cmd) {
	_ = conn.Close()
	exited := make(chan struct{})
	go func() {
		<-conn.Done()
		_ = cmd.Wait()
		close(exited)
	}()
	select {
	case <-exited:
	case <-time.After(shutdownTimeout):
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		<-exited
	}
}
