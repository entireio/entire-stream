// Command acp-debug-server is a local ACP Streamable HTTP endpoint that logs
// everything it receives. Point an ACP client (e.g. entire stream) at
// http://<addr>/acp.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/acpdebug"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8787", "listen address (127.0.0.1:0 picks a free port; a non-loopback address exposes logged secrets to the network)")
	jsonlPath := flag.String("jsonl", "", "also write one JSON record per message to this file")
	compact := flag.Bool("compact", false, "omit message bodies from the log (summaries and events only)")
	full := flag.Bool("full", false, "print message bodies unabbreviated")
	// Temporary stopgap until the real CLI sender exists: forward observer
	// sessions to entire-api's v0 live-session ingest (internal/acpdebug/forward.go).
	fwdAPI := flag.String("forward-api", "", "TEMPORARY: also forward observer sessions to this entire-api base URL (e.g. http://localhost:8082); off when empty")
	fwdRepoID := flag.String("forward-repo-id", "", "TEMPORARY: the repo's id in entire-api, a ULID (with --forward-api)")
	fwdToken := flag.String("forward-token", "", "TEMPORARY: bearer token for --forward-api (default: the output of 'entire auth token --context <--forward-context>')")
	fwdContext := flag.String("forward-context", "localhost:8180", "TEMPORARY: entire login context for the default --forward-token")
	fwdWeb := flag.String("forward-web", "http://localhost:5173", "TEMPORARY: entire.io base URL for the printed live links")
	fwdSlug := flag.String("forward-repo-slug", "", "TEMPORARY: forge/project/repo, to print each session's live link")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %v\n", flag.Args())
		flag.Usage()
		os.Exit(2)
	}

	opts := acpdebug.Options{Out: os.Stdout, Compact: *compact, Full: *full}
	if *fwdAPI != "" {
		fwd, err := forwardOptions(*fwdAPI, *fwdRepoID, *fwdToken, *fwdContext, *fwdWeb, *fwdSlug)
		if err != nil {
			fmt.Fprintln(os.Stderr, "acp-debug-server:", err)
			os.Exit(2)
		}
		opts.Forward = fwd
		fmt.Fprintf(os.Stdout, "acp-debug-server: TEMPORARY stopgap: forwarding observer sessions to %s (repo %s)\n", *fwdAPI, *fwdRepoID)
	}
	if *jsonlPath != "" {
		f, err := openJSONL(*jsonlPath)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		opts.JSONL = f
	}

	srv := acpdebug.New(opts)
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())

	hs := newHTTPServer(mux, headerTimeout)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	// On loopback, also refuse requests addressed to any other host name, so
	// a DNS-rebinding web page cannot read the debug endpoints.
	if tcp, ok := ln.Addr().(*net.TCPAddr); ok && tcp.IP.IsLoopback() {
		hs.Handler = acpdebug.LoopbackOnly(mux)
	} else {
		fmt.Fprintf(os.Stderr, "acp-debug-server: WARNING: listening on %s, which is reachable beyond this machine; anyone who can connect can read logged messages, including MCP secrets, via /debug/messages\n", ln.Addr())
	}
	fmt.Printf("acp-debug-server listening on http://%s/acp (HTTP/1.1 + h2c); debug: http://%s/debug/view, /debug/sessions, /debug/messages/{#}\n", ln.Addr(), ln.Addr())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		srv.Close()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := hs.Shutdown(shutdownCtx); err != nil {
			fmt.Fprintf(os.Stderr, "acp-debug-server: shutdown: %v\n", err)
		}
	}()

	if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-shutdownDone // let Shutdown finish draining before the deferred JSONL close
}

// forwardOptions builds the temporary forwarder's options, reading the
// token from the entire CLI when none is given.
func forwardOptions(api, repoID, token, loginContext, web, slug string) (*acpdebug.ForwardOptions, error) {
	if repoID == "" {
		return nil, errors.New("--forward-api needs --forward-repo-id")
	}
	if token == "" {
		out, err := exec.CommandContext(context.Background(), "entire", "auth", "token", "--context", loginContext).Output() //nolint:gosec // fixed program; the context is the user's own flag
		if err != nil {
			return nil, fmt.Errorf("entire auth token --context %s: %w (log in, or pass --forward-token)", loginContext, err)
		}
		if token = strings.TrimSpace(string(out)); token == "" {
			return nil, errors.New("entire auth token printed nothing; pass --forward-token")
		}
	}
	opts := &acpdebug.ForwardOptions{API: api, RepoID: repoID, Token: token, Out: os.Stdout, LoginContext: loginContext}
	if slug != "" {
		opts.ViewerBase = strings.TrimRight(web, "/") + "/" + strings.Trim(slug, "/") + "/live/"
	}
	return opts, nil
}

// headerTimeout bounds how long a client may take to send request headers.
const headerTimeout = 10 * time.Second

// newHTTPServer serves h over HTTP/1.1 and unencrypted HTTP/2 (h2c), which
// the RFD requires. Slow request headers are cut off after headerTimeout.
// On an h2c connection Go keeps that header deadline for the whole
// connection, which would end every SSE stream on it headerTimeout after
// connecting; so once a connection is active its read deadline is cleared.
// HTTP/1.1 sets the header deadline again before each request.
func newHTTPServer(h http.Handler, headerTimeout time.Duration) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	return &http.Server{
		Handler:           h,
		Protocols:         &protocols,
		ReadHeaderTimeout: headerTimeout,
		ConnState: func(c net.Conn, st http.ConnState) {
			if st == http.StateActive {
				_ = c.SetReadDeadline(time.Time{})
			}
		},
	}
}

// openJSONL creates (or truncates) the JSONL file readable only by its
// owner: it holds full message bodies, including any secrets in them.
func openJSONL(path string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Clean(path), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	// The mode above applies only to a new file.
	if err := f.Chmod(0o600); err != nil {
		return nil, errors.Join(fmt.Errorf("make %s private: %w", path, err), f.Close())
	}
	return f, nil
}
