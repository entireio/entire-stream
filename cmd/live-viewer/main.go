// Command live-viewer serves a local page that follows live sessions from
// entire-api's v0 live session routes (the stream protocol). It proxies the
// read-only stream routes to entire-api and adds the bearer token, since a
// browser cannot send an Authorization header on its own SSE request and the
// API does not allow this page's origin.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/entireio/entire-stream/internal/acpdebug"
)

//go:embed view.html
var viewHTML []byte

func main() {
	addr := flag.String("addr", "127.0.0.1:8788", "listen address (loopback only)")
	api := flag.String("api", "http://localhost:8082", "entire-api base URL")
	repo := flag.String("repo", "01M5CMNQ3J4T730J7VG190KSD0", "repo ID whose live sessions to follow")
	authContext := flag.String("context", "localhost:8180", "entire CLI login to take the token from (empty: the current one)")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected arguments: %v\n", flag.Args())
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*addr, *api, *repo, *authContext); err != nil {
		log.Fatal(err)
	}
}

func run(addr, api, repo, authContext string) error {
	target, err := url.Parse(api)
	if err != nil || target.Scheme == "" || target.Host == "" {
		return fmt.Errorf("invalid -api %q", api)
	}

	tok := &tokenSource{context: authContext}
	if _, err := tok.get(); err != nil {
		return err
	}

	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = target.Host
			r.Out.Header.Del("Cookie")
			if t, err := tok.get(); err == nil {
				r.Out.Header.Set("Authorization", "Bearer "+t)
			}
		},
		FlushInterval: -1, // SSE: pass every frame through as it arrives
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode == http.StatusUnauthorized {
				tok.reset() // the next request fetches a fresh token
			}
			return nil
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
		if _, err := w.Write(viewHTML); err != nil {
			log.Printf("write page: %v", err)
		}
	})
	mux.HandleFunc("GET /config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]string{"repo": repo, "api": target.String()}); err != nil {
			log.Printf("write config: %v", err)
		}
	})
	// Only the read-only stream routes are proxied, and only with GET, so the
	// token this process holds cannot be used for anything else.
	mux.Handle("GET /api/v0/repos/{repo}/stream/sessions", proxy)
	mux.Handle("GET /api/v0/repos/{repo}/stream/sessions/{session}/events", proxy)
	// The page reads session streams through the mux, over one connection.
	mx := newMux(target, repo, tok)
	mux.HandleFunc("GET /mux", mx.serveStream)
	mux.HandleFunc("POST /mux/{id}/open", mx.open)
	mux.HandleFunc("POST /mux/{id}/close", mx.close)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	if tcp, ok := ln.Addr().(*net.TCPAddr); !ok || !tcp.IP.IsLoopback() {
		return errors.Join(fmt.Errorf("refusing to listen on %s: the proxy holds your token, so it must stay on loopback", ln.Addr()), ln.Close())
	}
	hs := &http.Server{Handler: acpdebug.LoopbackOnly(mux), ReadHeaderTimeout: 10 * time.Second}
	fmt.Fprintf(os.Stdout, "live-viewer: http://%s/ (repo %s via %s)\n", ln.Addr(), repo, target)

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := hs.Shutdown(shutdownCtx); err != nil {
			fmt.Fprintf(os.Stderr, "live-viewer: shutdown: %v\n", err)
		}
	}()
	if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

// tokenSource runs `entire [--context c] auth token` (or reads ENTIRE_TOKEN) and caches the
// result for a few minutes, so an expiring token is picked up again.
type tokenSource struct {
	context string
	mu      sync.Mutex
	tok     string
	at      time.Time
}

const (
	tokenTTL     = 5 * time.Minute
	tokenTimeout = 30 * time.Second // for `entire auth token`, which may refresh the login
)

func (s *tokenSource) get() (string, error) {
	if t := os.Getenv("ENTIRE_TOKEN"); t != "" {
		return t, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tok != "" && time.Since(s.at) < tokenTTL {
		return s.tok, nil
	}
	args := []string{"auth", "token"}
	if s.context != "" {
		args = append([]string{"--context", s.context}, args...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), tokenTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "entire", args...).Output()
	if err != nil {
		return "", fmt.Errorf("entire auth token: %w (or set ENTIRE_TOKEN)", err)
	}
	lines := strings.Fields(strings.TrimSpace(string(out)))
	if len(lines) == 0 {
		return "", errors.New("entire auth token printed nothing")
	}
	s.tok, s.at = lines[len(lines)-1], time.Now()
	return s.tok, nil
}

func (s *tokenSource) reset() {
	s.mu.Lock()
	s.tok = ""
	s.mu.Unlock()
}
