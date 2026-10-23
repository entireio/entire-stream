//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// runOutageProxy forwards TCP connections from listen to apiURL's host until
// ctx ends. SIGUSR1 starts an outage: every open connection is dropped and
// the listener closed, so new connections are refused. SIGUSR2 ends it.
func runOutageProxy(ctx context.Context, listen, apiURL string, out io.Writer) error {
	u, err := url.Parse(apiURL)
	if err != nil || u.Host == "" {
		return fmt.Errorf("--api %q: not a URL with a host", apiURL)
	}
	upstream := u.Host
	if u.Port() == "" {
		port := "80"
		if u.Scheme == "https" {
			port = "443"
		}
		upstream = net.JoinHostPort(u.Hostname(), port)
	}
	logf := func(format string, args ...any) {
		fmt.Fprintf(out, "%s proxy: "+format+"\n", append([]any{time.Now().Format("15:04:05.000")}, args...)...)
	}
	p := &outageProxy{upstream: upstream, conns: map[net.Conn]struct{}{}, logf: logf}
	if err := p.listen(ctx, listen); err != nil {
		return err
	}
	logf("forwarding %s to %s (pid %d; SIGUSR1 starts an outage, SIGUSR2 ends it)", listen, upstream, os.Getpid())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGUSR1, syscall.SIGUSR2)
	defer signal.Stop(sig)
	for {
		select {
		case <-ctx.Done():
			p.outage()
			return nil
		case s := <-sig:
			if s == syscall.SIGUSR1 {
				logf("outage: dropped %d connections, refusing new ones", p.outage())
				continue
			}
			if err := p.listen(ctx, listen); err != nil {
				logf("ending the outage: %v", err)
				continue
			}
			logf("outage over: accepting connections again")
		}
	}
}

// outageProxy is a TCP forwarder that can drop everything at once.
type outageProxy struct {
	upstream string
	logf     func(format string, args ...any)

	mu    sync.Mutex
	ln    net.Listener // nil during an outage
	conns map[net.Conn]struct{}
}

// listen starts accepting on addr, unless it already does.
func (p *outageProxy) listen(ctx context.Context, addr string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		return nil
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	p.ln = ln
	go p.accept(ctx, ln)
	return nil
}

// outage closes the listener and every connection; it returns how many
// connections it dropped.
func (p *outageProxy) outage() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
		p.ln = nil
	}
	n := len(p.conns)
	for c := range p.conns {
		_ = c.Close()
	}
	clear(p.conns)
	return n
}

func (p *outageProxy) accept(ctx context.Context, ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				p.logf("accept: %v", err)
			}
			return
		}
		go p.forward(ctx, c)
	}
}

// track adds conns to the open connections; false when an outage started
// in the meantime.
func (p *outageProxy) track(conns ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln == nil {
		return false
	}
	for _, c := range conns {
		p.conns[c] = struct{}{}
	}
	return true
}

func (p *outageProxy) untrack(conns ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range conns {
		delete(p.conns, c)
		_ = c.Close()
	}
}

func (p *outageProxy) forward(ctx context.Context, down net.Conn) {
	up, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", p.upstream)
	if err != nil {
		p.logf("dial %s: %v", p.upstream, err)
		_ = down.Close()
		return
	}
	if !p.track(down, up) {
		_ = down.Close()
		_ = up.Close()
		return
	}
	defer p.untrack(down, up)
	// Either side ending (or an outage closing both) ends the connection.
	done := make(chan error, 2)
	go func() { _, err := io.Copy(up, down); done <- err }()
	go func() { _, err := io.Copy(down, up); done <- err }()
	if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
		p.logf("connection: %v", err)
	}
}
