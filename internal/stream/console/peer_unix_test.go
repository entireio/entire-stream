//go:build linux || darwin

package console

import (
	"bufio"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
)

// The socket refuses a peer that runs as another user: the host closes a
// terminal of another user's process unserved and logs why, and a command
// won't attach to a host of another user. The peer credential lookup
// stands in for another user's process (the real lookup's uid plus one),
// so no second OS user is needed; the real lookup still runs, and it lets
// this user's own peer in.
func TestSocketRefusesAnotherUsersPeer(t *testing.T) { //nolint:paralleltest // swaps the process's peer lookup
	shortRunDir(t)
	ln, socket, release, err := listen(t.Context(), testSession)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer ln.Close()
	accept := func() (client, server net.Conn) {
		t.Helper()
		accepted := make(chan net.Conn, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				close(accepted)
				return
			}
			accepted <- c
		}()
		client, err := (&net.Dialer{}).DialContext(t.Context(), "unix", socket)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		server, ok := <-accepted
		if !ok {
			t.Fatal("no connection accepted")
		}
		t.Cleanup(func() { _ = server.Close() })
		return client, server
	}

	_, own := accept()
	if err := peerIsThisUser(own); err != nil {
		t.Fatalf("this user's own peer refused: %v", err)
	}

	peerUIDOf = func(c net.Conn) (int, error) {
		uid, err := peerUID(c)
		return uid + 1, err
	}
	t.Cleanup(func() { peerUIDOf = peerUID })

	r := newHostRig(t, true)
	client, server := accept()
	served := make(chan struct{})
	go func() {
		defer close(served)
		r.h.terminal(server)
	}()
	if err := client.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(client).ReadString('\n'); !errors.Is(err, io.EOF) || line != "" {
		t.Fatalf("another user's terminal got %q (%v), want the socket closed unserved", line, err)
	}
	<-served
	if !slices.ContainsFunc(r.log, func(s string) bool { return strings.HasPrefix(s, "console: refused a terminal: uid ") }) {
		t.Fatalf("logged %q, want the refusal and the uid", r.log)
	}

	if conn, err := dialHost(t.Context(), socket); err == nil || !strings.Contains(err.Error(), "not attaching") {
		if conn != nil {
			_ = conn.Close()
		}
		t.Fatalf("attached to another user's host: %v", err)
	}
}
