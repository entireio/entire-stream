//nolint:goconst // the channel's event kinds, as tests expect them
package livestream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func sse(t *testing.T, w http.ResponseWriter, event, id, data string) {
	t.Helper()
	if id != "" {
		writeString(t, w, "id: "+id+"\n")
	}
	writeString(t, w, "event: "+event+"\ndata: "+data+"\n\n")
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// The channel hands over the snapshot, then each command in order; a
// reconnect event reconnects at once with Last-Event-ID, and the next
// connection starts with a snapshot again.
func TestHostChannelSnapshotCommandsAndReconnect(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	var mu sync.Mutex
	var seen []string // host_id and Last-Event-ID per connection
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v0/repos/R1/stream/sessions/s1/host/channel" || r.Header.Get("Accept") != "text/event-stream" {
			http.NotFound(w, r)
			return
		}
		n := conns.Add(1)
		mu.Lock()
		seen = append(seen, r.URL.Query().Get("host_id")+" "+r.Header.Get("Last-Event-ID"))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		sse(t, w, "snapshot", "", fmt.Sprintf(`{"inbox":[{"seq":%d,"text":"from the web"}],"permissions":[{"requestId":"toolu_1","webAnswer":{"decision":"allow","reason":""}}],"turn":{"turnId":"t3","phase":"active"},"lastEventId":17}`, n))
		if n == 1 {
			writeString(t, w, ": ping 1796000000000\n\n")
			sse(t, w, "prompt", "", `{"seq":2,"text":"second"}`)
			sse(t, w, "permission.answer", "", `{"requestId":"toolu_1","decision":"deny","reason":"no"}`)
			sse(t, w, "interrupt", "18", `{"turnId":"t3","via":"web"}`)
			sse(t, w, "reconnect", "", `{"reason":"max_duration"}`)
			return
		}
		sse(t, w, "end", "19", `{"via":"web"}`)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}, MinBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond})
	t.Cleanup(c.Close)
	var got []string
	var drops int
	ctx, cancel := context.WithCancel(t.Context())
	err := c.HostChannel(ctx, "s1", "01HOST", func(cmd ConsoleCommand) {
		switch cmd.Kind {
		case "snapshot":
			s := cmd.Snapshot
			got = append(got, fmt.Sprintf("snapshot %d %s %s/%s %s %s", s.Inbox[0].Seq, s.Inbox[0].Text, s.Turn.TurnID, s.Turn.Phase,
				s.Permissions[0].RequestID, s.Permissions[0].WebAnswer.Decision))
		case "prompt":
			got = append(got, fmt.Sprintf("prompt %d %s", cmd.Seq, cmd.Text))
		case "permission.answer":
			got = append(got, "answer "+cmd.RequestID+" "+cmd.Decision+" "+cmd.Reason)
		case "interrupt":
			got = append(got, fmt.Sprintf("interrupt %s %s #%d", cmd.TurnID, cmd.Via, cmd.EventID))
		case "end":
			got = append(got, fmt.Sprintf("end %s #%d", cmd.Via, cmd.EventID))
			cancel()
		}
	}, func(err error) {
		if err != nil {
			drops++
		}
	})
	if err != nil {
		t.Fatalf("HostChannel = %v, want nil once ctx ends", err)
	}
	want := "[snapshot 1 from the web t3/active toolu_1 allow prompt 2 second answer toolu_1 deny no interrupt t3 web #18 " +
		"snapshot 2 from the web t3/active toolu_1 allow end web #19]"
	if fmt.Sprint(got) != want {
		t.Fatalf("got  %v\nwant %s", got, want)
	}
	if drops != 0 {
		t.Fatalf("%d drops reported for the server's routine reconnect", drops)
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(seen) != "[01HOST  01HOST 18]" {
		t.Fatalf("connections %q: want host_id each time, Last-Event-ID only on the reconnect", seen)
	}
}

func TestHostChannelRefusals(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		status int
		body   string
		check  func(error) bool
	}{
		{"old server", 404, `404 page not found`, func(err error) bool { return errors.Is(err, ErrConsoleUnsupported) }},
		{"second host", 409, `{"error":"this session is already running on mbp-2","code":"host_connected","detail":"mbp-2"}`, func(err error) bool {
			he, ok := errors.AsType[*HostConnectedError](err)
			return ok && he.Machine == "mbp-2"
		}},
		{"login", 401, `{}`, func(err error) bool { return errors.Is(err, ErrUnauthorized) }},
		{"forbidden", 200, "event: forbidden\ndata: {\"reason\":\"access_revoked\"}\n\n", func(err error) bool { return errors.Is(err, ErrChannelForbidden) }},
		{"no push", 403, `{"error":"push access required"}`, func(err error) bool {
			re, ok := errors.AsType[*ReadError](err)
			return ok && re.StatusCode == http.StatusForbidden
		}},
		{"bad request", 422, `{"error":"host_id must be a ULID"}`, func(err error) bool {
			re, ok := errors.AsType[*ReadError](err)
			return ok && re.StatusCode == http.StatusUnprocessableEntity
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				writeString(t, w, tt.body)
			}))
			t.Cleanup(srv.Close)
			c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}})
			t.Cleanup(c.Close)
			err := c.HostChannel(t.Context(), "s1", "01HOST", func(ConsoleCommand) { t.Error("a command from a refused channel") }, func(error) {})
			if !tt.check(err) {
				t.Fatalf("HostChannel = %v", err)
			}
			if context.Cause(c.ctx) != nil {
				t.Fatal("a refused channel stopped the client's transcript streams")
			}
		})
	}
}

// 404 no_live_session (the session is not open yet) is retried, not taken
// for an old server.
func TestHostChannelWaitsForTheSession(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if conns.Add(1) < 3 {
			w.WriteHeader(http.StatusNotFound)
			writeString(t, w, `{"error":"no live session","code":"no_live_session"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		sse(t, w, "snapshot", "", `{"inbox":[],"permissions":[],"lastEventId":0}`)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}, MinBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond})
	t.Cleanup(c.Close)
	ctx, cancel := context.WithCancel(t.Context())
	if err := c.HostChannel(ctx, "s1", "01HOST", func(cmd ConsoleCommand) {
		if cmd.Kind == "snapshot" {
			cancel()
		}
	}, func(error) {}); err != nil {
		t.Fatal(err)
	}
	if n := conns.Load(); n != 3 {
		t.Fatalf("%d connections, want 3", n)
	}
}

// A connection silent for longer than ChannelIdle (no event, no ping) is
// dropped and reopened.
func TestHostChannelIdleReconnects(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conns.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		sse(t, w, "snapshot", "", `{}`)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}, ChannelIdle: 50 * time.Millisecond, MinBackoff: time.Millisecond})
	t.Cleanup(c.Close)
	ctx, cancel := context.WithCancel(t.Context())
	snapshots := 0
	if err := c.HostChannel(ctx, "s1", "01HOST", func(ConsoleCommand) {
		if snapshots++; snapshots == 3 {
			cancel()
		}
	}, func(error) {}); err != nil {
		t.Fatal(err)
	}
}

// The cursor (Last-Event-ID) is a connection's snapshot lastEventId when
// the connection replayed nothing (opened without Last-Event-ID), then the
// last command frame's id; a snapshot of a connection that replays never
// moves it.
func TestHostChannelLastEventIDIsTheLastCommands(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := conns.Add(1)
		mu.Lock()
		seen = append(seen, r.Header.Get("Last-Event-ID"))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		sse(t, w, "snapshot", "", fmt.Sprintf(`{"inbox":[],"permissions":[],"lastEventId":%d}`, 40+10*n))
		switch n {
		case 1:
			sse(t, w, "reconnect", "", `{"reason":"max_duration"}`)
		case 2:
			sse(t, w, "interrupt", "61", `{"turnId":"t1","by":"web"}`)
			sse(t, w, "reconnect", "", `{"reason":"max_duration"}`)
		default:
			<-r.Context().Done()
		}
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}, MinBackoff: time.Millisecond})
	t.Cleanup(c.Close)
	ctx, cancel := context.WithCancel(t.Context())
	if err := c.HostChannel(ctx, "s1", "01HOST", func(ConsoleCommand) {
		if conns.Load() == 3 {
			cancel()
		}
	}, func(error) {}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(seen) != "[ 50 61]" {
		t.Fatalf("Last-Event-IDs %q, want none, the first snapshot's 50, then the interrupt's 61 (not the second snapshot's 60)", seen)
	}
}

// A host that has seen no command reconnects with its first snapshot's
// cursor, so an end posted while it was away is replayed.
func TestHostChannelReplaysWhatCameDuringADrop(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := conns.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if n == 1 {
			sse(t, w, "snapshot", "", `{"inbox":[],"permissions":[],"lastEventId":7}`)
			return // a drop; the page's end is logged as 8 meanwhile
		}
		sse(t, w, "snapshot", "", `{"inbox":[],"permissions":[],"lastEventId":8}`)
		if r.Header.Get("Last-Event-ID") == "7" {
			sse(t, w, "end", "8", `{"via":"web"}`)
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}, MinBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond})
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var ended bool
	if err := c.HostChannel(ctx, "s1", "01HOST", func(cmd ConsoleCommand) {
		if cmd.Kind == "end" {
			ended = true
			cancel()
		}
	}, func(error) {}); err != nil {
		t.Fatal(err)
	}
	if !ended {
		t.Fatal("the end posted during the drop was never replayed")
	}
}

// The server's reconnect is followed after a short delay, never in a
// tight loop.
func TestHostChannelReconnectWaits(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conns.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		sse(t, w, "snapshot", "", `{}`)
		sse(t, w, "reconnect", "", `{"reason":"host_replaced"}`)
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}})
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*reconnectDelay)
	defer cancel()
	if err := c.HostChannel(ctx, "s1", "01HOST", func(ConsoleCommand) {}, func(error) {}); err != nil {
		t.Fatal(err)
	}
	if n := conns.Load(); n > 11 {
		t.Fatalf("%d connections in 10 reconnect delays", n)
	}
}

// unavailable (the server's transient failure, an auth check that failed
// for now) is a reconnect, never the end.
func TestHostChannelUnavailableReconnects(t *testing.T) {
	t.Parallel()
	var conns atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := conns.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		sse(t, w, "snapshot", "", `{}`)
		if n == 1 {
			sse(t, w, "unavailable", "", `{"reason":"auth_check_failed"}`) // the stream stays open: the host must go
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := NewClient(Config{Credentials: staticCreds{api: srv.URL, repo: "R1"}, MinBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond})
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	snapshots := 0
	if err := c.HostChannel(ctx, "s1", "01HOST", func(cmd ConsoleCommand) {
		if cmd.Kind != "snapshot" {
			return
		}
		if snapshots++; snapshots == 2 {
			cancel()
		}
	}, func(error) {}); err != nil {
		t.Fatalf("HostChannel = %v, want it to reconnect after unavailable", err)
	}
	if snapshots != 2 {
		t.Fatalf("%d connections, want a reconnect after unavailable", snapshots)
	}
}
