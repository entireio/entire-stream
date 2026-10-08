package stream

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fixtureMessages replays a probe capture as the daemon connection saw it:
// every message in arrival order with its seq; "resume" marks attachment.
func fixtureMessages(t *testing.T, path string) (msgs []rpcMsg, resumeSeq uint64) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 16<<20)
	var seq uint64
	for sc.Scan() {
		var line struct {
			Dir string          `json:"dir"`
			Msg json.RawMessage `json:"msg"`
		}
		if json.Unmarshal(sc.Bytes(), &line) != nil {
			continue
		}
		seq++
		if line.Dir == "resume" {
			resumeSeq = seq
			continue
		}
		var m rpcMsg
		if err := json.Unmarshal(line.Msg, &m); err != nil {
			t.Fatal(err)
		}
		m.seq, m.raw = seq, line.Msg
		msgs = append(msgs, m)
	}
	return msgs, resumeSeq
}

func TestCodexFilterExcludesTurnInProgressAtAttach(t *testing.T) {
	const thread = "01a11b6f-7629-72d3-a1ed-e736aa8fe0fc"
	const running = "01a11b72-805e-7fe3-a4d4-9a6a16132d84" // started before attach
	msgs, resume := fixtureMessages(t, "../../testdata/stream/codex-midturn.jsonl")
	f := codexFilter{thread: thread, after: resume, eligible: map[string]bool{}}
	var forwarded []string
	var states []string
	for _, m := range msgs {
		rec, state, ok := f.accept(m)
		if state != "" {
			states = append(states, state)
		}
		if !ok {
			continue
		}
		forwarded = append(forwarded, rec.Label)
		if strings.Contains(string(rec.Payload), running) {
			t.Fatalf("record of the turn running at attach leaked: %s", rec.Label)
		}
	}
	want := []string{"turn/started", "item/started userMessage", "item/completed userMessage", "item/started agentMessage",
		"item/agentMessage/delta", "item/completed agentMessage", "thread/tokenUsage/updated", "turn/completed"}
	// The capture ends as one more turn starts; it is new, so it is forwarded too.
	if len(forwarded) < len(want) || strings.Join(forwarded[:len(want)], ",") != strings.Join(want, ",") {
		t.Fatalf("forwarded %v\nwant %v", forwarded, want)
	}
	if !strings.Contains(strings.Join(states, ","), "turn active,idle") {
		t.Fatalf("states %v", states)
	}
}

func TestCodexFilterSessionIsolation(t *testing.T) {
	const thread = "01a11b6f-7629-72d3-a1ed-e736aa8fe0fc"
	msgs, resume := fixtureMessages(t, "../../testdata/stream/codex-attached.jsonl")
	f := codexFilter{thread: thread, after: resume, eligible: map[string]bool{}}
	requests, resolved := 0, 0
	for _, m := range msgs {
		rec, _, ok := f.accept(m)
		if !ok {
			continue
		}
		var p struct {
			Params struct {
				ThreadID string `json:"threadId"`
			} `json:"params"`
		}
		if err := json.Unmarshal(rec.Payload, &p); err != nil {
			t.Fatal(err)
		}
		if p.Params.ThreadID != thread {
			t.Fatalf("forwarded another thread's or an unscoped record: %s", rec.Payload)
		}
		if rec.Kind == "codex.serverRequest" {
			requests++
		}
		if rec.Label == "serverRequest/resolved" {
			resolved++
		}
	}
	if requests != 2 || resolved != 2 { // the approved write and the denied delete
		t.Fatalf("approval requests forwarded: %d, resolved: %d", requests, resolved)
	}
}

// fakeDaemon serves the daemon's WebSocket protocol on a Unix socket.
type fakeDaemon struct {
	sock    string
	resume  func(n int) (result string, errMsg string)
	mu      sync.Mutex
	methods []string
	conn    chan *websocket.Conn
}

func newFakeDaemon(t *testing.T) *fakeDaemon {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "es-test-") //nolint:usetesting // t.TempDir paths are too long for Unix sockets
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	d := &fakeDaemon{sock: filepath.Join(dir, "d.sock"), conn: make(chan *websocket.Conn, 1)}
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "unix", d.sock)
	if err != nil {
		t.Fatal(err)
	}
	resumes := 0
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		d.conn <- c
		for {
			_, b, err := c.Read(context.Background())
			if err != nil {
				return
			}
			var m rpcMsg
			if json.Unmarshal(b, &m) != nil {
				return
			}
			d.mu.Lock()
			d.methods = append(d.methods, m.Method)
			d.mu.Unlock()
			if len(m.ID) == 0 {
				continue
			}
			res, errMsg := `{}`, ""
			if m.Method == "thread/resume" {
				resumes++
				res, errMsg = d.resume(resumes)
			}
			var out []byte
			if errMsg != "" {
				out = encodeJSON(map[string]any{"id": m.ID, "error": map[string]any{"code": -32600, fieldMessage: errMsg}})
			} else {
				out = []byte(`{"id":` + string(m.ID) + `,"result":` + res + `}`)
			}
			if c.Write(context.Background(), websocket.MessageText, out) != nil {
				return
			}
		}
	})}
	go func() { _ = srv.Serve(ln) }() //nolint:errcheck // ends with ErrServerClosed at cleanup
	t.Cleanup(func() { srv.Close() })
	return d
}

func (d *fakeDaemon) saw(method string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, m := range d.methods {
		if m == method {
			return true
		}
	}
	return false
}

func (d *fakeDaemon) source(t *testing.T) *codexSource {
	t.Helper()
	s := &codexSource{thread: "th", inbox: make(chan rpcMsg, codexInbox), over: make(chan struct{})}
	var err error
	s.conn, err = dialCodex(context.Background(), d.sock, s.receive)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

const idleThread = `{"thread":{"cwd":"/w","status":{"type":"idle"}}}`

func TestCodexSourceDisconnectIsVisible(t *testing.T) {
	d := newFakeDaemon(t)
	d.resume = func(int) (string, string) { return idleThread, "" }
	s := d.source(t)
	ws := <-d.conn
	done := make(chan error, 1)
	go func() { done <- s.run(context.Background(), newStatus("codex", "th"), func(Record) {}) }()
	time.Sleep(200 * time.Millisecond)
	if err := ws.CloseNow(); err != nil { // the daemon goes away
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "daemon connection closed") {
			t.Fatalf("got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("source did not notice the daemon disconnecting")
	}
}

func TestCodexAttachWaitIsCancelable(t *testing.T) {
	d := newFakeDaemon(t)
	d.resume = func(int) (string, string) { return "", "no rollout found for thread id th" }
	s := d.source(t)
	st := newStatus("codex", "th")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.run(ctx, st, func(Record) {}) }()
	time.Sleep(1500 * time.Millisecond)
	if v := st.Snapshot(); !strings.Contains(v.Source, "attach wait") {
		t.Fatalf("source state %q", v.Source)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("early stop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stop during attach wait was not prompt")
	}
}

func TestCodexStopUnsubscribesAndForwardsNextTurn(t *testing.T) {
	d := newFakeDaemon(t)
	d.resume = func(n int) (string, string) {
		if n == 1 {
			return "", "no rollout found for thread id th" // a brand-new thread
		}
		return idleThread, ""
	}
	s := d.source(t)
	ws := <-d.conn
	st := newStatus("codex", "th")
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan Record, 10)
	done := make(chan error, 1)
	go func() { done <- s.run(ctx, st, func(r Record) { got <- r }) }()
	deadline := time.Now().Add(5 * time.Second)
	for st.Snapshot().Stream != StreamWaiting {
		if time.Now().After(deadline) {
			t.Fatal("never attached")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, n := range []string{
		`{"method":"turn/started","params":{"threadId":"th","turn":{"id":"t2"}}}`,
		`{"method":"item/completed","params":{"threadId":"other","turnId":"t9","item":{"type":"userMessage"}}}`,
		`{"id":7,"method":"item/commandExecution/requestApproval","params":{"threadId":"th","turnId":"t2","itemId":"x","command":"rm -rf b"}}`,
	} {
		if err := ws.Write(t.Context(), websocket.MessageText, []byte(n)); err != nil {
			t.Fatal(err)
		}
	}
	var kinds []string
	for len(kinds) < 2 {
		select {
		case r := <-got:
			kinds = append(kinds, r.Kind+" "+r.Label)
		case <-time.After(2 * time.Second):
			t.Fatalf("forwarded only %v", kinds)
		}
	}
	if kinds[0] != "codex.notification turn/started" || kinds[1] != "codex.serverRequest item/commandExecution/requestApproval" {
		t.Fatalf("forwarded %v", kinds)
	}
	if v := st.Snapshot(); v.Session != "waiting for approval" || v.Stream != StreamStreaming {
		t.Fatalf("state %+v", v)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !d.saw("thread/unsubscribe") {
		t.Fatal("stop did not unsubscribe")
	}
	// The observer never answers the daemon's approval request.
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, m := range d.methods {
		if m == "" {
			t.Fatal("the observer sent a response to the daemon")
		}
	}
}
