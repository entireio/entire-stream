package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/codex/codextest"
)

const (
	workDir      = "/work"
	userSource   = "user"
	testModel    = "gpt-test"
	itemStarted  = "item/started"
	threadA      = "01a17007-0000-7000-8000-00000000000a"
	threadB      = "01a17007-0000-7000-8000-00000000000b"
	threadC      = "01a17007-0000-7000-8000-00000000000c"
	threadCustom = "01a17007-0000-7000-8000-0000000000e1"
)

// connect dials the fake and closes the connection at cleanup.
func connect(t *testing.T, d *codextest.Daemon) *conn {
	t.Helper()
	c, err := dial(t.Context(), d.Socket())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return c
}

// requests returns the fake's recorded requests of method.
func requests(d *codextest.Daemon, method string) []codextest.Request {
	var out []codextest.Request
	for _, r := range d.Requests() {
		if r.Method == method {
			out = append(out, r)
		}
	}
	return out
}

// params decodes a recorded request's params.
func params(t *testing.T, r codextest.Request) map[string]any {
	t.Helper()
	var p map[string]any
	if err := json.Unmarshal(r.Params, &p); err != nil {
		t.Fatalf("%s params %s: %v", r.Method, r.Params, err)
	}
	return p
}

// waitNotifications collects notifications until it has n, failing after 5 s.
func waitNotifications(t *testing.T, c *conn, n int) []notification {
	t.Helper()
	var got []notification
	deadline := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case <-c.notified():
			got = append(got, c.notifications()...)
		case <-deadline:
			t.Fatalf("got %d notifications, want %d", len(got), n)
		}
	}
	return got
}

func TestDialInitializes(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	connect(t, d)
	init := requests(d, "initialize")
	if len(init) != 1 {
		t.Fatalf("initialize requests = %d", len(init))
	}
	var p struct {
		ClientInfo struct {
			Name string `json:"name"`
		} `json:"clientInfo"`
		Capabilities struct {
			ExperimentalAPI bool `json:"experimentalApi"`
		} `json:"capabilities"`
	}
	if err := json.Unmarshal(init[0].Params, &p); err != nil {
		t.Fatal(err)
	}
	if p.ClientInfo.Name != "entire-stream" || !p.Capabilities.ExperimentalAPI {
		t.Fatalf("initialize params = %s", init[0].Params)
	}
	// initialized is a notification sent after initialize's reply.
	deadline := time.Now().Add(5 * time.Second)
	for len(requests(d, "initialized")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no initialized notification")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDialFailsWithoutDaemon(t *testing.T) {
	t.Parallel()
	_, err := dial(t.Context(), filepath.Join(t.TempDir(), "none.sock"))
	if err == nil {
		t.Fatal("dial of a missing socket succeeded")
	}
}

func TestLoadedThreadsPages(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.SetPageSize(2)
	d.SetLoaded(threadA, threadB, "not-a-uuid", threadC)
	c := connect(t, d)
	ids, err := loadedThreads(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{threadA, threadB, threadC}; !slices.Equal(ids, want) {
		t.Fatalf("loaded = %v, want %v (invalid IDs dropped)", ids, want)
	}
	if n := len(requests(d, "thread/loaded/list")); n != 2 {
		t.Fatalf("pages requested = %d, want 2", n)
	}
}

func TestReadThread(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.SetThread(codextest.Thread{
		ID: threadA, CWD: workDir, CreatedAt: 1792880908, UpdatedAt: 1792880918, Model: testModel,
		Source: json.RawMessage(`"vscode"`), ThreadSource: userSource, Path: "/home/.codex/sessions/r.jsonl",
	})
	d.SetThread(codextest.Thread{ID: threadB, CWD: workDir, ThreadSource: userSource})
	d.SetReadable(threadB, false)
	c := connect(t, d)
	ctx := t.Context()

	th, err := readThread(ctx, c, threadA)
	if err != nil {
		t.Fatal(err)
	}
	if th.ID != threadA || th.CWD != workDir || th.CreatedAt != 1792880908 || th.UpdatedAt != 1792880918 ||
		th.Model != testModel || string(th.Source) != `"vscode"` || th.ThreadSource != userSource || th.subagent() {
		t.Fatalf("thread = %+v", th)
	}
	p := params(t, requests(d, "thread/read")[0])
	if p[fieldThreadID] != threadA || p["includeTurns"] != false {
		t.Fatalf("thread/read params = %v", p)
	}

	if _, err := readThread(ctx, c, threadB); err == nil || !strings.Contains(err.Error(), "no rollout found") {
		t.Fatalf("unreadable thread: %v", err)
	}
	if _, err := readThread(ctx, c, threadC); err == nil || !strings.Contains(err.Error(), "thread not loaded: "+threadC) {
		t.Fatalf("unknown thread: %v", err)
	}
	n := len(d.Requests())
	if _, err := readThread(ctx, c, "../etc"); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("invalid ID: %v", err)
	}
	if len(d.Requests()) != n {
		t.Fatal("an invalid ID was sent to the daemon")
	}
}

func TestListThreadsFilters(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	vscode := json.RawMessage(`"vscode"`)
	d.SetThreads(
		// Listed threads have threadSource null.
		codextest.Thread{ID: threadA, CWD: workDir, UpdatedAt: 10, Source: vscode},
		codextest.Thread{ID: threadB, CWD: workDir, UpdatedAt: 30, Source: json.RawMessage(`"cli"`)},
		// A custom source is an object too, but not a subagent's.
		codextest.Thread{ID: threadCustom, CWD: workDir, UpdatedAt: 20, Source: json.RawMessage(`{"custom":"ci"}`)},
		codextest.Thread{ID: threadC, CWD: "/elsewhere", UpdatedAt: 40, Source: vscode},
		// A subagent: its source is an object (excluded by sourceKinds).
		codextest.Thread{ID: "01a17007-0000-7000-8000-0000000000d1", CWD: workDir, UpdatedAt: 50,
			Source: json.RawMessage(`{"subAgent":{"thread_spawn":{}}}`), ParentThreadID: threadA},
		// A child with a plain source still names its parent: dropped by the client.
		codextest.Thread{ID: "01a17007-0000-7000-8000-0000000000d2", CWD: workDir, UpdatedAt: 60,
			Source: vscode, ParentThreadID: threadA},
		codextest.Thread{ID: "bad", CWD: workDir, UpdatedAt: 70, Source: vscode},
	)
	c := connect(t, d)
	got, next, err := listThreads(t.Context(), c, []string{workDir}, rootSourceKinds, "")
	if err != nil || next != "" {
		t.Fatalf("listThreads: next %q, %v", next, err)
	}
	var ids []string
	for _, th := range got {
		ids = append(ids, th.ID)
	}
	if want := []string{threadB, threadCustom, threadA}; !slices.Equal(ids, want) {
		t.Fatalf("listed = %v, want %v", ids, want)
	}
	if got[0].ThreadSource != "" {
		t.Fatalf("threadSource = %q, want empty (null)", got[0].ThreadSource)
	}
	p := params(t, requests(d, "thread/list")[0])
	if cwd, ok := p["cwd"].([]any); !ok || len(cwd) != 1 || cwd[0] != workDir || p["sortKey"] != "updated_at" || p["limit"] != float64(200) {
		t.Fatalf("thread/list params = %v", p)
	}
	kinds, ok := p["sourceKinds"].([]any)
	if !ok || len(kinds) == 0 {
		t.Fatalf("thread/list without sourceKinds: %v", p)
	}
	for _, k := range kinds {
		if s, ok := k.(string); !ok || strings.HasPrefix(s, "subAgent") {
			t.Fatalf("sourceKinds includes %s", s)
		}
	}
}

func TestSubscribe(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.SetThread(codextest.Thread{ID: threadA, CWD: workDir, Model: testModel, ThreadSource: userSource})
	d.SetThread(codextest.Thread{ID: threadB, CWD: workDir, ThreadSource: userSource})
	d.SetResumable(threadB, false)
	c := connect(t, d)
	ctx := t.Context()

	model, err := subscribe(ctx, c, threadA)
	if err != nil || model != testModel {
		t.Fatalf("subscribe = %q, %v", model, err)
	}
	p := params(t, requests(d, "thread/resume")[0])
	if p[fieldThreadID] != threadA || p["excludeTurns"] != true {
		t.Fatalf("thread/resume params = %v", p)
	}
	d.ToSubscribers(threadA, itemStarted, map[string]any{fieldThreadID: threadA})
	if got := waitNotifications(t, c, 1); got[0].Method != itemStarted {
		t.Fatalf("notification = %+v", got[0])
	}

	if _, err := subscribe(ctx, c, threadB); err == nil || !strings.Contains(err.Error(), "no rollout found") {
		t.Fatalf("unresumable thread: %v", err)
	}

	if err := unsubscribe(ctx, c, threadA); err != nil {
		t.Fatal(err)
	}
	d.ToSubscribers(threadA, "item/completed", map[string]any{fieldThreadID: threadA})
	d.Broadcast(methodThreadStarted, map[string]any{})
	if got := waitNotifications(t, c, 1); got[0].Method != methodThreadStarted {
		t.Fatalf("after unsubscribe got %+v", got)
	}
}

func TestTurnsPage(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.SetThread(codextest.Thread{ID: threadA, CWD: workDir, ThreadSource: userSource})
	var turns []json.RawMessage
	for i := range 12 {
		turns = append(turns, json.RawMessage(fmt.Sprintf(
			`{"id":"turn-%d","items":[{"type":"userMessage","id":"u%d"}],"status":"completed","startedAt":%d,"completedAt":%d}`,
			i, i, 100+i, 200+i)))
	}
	d.SetHistory(threadA, turns)
	c := connect(t, d)
	ctx := t.Context()

	first, next, err := turnsPage(ctx, c, threadA, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 10 || next == "" {
		t.Fatalf("first page: %d turns, next %q", len(first), next)
	}
	if tr := first[3]; tr.ID != "turn-3" || tr.Status != statusCompleted || tr.StartedAt != 103 || tr.CompletedAt != 203 ||
		len(tr.Items) != 1 || string(tr.Items[0]) != `{"type":"userMessage","id":"u3"}` {
		t.Fatalf("turn = %+v", tr)
	}
	rest, next, err := turnsPage(ctx, c, threadA, next)
	if err != nil || len(rest) != 2 || next != "" || rest[1].ID != "turn-11" {
		t.Fatalf("second page: %+v, %q, %v", rest, next, err)
	}
	reqs := requests(d, "thread/turns/list")
	p := params(t, reqs[0])
	if p[fieldThreadID] != threadA || p["itemsView"] != "full" || p["sortDirection"] != "asc" ||
		p["limit"] != float64(10) || p["cursor"] != nil {
		t.Fatalf("thread/turns/list params = %v", p)
	}
	if p := params(t, reqs[1]); p["cursor"] == nil {
		t.Fatalf("second page without a cursor: %v", p)
	}
}

func TestDroppedConnection(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	c := connect(t, d)
	d.DropAll()
	select {
	case <-c.done():
	case <-time.After(5 * time.Second):
		t.Fatal("done not closed after the daemon dropped the connection")
	}
	if c.err() == nil {
		t.Fatal("no error after a dropped connection")
	}
	if _, err := loadedThreads(t.Context(), c); err == nil {
		t.Fatal("a call succeeded on a dropped connection")
	}
}

// A call waiting for its reply fails when the connection drops.
func TestDropDuringCall(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.OnRequest("thread/loaded/list", func(json.RawMessage) []codextest.Notification {
		d.DropAll()
		return nil
	})
	c := connect(t, d)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := loadedThreads(ctx, c); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("call during a drop: %v", err)
	}
}

// Notifications nobody consumes are queued: replies still arrive, and the
// queue keeps every notification in order, from dial time.
func TestUnreadNotificationsNeverBlockReplies(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	c := connect(t, d)
	const n = 2000
	for i := range n {
		d.Broadcast(methodThreadStarted, map[string]any{"n": i})
	}
	if _, err := loadedThreads(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	got := waitNotifications(t, c, n)
	for i, m := range got {
		var p struct {
			N int `json:"n"`
		}
		if err := json.Unmarshal(m.Params, &p); err != nil || p.N != i {
			t.Fatalf("notification %d = %s (%v)", i, m.Params, err)
		}
	}
}

// Notifications the daemon sends before a reply are queued before the call
// returns.
func TestNotificationsBeforeReply(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.SetThread(codextest.Thread{ID: threadA, CWD: workDir, ThreadSource: userSource})
	d.OnRequest("thread/resume", func(json.RawMessage) []codextest.Notification {
		return []codextest.Notification{{Method: itemStarted, Params: map[string]any{fieldThreadID: threadA}}}
	})
	c := connect(t, d)
	if _, err := subscribe(t.Context(), c, threadA); err != nil {
		t.Fatal(err)
	}
	if got := c.notifications(); len(got) != 1 || got[0].Method != itemStarted {
		t.Fatalf("queued at reply = %+v", got)
	}
}

// A queue over its byte cap closes the connection with an error.
func TestQueueOverflowClosesConnection(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	c, err := dialQueue(t.Context(), d.Socket(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	for range 20 {
		d.Broadcast(methodThreadStarted, map[string]any{"pad": strings.Repeat("x", 100)})
	}
	select {
	case <-c.done():
	case <-time.After(5 * time.Second):
		t.Fatal("connection still open with an overflowing queue")
	}
	if err := c.err(); err == nil || !strings.Contains(err.Error(), "queue") {
		t.Fatalf("err = %v", err)
	}
}

// The control socket pushes notifications for a fake codex script.
func TestControlSocket(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	d.SetThread(codextest.Thread{ID: threadA, CWD: workDir, ThreadSource: userSource})
	control := d.ServeControl()
	c := connect(t, d)
	if _, err := subscribe(t.Context(), c, threadA); err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var dl net.Dialer
		return dl.DialContext(ctx, "unix", control)
	}}}
	post := func(path, body string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://x"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s: %s", path, resp.Status)
		}
	}
	post("/broadcast", `{"method":"thread/started","params":{"thread":{"id":"`+threadB+`"}}}`)
	post("/subscribers/"+threadA, `{"method":"item/completed","params":{"threadId":"`+threadA+`"}}`)
	got := waitNotifications(t, c, 2)
	if got[0].Method != methodThreadStarted || got[1].Method != "item/completed" ||
		!strings.Contains(string(got[0].Params), threadB) {
		t.Fatalf("notifications = %+v", got)
	}
}

// fakeCodex writes a codex script answering `app-server daemon version`
// (running once state exists) and `app-server daemon start` (creates it),
// logging every call. It returns the script and the call log's path.
func fakeCodex(t *testing.T, socket string, running bool, versionExit int) (bin, calls string) {
	t.Helper()
	dir := t.TempDir()
	bin, calls = filepath.Join(dir, "codex"), filepath.Join(dir, "calls")
	state := filepath.Join(dir, "running")
	if running {
		if err := os.WriteFile(state, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	script := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %[1]q
case "$*" in
"app-server daemon version")
  if [ -f %[2]q ]; then printf '{"status":"running","socketPath":"%%s","cliVersion":"0.156.1"}\n' %[3]q; exit 0; fi
  echo '{"status":"notRunning"}'; exit %[4]d;;
"app-server daemon start") : > %[2]q;;
*) exit 2;;
esac
`, calls, state, socket, versionExit)
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin, calls
}

func callLog(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(b)
}

func TestDaemonSocket(t *testing.T) {
	t.Parallel()
	const sock = "/run/codex.sock"
	ctx := t.Context()

	t.Run("running", func(t *testing.T) {
		t.Parallel()
		bin, calls := fakeCodex(t, sock, true, 0)
		got, err := daemonSocket(ctx, bin, false)
		if err != nil || got != sock {
			t.Fatalf("daemonSocket = %q, %v", got, err)
		}
		if strings.Contains(callLog(t, calls), "start") {
			t.Fatal("started a running daemon")
		}
	})
	for _, exit := range []int{0, 1} {
		t.Run(fmt.Sprintf("not running, version exits %d, no start", exit), func(t *testing.T) {
			t.Parallel()
			bin, calls := fakeCodex(t, sock, false, exit)
			_, err := daemonSocket(ctx, bin, false)
			if !errors.Is(err, ErrDaemonNotRunning) || !strings.Contains(err.Error(), "notRunning") {
				t.Fatalf("err = %v, want ErrDaemonNotRunning with the command's status", err)
			}
			if strings.Contains(callLog(t, calls), "start") {
				t.Fatal("started the daemon with start=false")
			}
		})
		t.Run(fmt.Sprintf("not running, version exits %d, start", exit), func(t *testing.T) {
			t.Parallel()
			bin, calls := fakeCodex(t, sock, false, exit)
			got, err := daemonSocket(ctx, bin, true)
			if err != nil || got != sock {
				t.Fatalf("daemonSocket = %q, %v", got, err)
			}
			if !strings.Contains(callLog(t, calls), "app-server daemon start") {
				t.Fatal("daemon not started")
			}
		})
	}
	t.Run("no codex", func(t *testing.T) {
		t.Parallel()
		_, err := daemonSocket(ctx, filepath.Join(t.TempDir(), "codex"), true)
		if !errors.Is(err, ErrNoCodex) {
			t.Fatalf("err = %v, want ErrNoCodex", err)
		}
	})
}

func TestValidID(t *testing.T) {
	t.Parallel()
	for id, want := range map[string]bool{
		threadA:                                 true,
		"01A17007-0000-7000-8000-00000000000A":  false, // file names: lower case only
		"01a17007-0000-7000-8000-00000000000":   false,
		"01a17007-0000-7000-8000-00000000000a/": false,
		"":                                      false,
		"../01a17007-0000-7000-8000-00000000000a": false,
	} {
		if validID(id) != want {
			t.Errorf("validID(%q) = %v", id, !want)
		}
	}
}

// A cancelled call fails without closing the shared connection.
func TestCancelledCallKeepsConnection(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	c := connect(t, d)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := loadedThreads(ctx, c); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled call: %v", err)
	}
	// Cancelled while waiting for the reply.
	ctx, cancel = context.WithCancel(t.Context())
	d.OnRequest("thread/loaded/list", func(json.RawMessage) []codextest.Notification {
		cancel()
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	if _, err := loadedThreads(ctx, c); !errors.Is(err, context.Canceled) {
		t.Fatalf("call cancelled while waiting: %v", err)
	}
	d.OnRequest("thread/loaded/list", nil)
	if _, err := loadedThreads(t.Context(), c); err != nil {
		t.Fatalf("next call on the same connection: %v", err)
	}
	select {
	case <-c.done():
		t.Fatalf("connection closed: %v", c.err())
	default:
	}
}

func TestCloseTwice(t *testing.T) {
	t.Parallel()
	d := codextest.New(t)
	c, err := dial(t.Context(), d.Socket())
	if err != nil {
		t.Fatal(err)
	}
	c.close()
	c.close()
	select {
	case <-c.done():
	default:
		t.Fatal("done open after close")
	}
}

func TestSubagent(t *testing.T) {
	t.Parallel()
	for src, want := range map[string]bool{
		`"vscode"`:                         false,
		`"subAgentThreadSpawn"`:            true,
		`{"subAgent":{"thread_spawn":{}}}`: true,
		`{"custom":"ci"}`:                  false,
		`null`:                             false,
		``:                                 false,
	} {
		if got := (Thread{Source: json.RawMessage(src)}).subagent(); got != want {
			t.Errorf("subagent(%s) = %v", src, got)
		}
	}
	if !(Thread{Source: json.RawMessage(`"vscode"`), ParentThreadID: threadA}).subagent() {
		t.Error("a thread with a parent is a subagent")
	}
}

// writeScript writes an executable shell script.
func writeScript(t *testing.T, body string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "codex")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"+body), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

// A daemon that forks and keeps stderr open doesn't hold up the start.
func TestStartDaemonWithForkedChild(t *testing.T) {
	t.Parallel()
	pidFile := filepath.Join(t.TempDir(), "pid")
	bin := writeScript(t, fmt.Sprintf("(sleep 30 >&2 & echo $! > %q)\necho starting >&2\n", pidFile))
	t.Cleanup(func() {
		if b, err := os.ReadFile(pidFile); err == nil {
			_ = exec.CommandContext(context.Background(), "kill", strings.TrimSpace(string(b))).Run() //nolint:errcheck // best effort
		}
	})
	start := time.Now()
	if err := startDaemon(t.Context(), bin); err != nil {
		t.Fatalf("startDaemon: %v", err)
	}
	// The child sleeps 30 s: a start that waited for it would take that
	// long. 10 s leaves room for a loaded machine (3 s once flaked).
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("startDaemon took %v", d)
	}
}

func TestStartDaemonFailureGivesStatusAndHint(t *testing.T) {
	t.Parallel()
	bin := writeScript(t, "echo 'cannot bind the socket' >&2\nexit 3\n")
	err := startDaemon(t.Context(), bin)
	if err == nil || !strings.Contains(err.Error(), "exit status 3") ||
		!strings.Contains(err.Error(), "run `codex app-server daemon start` yourself") {
		t.Fatalf("err = %v, want the exit status and the hint", err)
	}
}
