//go:build codexlive

package stream

// R3 live probe of the shared Codex daemon (run explicitly:
// go test -tags codexlive -run TestCodexLiveSubagents -v -timeout 20m ./internal/stream).
// A "driver" connection plays the user's Codex client: it starts a
// disposable root thread in a scratch git directory and prompts it to spawn
// subagents. A separate "observer" connection then exercises only passive
// calls (list, history reads, subscribe/unsubscribe). Every message both
// connections see is written to $CODEX_LIVE_TRACE as JSONL.

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type liveTrace struct {
	mu sync.Mutex
	f  *os.File
}

func (l *liveTrace) write(conn, dir string, raw json.RawMessage) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := encodeJSON(map[string]any{"t": time.Now().UTC().Format(time.RFC3339Nano), "conn": conn, "dir": dir, "msg": raw})
	_, _ = l.f.Write(append(b, '\n'))
}

// liveConn is a connection whose notifications are traced and can be waited on.
type liveConn struct {
	*codexConn
	name string
	tr   *liveTrace
	mu   sync.Mutex
	msgs []rpcMsg
}

func dialLive(t *testing.T, ctx context.Context, sock, name string, tr *liveTrace) *liveConn {
	t.Helper()
	lc := &liveConn{name: name, tr: tr}
	c, err := dialCodex(ctx, sock, func(raw []byte, m rpcMsg) {
		tr.write(name, "in", raw)
		lc.mu.Lock()
		lc.msgs = append(lc.msgs, m)
		lc.mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	lc.codexConn = c
	if err := c.initialize(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.close)
	return lc
}

func (lc *liveConn) do(t *testing.T, ctx context.Context, method string, params map[string]any) json.RawMessage {
	t.Helper()
	lc.tr.write(lc.name, "call", encodeJSON(map[string]any{"method": method, "params": params}))
	cctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	res, err := lc.call(cctx, method, params)
	lc.tr.write(lc.name, "result", encodeJSON(map[string]any{"method": method, "result": json.RawMessage(orNull(res)), "error": errText(err)}))
	if err != nil {
		t.Logf("%s %s: %v", lc.name, method, err)
	}
	return res
}

// waitFor waits until a notification matches.
func (lc *liveConn) waitFor(t *testing.T, ctx context.Context, d time.Duration, ok func(rpcMsg) bool) rpcMsg {
	t.Helper()
	deadline := time.Now().Add(d)
	for i := 0; time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		lc.mu.Lock()
		for ; i < len(lc.msgs); i++ {
			if ok(lc.msgs[i]) {
				m := lc.msgs[i]
				lc.mu.Unlock()
				return m
			}
		}
		lc.mu.Unlock()
		if ctx.Err() != nil {
			break
		}
	}
	t.Fatalf("%s: timed out", lc.name)
	return rpcMsg{}
}

func (lc *liveConn) seen(ok func(rpcMsg) bool) int {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	n := 0
	for _, m := range lc.msgs {
		if ok(m) {
			n++
		}
	}
	return n
}

func method(name, thread string) func(rpcMsg) bool {
	return func(m rpcMsg) bool {
		if m.Method != name {
			return false
		}
		var p struct {
			ThreadID string `json:"threadId"`
			Thread   struct {
				ID string `json:"id"`
			} `json:"thread"`
		}
		decodeLenient(m.Params, &p)
		return thread == "" || firstNonEmpty(p.ThreadID, p.Thread.ID) == thread
	}
}

func threadIDOf(res json.RawMessage) string {
	var r struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	decodeLenient(res, &r)
	return r.Thread.ID
}

func loadedSet(t *testing.T, ctx context.Context, lc *liveConn) map[string]bool {
	t.Helper()
	var l struct {
		Data []string `json:"data"`
	}
	decodeLenient(lc.do(t, ctx, "thread/loaded/list", map[string]any{}), &l)
	out := map[string]bool{}
	for _, id := range l.Data {
		out[id] = true
	}
	return out
}

func TestCodexLiveSubagents(t *testing.T) {
	ctx := context.Background()
	info, err := codexDaemon(ctx)
	if err != nil {
		t.Skip(err)
	}
	t.Logf("daemon %s, cli %s", info.AppServerVersion, info.CLIVersion)
	f, err := os.Create(firstNonEmpty(os.Getenv("CODEX_LIVE_TRACE"), filepath.Join(t.TempDir(), "trace.jsonl")))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tr := &liveTrace{f: f}

	dir, err := os.MkdirTemp("/tmp", "es-r3-")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("%s %v", out, err)
	}
	t.Logf("scratch cwd %s", dir)

	drv := dialLive(t, ctx, info.SocketPath, "driver", tr)
	start := func(prompt string) (string, string) {
		th := threadIDOf(drv.do(t, ctx, "thread/start", map[string]any{"cwd": dir, "approvalPolicy": "never", "sandbox": "read-only"}))
		if th == "" {
			t.Fatal("thread/start returned no thread")
		}
		var r struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		decodeLenient(drv.do(t, ctx, "turn/start", map[string]any{"threadId": th, "effort": "low",
			"input": []map[string]any{{"type": "text", "text": prompt}}}), &r)
		return th, r.Turn.ID
	}

	// Phase 1: a root whose two children (one with a nested child) finish
	// before any observer exists.
	root, _ := start("This is an automated test of subagents. Use the spawn_agent tool to spawn exactly two subagents in parallel. " +
		"Subagent ALPHA must run the shell command `echo alpha-output` and then reply ALPHA-DONE. " +
		"Subagent BETA must itself use spawn_agent to spawn one subagent GAMMA that runs the shell command `echo gamma-output` and replies GAMMA-DONE; " +
		"BETA waits for GAMMA and then replies BETA-DONE. Wait for both ALPHA and BETA, then reply ROOT-DONE. Do not modify files.")
	t.Logf("root %s", root)
	drv.waitFor(t, ctx, 8*time.Minute, func(m rpcMsg) bool { return method("turn/completed", root)(m) })
	t.Log("phase 1: root turn completed")

	// Unrelated root in the same directory, with its own child.
	other, _ := start("Automated test. Use spawn_agent to spawn one subagent that replies OTHER-CHILD-DONE; wait for it, then reply OTHER-ROOT-DONE. Do not run commands.")
	t.Logf("unrelated root %s", other)
	drv.waitFor(t, ctx, 6*time.Minute, method("turn/completed", other))

	// Phase 2: the observer attaches after the fact.
	obs := dialLive(t, ctx, info.SocketPath, "observer", tr)
	loadedBefore := loadedSet(t, ctx, obs)
	for _, kinds := range [][]string{nil, {"subAgentThreadSpawn"}, {"subAgent", "subAgentReview", "subAgentCompact", "subAgentThreadSpawn", "subAgentOther"}} {
		p := map[string]any{"ancestorThreadId": root, "limit": 1}
		if kinds != nil {
			p["sourceKinds"] = kinds
		}
		res := obs.do(t, ctx, "thread/list", p)
		t.Logf("thread/list ancestor kinds=%v: %.300s", kinds, res)
		var page struct {
			NextCursor *string `json:"nextCursor"`
		}
		decodeLenient(res, &page)
		if page.NextCursor != nil && *page.NextCursor != "" {
			p["cursor"] = *page.NextCursor
			t.Logf("  page 2: %.300s", obs.do(t, ctx, "thread/list", p))
		}
	}
	all := obs.do(t, ctx, "thread/list", map[string]any{"ancestorThreadId": root, "limit": 50,
		"sourceKinds": []string{"subAgent", "subAgentReview", "subAgentCompact", "subAgentThreadSpawn", "subAgentOther"}})
	var desc struct {
		Data []codexThread `json:"data"`
	}
	decodeLenient(all, &desc)
	t.Logf("descendants of root: %d", len(desc.Data))
	for _, d := range desc.Data {
		t.Logf("  %s parent=%s nick=%s role=%s fork=%s status=%s", d.ID, d.ParentThreadID, d.AgentNickname, d.AgentRole, d.ForkedFromID, d.Status.Type)
	}
	t.Logf("direct children: %.400s", obs.do(t, ctx, "thread/list", map[string]any{"parentThreadId": root, "limit": 50,
		"sourceKinds": []string{"subAgentThreadSpawn"}}))
	t.Logf("unrelated root's descendants: %.300s", obs.do(t, ctx, "thread/list", map[string]any{"ancestorThreadId": other, "limit": 50,
		"sourceKinds": []string{"subAgentThreadSpawn"}}))

	// History of every thread, paginated, without resuming.
	for _, id := range append([]string{root}, func() []string {
		var ids []string
		for _, d := range desc.Data {
			ids = append(ids, d.ID)
		}
		return ids
	}()...) {
		res := obs.do(t, ctx, "thread/turns/list", map[string]any{"threadId": id, "itemsView": "full", "limit": 1, "sortDirection": "asc"})
		t.Logf("turns/list %s: %.200s", id, res)
		cursor := ""
		for page := 0; page < 20; page++ {
			p := map[string]any{"threadId": id, "limit": 3}
			if cursor != "" {
				p["cursor"] = cursor
			}
			var items struct {
				Data       []json.RawMessage `json:"data"`
				NextCursor *string           `json:"nextCursor"`
			}
			decodeLenient(obs.do(t, ctx, "thread/items/list", p), &items)
			t.Logf("  items page %d: %d items", page, len(items.Data))
			if items.NextCursor == nil || *items.NextCursor == "" {
				break
			}
			cursor = *items.NextCursor
		}
	}
	loadedAfter := loadedSet(t, ctx, obs)
	for id := range loadedAfter {
		if !loadedBefore[id] {
			t.Errorf("history reads loaded thread %s", id)
		}
	}
	t.Logf("loaded before reads: root=%v children=%v", loadedBefore[root], func() []bool {
		var b []bool
		for _, d := range desc.Data {
			b = append(b, loadedBefore[d.ID])
		}
		return b
	}())

	// A thread that is not loaded: reading its history must not load it.
	var recent struct {
		Data []codexThread `json:"data"`
	}
	decodeLenient(obs.do(t, ctx, "thread/list", map[string]any{"limit": 30}), &recent)
	for _, th := range recent.Data {
		if loadedAfter[th.ID] {
			continue
		}
		obs.do(t, ctx, "thread/turns/list", map[string]any{"threadId": th.ID, "itemsView": "full", "limit": 2})
		obs.do(t, ctx, "thread/items/list", map[string]any{"threadId": th.ID, "limit": 2})
		obs.do(t, ctx, "thread/read", map[string]any{"threadId": th.ID, "includeTurns": false})
		t.Logf("unloaded thread %s after history reads: loaded=%v", th.ID, loadedSet(t, ctx, obs)[th.ID])
		break
	}

	// Phase 3: subscribe the root only; a new long-running child appears and
	// the root's turn ends while the child continues.
	obs.do(t, ctx, "thread/resume", map[string]any{"threadId": root, "excludeTurns": true})
	drv.do(t, ctx, "turn/start", map[string]any{"threadId": root, "effort": "low", "input": []map[string]any{{"type": "text", "text": "Automated test, second step. " +
		"Use spawn_agent to spawn one subagent DELTA that runs the shell command `for i in 1 2 3 4 5 6 7 8; do echo delta-$i; sleep 3; done` and then replies DELTA-DONE. " +
		"Do NOT wait for DELTA: right after spawning it, reply ROOT-SECOND-DONE and end your turn."}}})
	// Discovery as the observer can do it: the parent's subAgentActivity item.
	act := obs.waitFor(t, ctx, 4*time.Minute, func(m rpcMsg) bool {
		var p struct {
			ThreadID string `json:"threadId"`
			Item     struct {
				Type, Kind, AgentThreadID string
			} `json:"item"`
		}
		decodeLenient(m.Params, &p)
		return strings.HasPrefix(m.Method, "item/") && p.ThreadID == root && p.Item.Type == "subAgentActivity" && p.Item.Kind == "started"
	})
	var ap struct {
		Item struct {
			AgentThreadID string `json:"agentThreadId"`
			AgentPath     string `json:"agentPath"`
		} `json:"item"`
	}
	decodeLenient(act.Params, &ap)
	delta := ap.Item.AgentThreadID
	t.Logf("observer discovered child %s (%s) from the root's subAgentActivity (%s)", delta, ap.Item.AgentPath, act.Method)
	th, err := readThread(ctx, obs.codexConn, delta)
	t.Logf("thread/read child: parent=%s status=%s err=%v", th.ParentThreadID, th.Status.Type, err)
	t.Logf("thread/started seen by observer: %d", obs.seen(method("thread/started", "")))
	time.Sleep(5 * time.Second)
	before := obs.seen(func(m rpcMsg) bool { return strings.HasPrefix(m.Method, "item/") && method(m.Method, delta)(m) })
	t.Logf("child item events before subscribing: %d; status changes: %d", before, obs.seen(method("thread/status/changed", delta)))
	// Subscribe mid-output; read its history right after.
	obs.do(t, ctx, "thread/resume", map[string]any{"threadId": delta, "excludeTurns": true})
	obs.do(t, ctx, "thread/turns/list", map[string]any{"threadId": delta, "itemsView": "full", "sortDirection": "asc"})
	obs.waitFor(t, ctx, 4*time.Minute, method("turn/completed", root))
	t.Logf("root turn completed; child completed already: %v", obs.seen(method("turn/completed", delta)) > 0)
	obs.waitFor(t, ctx, 4*time.Minute, method("turn/completed", delta))
	t.Logf("child turn completed after the root's; child item events after subscribing: %d (output deltas %d)",
		obs.seen(func(m rpcMsg) bool { return strings.HasPrefix(m.Method, "item/") && method(m.Method, delta)(m) })-before,
		obs.seen(method("item/commandExecution/outputDelta", delta)))
	obs.do(t, ctx, "thread/turns/list", map[string]any{"threadId": delta, "itemsView": "full", "sortDirection": "asc"})

	// Phase 4: unsubscribe everything; the agents are untouched.
	obs.do(t, ctx, "thread/unsubscribe", map[string]any{"threadId": delta})
	obs.do(t, ctx, "thread/unsubscribe", map[string]any{"threadId": root})
	loaded := loadedSet(t, ctx, obs)
	t.Logf("loaded at end: root=%v delta=%v", loaded[root], loaded[delta])
}
