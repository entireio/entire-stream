package stream

// Codex capture: a second, passive client of the shared app-server daemon
// subscribed to one thread. It forwards native notifications of turns that
// start after attachment, never answers server requests (the user's own
// Codex client owns approvals) and only unsubscribes its own connection.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// codexAttachWait bounds the wait for a brand-new thread's first saved
	// turn ("no rollout found"); it is not an upload retry.
	codexAttachWait = 10 * time.Minute
	// codexInbox bounds daemon messages waiting for the capture loop.
	codexInbox = 8192
)

// errSourceEnded ends a stream normally: the observed session is over.
var errSourceEnded = errors.New("the source session ended")

type codexSource struct {
	daemon codexDaemonInfo
	thread string
	cwd    string
	conn   *codexConn
	inbox  chan rpcMsg
	over   chan struct{} // closed when the inbox overflowed
}

// newCodexSource connects to the daemon and checks the thread is loaded
// there. The connection stays open for run.
func newCodexSource(ctx context.Context, thread string) (*codexSource, error) {
	info, err := codexDaemon(ctx)
	if err != nil {
		return nil, err
	}
	s := &codexSource{daemon: info, thread: thread, inbox: make(chan rpcMsg, codexInbox), over: make(chan struct{})}
	s.conn, err = dialCodex(ctx, info.SocketPath, s.receive)
	if err != nil {
		return nil, err
	}
	if err := s.conn.initialize(ctx); err != nil {
		s.conn.close()
		return nil, fmt.Errorf("initialize the Codex daemon connection: %w", err)
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	loaded, err := codexLoaded(cctx, s.conn)
	if err != nil {
		s.conn.close()
		return nil, err
	}
	if !loaded[thread] {
		s.conn.close()
		return nil, fmt.Errorf("thread %s is not loaded in the shared daemon (app-server %s); only sessions running in that daemon can be observed", thread, info.AppServerVersion)
	}
	if res, err := s.conn.call(cctx, "thread/read", map[string]any{fieldThreadID: thread, "includeTurns": false}); err == nil {
		var r struct {
			Thread struct {
				Cwd string `json:"cwd"`
			} `json:"thread"`
		}
		decodeLenient(res, &r)
		s.cwd = r.Thread.Cwd
	}
	return s, nil
}

// receive runs on the daemon read loop: it must not block.
func (s *codexSource) receive(_ []byte, m rpcMsg) {
	select {
	case s.inbox <- m:
	default:
		select {
		case <-s.over:
		default:
			close(s.over)
		}
	}
}

func (s *codexSource) run(ctx context.Context, st *Status, emit func(Record)) error {
	defer s.conn.close()
	resumeSeq, active, err := s.attach(ctx, st)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer s.detach(st)
	st.update(func(v *View) {
		v.Source, v.LastSourceAt, v.Stream = "daemon attached (app-server "+s.daemon.AppServerVersion+")", time.Now(), StreamWaiting
	})
	if active {
		st.setSession("turn active (started before attach; excluded)")
		st.event("INFO", "attach", "a turn is in progress: waiting for the next turn")
	} else {
		st.setSession(sessionIdle)
	}

	f := codexFilter{thread: s.thread, after: resumeSeq, eligible: map[string]bool{}}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-s.over:
			return errors.New("daemon events arrived faster than they could be processed; stream incomplete")
		case <-s.conn.done:
			st.update(func(v *View) { v.Source = "daemon disconnected" })
			return fmt.Errorf("the Codex daemon connection closed: %w", s.conn.err)
		case m := <-s.inbox:
			rec, state, ok := f.accept(m)
			if state != "" {
				st.setSession(state)
			}
			if f.started && st.Snapshot().Stream == StreamWaiting {
				st.update(func(v *View) { v.Stream = StreamStreaming })
			}
			if !ok {
				continue
			}
			st.sourceEvent()
			emit(rec)
			if m.Method == methodThreadClosed {
				return errSourceEnded
			}
		}
	}
}

// attach subscribes with thread/resume, waiting (bounded, cancelable) while
// a brand-new thread has no saved rollout yet. It returns the resume
// response's arrival seq and whether a turn was already running.
func (s *codexSource) attach(ctx context.Context, st *Status) (uint64, bool, error) {
	deadline := time.Now().Add(codexAttachWait)
	for attempt := 0; ; attempt++ {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		m, err := s.conn.callMsg(cctx, "thread/resume", map[string]any{fieldThreadID: s.thread, "excludeTurns": true})
		cancel()
		if err == nil {
			var r struct {
				Thread struct {
					Cwd    string `json:"cwd"`
					Status struct {
						Type string `json:"type"`
					} `json:"status"`
				} `json:"thread"`
			}
			decodeLenient(m.Result, &r)
			if r.Thread.Cwd != "" {
				s.cwd = r.Thread.Cwd
			}
			return m.seq, r.Thread.Status.Type == "active", nil
		}
		if !strings.Contains(err.Error(), "no rollout found") || time.Now().After(deadline) {
			return 0, false, err
		}
		if attempt == 0 {
			st.update(func(v *View) { v.Source = "attach wait: the new thread has no saved turn yet" })
			st.event("INFO", "thread/resume", "no rollout found yet: waiting for the thread's first turn")
		}
		// Nothing before attachment is eligible: drop what arrived meanwhile.
		for drained := false; !drained; {
			select {
			case <-s.inbox:
			default:
				drained = true
			}
		}
		select {
		case <-ctx.Done():
			return 0, false, fmt.Errorf("attach: %w", ctx.Err())
		case <-s.conn.done:
			return 0, false, fmt.Errorf("the Codex daemon connection closed: %w", s.conn.err)
		case <-time.After(time.Second):
		}
	}
}

// detach unsubscribes this connection only; the thread and its own
// client are untouched. Bounded so stop stays prompt with a stuck daemon.
func (s *codexSource) detach(st *Status) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := s.conn.call(ctx, "thread/unsubscribe", map[string]any{fieldThreadID: s.thread}); err != nil {
		st.event("INFO", "thread/unsubscribe", err.Error())
		return
	}
	st.update(func(v *View) { v.Source = "detached (unsubscribed)" })
}

// codexFilter decides which daemon messages belong to the stream: those of
// the selected thread, in turns that started after attachment.
type codexFilter struct {
	thread   string
	after    uint64 // seq of the thread/resume response
	eligible map[string]bool
	started  bool // an eligible turn has started
}

// thread-level notifications forwarded once streaming started.
var codexThreadLevel = map[string]bool{
	"thread/compacted": true, methodThreadClosed: true, "thread/name/updated": true, "error": true,
	"serverRequest/resolved": true, // carries no turnId; settles a forwarded approval request
}

// accept returns the record to forward (ok) and any observed session state.
func (f *codexFilter) accept(m rpcMsg) (rec Record, state string, ok bool) {
	var p struct {
		ThreadID string `json:"threadId"`
		TurnID   string `json:"turnId"`
		Turn     struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"turn"`
		Status struct {
			Type        string   `json:"type"`
			ActiveFlags []string `json:"activeFlags"`
		} `json:"status"`
		Item struct {
			Type    string `json:"type"`
			Command string `json:"command"`
			Text    string `json:"text"`
		} `json:"item"`
		Delta   string `json:"delta"`
		Command string `json:"command"`
	}
	decodeLenient(m.Params, &p)
	// Unscoped (account, rate limits) or another thread's: never ours.
	if p.ThreadID != f.thread {
		return Record{}, "", false
	}
	turn := firstNonEmpty(p.TurnID, p.Turn.ID)
	isRequest := len(m.ID) > 0

	switch {
	case m.Method == "turn/started" && m.seq > f.after:
		f.eligible[turn], f.started = true, true
		state = "turn active"
	case m.Method == "thread/status/changed":
		state = codexState(p.Status.Type, p.Status.ActiveFlags)
	case m.Method == "turn/completed" && f.eligible[turn]:
		state = sessionIdle
		if p.Turn.Status == "failed" {
			state = sessionFailed
		}
	case m.Method == methodThreadClosed:
		state = "ended"
	case isRequest && f.eligible[turn]:
		state = "waiting for approval"
		if strings.Contains(m.Method, "requestUserInput") || strings.Contains(m.Method, "elicitation") {
			state = "waiting for user input"
		}
	}

	switch {
	case turn != "" && f.eligible[turn]:
	case turn == "" && f.started && codexThreadLevel[m.Method]:
	default:
		return Record{}, state, false
	}
	kind := "codex.notification"
	if isRequest {
		kind = "codex.serverRequest"
	}
	preview := p.Delta
	switch {
	case p.Item.Command != "":
		preview = p.Item.Command
	case p.Item.Text != "":
		preview = p.Item.Text
	case p.Command != "":
		preview = p.Command
	case p.Turn.Status != "":
		preview = p.Turn.Status
	}
	label := m.Method
	if p.Item.Type != "" {
		label += " " + p.Item.Type
	}
	// The whole native message (method, params, emittedAtMs) is forwarded.
	return Record{Kind: kind, Payload: m.raw, ObservedAt: time.Now(), Label: label, Preview: preview}, state, true
}

// codexState maps the daemon's native thread status to the shown state.
func codexState(typ string, flags []string) string {
	for _, f := range flags {
		switch f {
		case "waitingOnApproval":
			return "waiting for approval"
		case "waitingOnUserInput":
			return "waiting for user input"
		}
	}
	switch typ {
	case "active":
		return "turn active"
	case sessionIdle:
		return sessionIdle
	case "systemError":
		return sessionFailed
	case "notLoaded":
		return "ended"
	}
	return ""
}

// codexLoaded returns the threads loaded in the daemon.
func codexLoaded(ctx context.Context, c *codexConn) (map[string]bool, error) {
	res, err := c.call(ctx, "thread/loaded/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var l struct {
		Data []string `json:"data"`
	}
	decodeLenient(res, &l)
	out := map[string]bool{}
	for _, id := range l.Data {
		out[id] = true
	}
	return out, nil
}

func firstNonEmpty(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}
