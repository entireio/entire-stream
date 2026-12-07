//nolint:goconst // the wire's keys and values, as entire-api writes them
package streamtest

// The model's web control (Appendix B1 of entire-api's console B1 plan):
// the page's writes, queued as commands, and the host's long-poll of them.

import (
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type modelCommand struct {
	seq   int64
	kind  string // decision, stop, end
	body  json.RawMessage
	state string // waiting, delivered, expired
	at    time.Time
	req   string // a decision's request
}

// maxWait is host/commands' longest wait (seconds); maxCommandsListed the
// most commands an answer lists.
const (
	maxWait           = 20
	maxCommandsListed = 100
)

var afterPattern = regexp.MustCompile(`^[0-9]{1,18}$`)

// maxRequestIDRunes bounds a page decision's request id (1 to 256
// characters, as huma counts maxLength; no pattern: entire-api's path
// parameter).
const maxRequestIDRunes = 256

// NoCommands makes the model a console server from before web control:
// host/commands is a 404 without a code, the page routes too.
func (m *Model) NoCommands() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.noCommands = true
}

// ElsewhereCommands makes the next n polls answer as a cell that doesn't
// hold the repo (the host's other calls answer as usual).
func (m *Model) ElsewhereCommands(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.elsewhereCommands = n
}

// Parked is how many polls of session id wait now.
func (m *Model) Parked(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[id]; s != nil {
		return s.parked
	}
	return 0
}

// RunningTurn is session id's running turn, as its host last reported it.
func (m *Model) RunningTurn(id string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[id]; s != nil && s.current != nil {
		return s.current.turn
	}
	return ""
}

// PendingRequest is one of session id's pending permission requests ("":
// none).
func (m *Model) PendingRequest(id string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s := m.sessions[id]; s != nil {
		for req, p := range s.perms {
			if p.state == "pending" {
				return req
			}
		}
	}
	return ""
}

// Page posts the page's write to session id's console route (stop,
// permissions/<id>, end) as the owner, and returns the answer.
func (m *Model) Page(id, route, body string) (int, string, error) {
	req, err := http.NewRequest(http.MethodPost, m.url+"/api/v0/repos/"+repoID+"/stream/sessions/"+id+"/console/"+route, strings.NewReader(body)) //nolint:noctx // a test model's own call
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+m.ownerToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	return res.StatusCode, strings.TrimSpace(string(data)), err
}

func (m *Model) wakePolls(s *modelSession) {
	close(s.wake)
	s.wake = make(chan struct{})
}

// expireCommands closes the waiting commands (a silent host settled, a new
// host id, phase ended).
//
// Honest delivery: a waiting command at or below commands_sent was
// answered to the host, which holds it: delivered; the others expired.
func (m *Model) expireCommands(s *modelSession) {
	for _, c := range s.commands {
		switch {
		case c.state != "waiting":
		case c.seq <= s.sent:
			c.state = "delivered"
		default:
			c.state = "expired"
		}
	}
}

// newHost is s's commands at a new host id: the waiting ones close
// (expireCommands, before sent is reset: those the old host was sent were
// delivered), the new host has been sent nothing past the cursor, and a
// parked poll wakes (one of the host replaced answers host_superseded).
func (m *Model) newHost(s *modelSession) {
	m.expireCommands(s)
	s.sent = s.cursor
	m.wakePolls(s)
}

// queue adds a page command, within the control log's room, and wakes the
// polls; false: the log is full. As entire-api's queueCommand, the room is
// the body as stored plus 32 bytes (the event repeats it with its seq).
func (m *Model) queue(s *modelSession, kind string, body any, req string) (int64, bool) {
	data := unescaped(body)
	if !m.fits(s, 1, int64(len(data))+32) {
		return 0, false
	}
	c := &modelCommand{seq: int64(len(s.commands) + 1), kind: kind, body: data, state: "waiting", at: m.now, req: req}
	s.commands = append(s.commands, c)
	m.wakePolls(s)
	return c.seq, true
}

// pendingRequest reports whether request req of s is pending.
func pendingRequest(s *modelSession, req string) bool {
	p := s.perms[req]
	return p != nil && p.state == "pending"
}

// listed are the waiting commands after from: a decision only while its
// request is pending; at most 100; and the last listed seq (0: none).
func (m *Model) listed(s *modelSession, from int64) (out []map[string]any, last int64) {
	out = []map[string]any{}
	for _, c := range s.commands {
		if c.seq <= from || c.state != "waiting" || (c.kind == "decision" && !pendingRequest(s, c.req)) {
			continue
		}
		out = append(out, map[string]any{"seq": c.seq, "kind": c.kind, "body": c.body, "created_at": c.at.UTC().Format("2006-01-02T15:04:05.000Z"),
			"age_ms": max(m.now.Sub(c.at).Milliseconds(), 0)})
		last = c.seq
		if len(out) == maxCommandsListed {
			break
		}
	}
	return out, last
}

// poll is GET host/commands (B1.3).
func (m *Model) poll(w http.ResponseWriter, r *http.Request) {
	status, answer := m.pollAnswer(r)
	m.mu.Lock()
	m.calls = append(m.calls, ModelCall{Route: "commands", Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), Status: status})
	m.mu.Unlock()
	writeAnswer(w, status, answer)
}

// pollAnswer is the poll's status and body. It parks on the session's
// waker in real time, without the model's lock.
func (m *Model) pollAnswer(r *http.Request) (int, any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.noConsole || m.noCommands {
		return http.StatusNotFound, nil
	}
	switch {
	case m.elsewhere < 0: // every call; a count is the POSTs' own (Elsewhere)
		return http.StatusNotFound, notInRegion()
	case m.elsewhereCommands > 0:
		m.elsewhereCommands--
		return http.StatusNotFound, notInRegion()
	}
	// As entire-api: the caller's push, then the query (huma's 422), then
	// the session and its owner.
	p, status, refused := m.pusher(r)
	if refused != nil {
		return status, refused
	}
	// As huma reads a query: an empty value is an absent one.
	q := r.URL.Query()
	hostID, after, hasAfter := q.Get("host_id"), int64(0), q.Get("after") != ""
	wait := maxWait
	if q.Get("wait") != "" {
		n, err := strconv.Atoi(q.Get("wait"))
		if err != nil || n < 0 || n > maxWait {
			return http.StatusUnprocessableEntity, refusal("")
		}
		wait = n
	}
	if hasAfter {
		if !afterPattern.MatchString(q.Get("after")) {
			return http.StatusUnprocessableEntity, refusal("")
		}
		after, _ = strconv.ParseInt(q.Get("after"), 10, 64) //nolint:errcheck // matched above
	}
	if !ulidPattern.MatchString(hostID) {
		return http.StatusUnprocessableEntity, refusal("")
	}
	s, status, refused := m.owned(r, p)
	if refused != nil {
		return status, refused
	}
	deadline := time.Now().Add(time.Duration(wait) * time.Second)
	for strict := true; ; strict = false {
		// One pass, as entire-api's: the host admitted (settled, then a sign
		// of life that brings back one recorded offline); the first pass's
		// after checked; passing the cursor delivers what waits through it;
		// the decisions no poll will list expire; then the poll lists.
		m.settle(s)
		if status, refused := m.isCurrent(s, hostID); refused != nil {
			return status, refused
		}
		m.alive(s, s.current)
		if strict && hasAfter && (after < s.cursor || after > s.sent) {
			return http.StatusBadRequest, refusal("invalid_cursor")
		}
		from := s.cursor
		if hasAfter {
			from = max(after, s.cursor)
		}
		m.passCursor(s, from)
		m.expireUnlistedDecisions(s)
		list, last := m.listed(s, from)
		if len(list) > 0 {
			s.sent = max(s.sent, last)
		}
		answer := map[string]any{"$schema": "https://model/schemas/LiveHostCommandsOutputBody.json", "cursor": max(from, last), "commands": list}
		if len(list) > 0 || !m.park(s, r, deadline) {
			return http.StatusOK, answer // the wait ran out or the request ended: what the pass had
		}
		after, hasAfter = from, true
	}
}

// park waits, without the model's lock, for a console change of s (true),
// or until deadline or the request's end (false), as entire-api's
// waitForCommands.
func (m *Model) park(s *modelSession, r *http.Request, deadline time.Time) bool {
	left := time.Until(deadline)
	if left <= 0 {
		return false
	}
	wake := s.wake
	s.parked++
	m.mu.Unlock()
	timer := time.NewTimer(left)
	rung := false
	select {
	case <-wake:
		rung = true
	case <-timer.C:
	case <-r.Context().Done():
	}
	timer.Stop()
	m.mu.Lock()
	s.parked--
	return rung && r.Context().Err() == nil
}

// passCursor moves the session's cursor to to (never back): the waiting
// commands through it become delivered (entire-api's PassCursor).
func (m *Model) passCursor(s *modelSession, to int64) {
	if to <= s.cursor {
		return
	}
	for _, c := range s.commands {
		if c.seq > s.cursor && c.seq <= to && c.state == "waiting" {
			c.state = "delivered"
		}
	}
	s.cursor = to
}

// expireUnlistedDecisions expires the waiting decisions never sent to the
// current host whose request is no longer pending: no poll will list them
// (entire-api's ExpireUnlistedDecisions). A decision the host was sent
// stays: it holds it.
func (m *Model) expireUnlistedDecisions(s *modelSession) {
	for _, c := range s.commands {
		if c.state == "waiting" && c.kind == "decision" && c.seq > s.sent && !pendingRequest(s, c.req) {
			c.state = "expired"
		}
	}
}

// page is the page's writes (B1.4): console/stop, console/permissions/{id},
// console/end, as the owner.
func (m *Model) page(w http.ResponseWriter, r *http.Request) {
	data, _ := io.ReadAll(r.Body) //nolint:errcheck // a test model
	status, answer := m.pageAnswer(r, data)
	writeAnswer(w, status, answer)
}

func (m *Model) pageAnswer(r *http.Request, data []byte) (int, any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.noConsole || m.noCommands {
		return http.StatusNotFound, nil
	}
	route, req := r.PathValue("route"), r.PathValue("request")
	if req != "" {
		route = "permissions"
	} else if route != "stop" && route != "end" {
		return http.StatusNotFound, nil // no such route (console/permissions needs its request)
	}
	// As entire-api: the caller's push, then the path and body (huma's
	// 422), then the session and its owner. End takes no body.
	p, status, refused := m.pusher(r)
	if refused != nil {
		return status, refused
	}
	var b struct {
		TurnID   *string `json:"turn_id"`
		Decision string  `json:"decision"`
	}
	if route != "end" { // huma: a required body empty or not JSON is 400, one off the schema 422
		if !json.Valid(data) {
			return http.StatusBadRequest, refusal("")
		}
		if json.Unmarshal(data, &b) != nil {
			return http.StatusUnprocessableEntity, refusal("")
		}
	}
	switch route {
	case "permissions":
		if utf8.RuneCountInString(req) > maxRequestIDRunes || (b.Decision != "allow" && b.Decision != "deny") { // the path's {request} is never empty
			return http.StatusUnprocessableEntity, refusal("")
		}
	case "stop":
		if b.TurnID == nil || !keyPattern.MatchString(*b.TurnID) {
			return http.StatusUnprocessableEntity, refusal("") // turn_id is required: the schema's 422
		}
	}
	s, status, refused := m.owned(r, p)
	if refused != nil {
		return status, refused
	}
	m.settle(s)
	h := s.current
	if h == nil || !m.online(h) || h.ended {
		e := refusal("host_offline")
		if h != nil {
			e["machine"] = h.machine
		}
		return http.StatusConflict, e
	}
	// Stop and Allow/Deny need the page to act; End is accepted in
	// watch-only, but not from a host that can't take it (not_supported: a
	// trail-A host, or a B1 host whose poll hasn't had its first 200).
	if reason := or(h.webReason, "not_supported"); !h.web && (route != "end" || reason == "not_supported") {
		e := refusal("web_off")
		e["reason"] = reason
		return http.StatusConflict, e
	}
	// Room in the control log is checked only where a command is queued
	// (queue), as entire-api's queueCommand does.
	full := func() (int, any) { return http.StatusRequestEntityTooLarge, refusal("control_log_full") }
	switch route {
	case "end":
		seq, ok := m.queue(s, "end", map[string]any{}, "")
		if !ok {
			return full()
		}
		m.append(s, "command.end", map[string]int64{"seq": seq})
		return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveConsoleEndOutputBody.json", "seq": seq}
	case "stop":
		if *b.TurnID != h.turn {
			return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveConsoleStopOutputBody.json", "seq": nil}
		}
		seq, ok := m.queue(s, "stop", map[string]string{"turn_id": *b.TurnID}, "")
		if !ok {
			return full()
		}
		m.append(s, "command.stop", map[string]any{"seq": seq, "turn_id": *b.TurnID})
		return http.StatusOK, map[string]any{"$schema": "https://model/schemas/LiveConsoleStopOutputBody.json", "seq": seq}
	}
	perm := s.perms[req]
	if perm == nil {
		return http.StatusNotFound, refusal("no_permission")
	}
	answer := map[string]any{"$schema": "https://model/schemas/LiveConsolePermissionOutputBody.json", "request_id": req, "state": perm.state, "seq": nil}
	if perm.state == "pending" {
		seq, ok := m.queue(s, "decision", map[string]string{"request_id": req, "decision": b.Decision}, req)
		if !ok {
			return full()
		}
		m.append(s, "permission.proposed", map[string]any{"request_id": req, "decision": b.Decision, "seq": seq})
		answer["seq"] = seq
	}
	return http.StatusOK, answer
}

// lateCommands checks a batch's new command.expired events (B1: a Stop or
// Allow/Deny the host got too late to apply), as entire-api's: each names
// a decision or stop of the session delivered to this host, or still
// waiting but answered to it (seq <= sent), not named twice in the batch.
// A retry (its key stored) isn't checked. It returns the command each new
// one expires, or the index of the first that fails (-1: none).
func (m *Model) lateCommands(s *modelSession, b hostBody, bodies []json.RawMessage) ([]*modelCommand, int) {
	late := make([]*modelCommand, len(b.Events))
	seen := map[int64]bool{}
	for i, e := range b.Events {
		if _, retry := s.keys[b.HostID+":"+e.Key]; e.Kind != "command.expired" || retry {
			continue
		}
		var v struct {
			Seq int64 `json:"seq"`
		}
		_ = json.Unmarshal(bodies[i], &v) //nolint:errcheck // normalized already
		var c *modelCommand
		if v.Seq <= int64(len(s.commands)) {
			c = s.commands[v.Seq-1]
		}
		if c == nil || (c.kind != "decision" && c.kind != "stop") || seen[v.Seq] ||
			(c.state != "delivered" && (c.state != "waiting" || c.seq > s.sent)) {
			return nil, i
		}
		seen[v.Seq] = true
		late[i] = c
	}
	return late, -1
}
