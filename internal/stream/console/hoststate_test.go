//nolint:goconst // the tests' literal inputs and outputs, as written
package console

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/entireio/entire-stream/internal/livestream"
)

// A turn with a permission: the terminals see it, entire-api gets the
// turn, the request (redacted) and its answer, in order; the first answer
// wins.
func TestHostTurnWithAPermission(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	key := "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	r.do(evInput{wireMsg{Type: msgPrompt, Text: "push it"}},
		evReport{Report{Kind: ReportTurnStart, Version: "2.1.3", PermissionMode: "default", Model: "opus"}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: "Bash", Summary: "git push --key " + key}}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: true}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: false}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	check(t, "to the agent", r.ops(), "prompt push it  false", "answer  r1 true")
	sent := r.send(t)
	if strings.Contains(strings.Join(sent, "\n"), key) {
		t.Fatalf("the secret went to entire-api: %q", sent)
	}
	check(t, "to entire-api", sent, // the state: only the latest waiting one goes
		`turn.start {"permission_mode":"default"}`,
		`open r1 Bash "git push --key REDACTED" redacted=true`,
		"resolve r1 allow terminal",
		`turn.end {"reason":"completed"}`,
		"state idle - mode=default terminals=0")
	check(t, "shown", r.shown(),
		"prompt: push it",
		"status idle  ",
		"status active default Claude Code 2.1.3",
		"permission r1 Bash \"git push --key REDACTED\" ",
		"permission r1 Bash \"git push --key REDACTED\" allowed",
		"notice: That request was already answered.",
		"status idle default Claude Code 2.1.3")
}

// The status line names the agent's version from the start, as the
// command found it, before any turn reports one; a turn's report replaces
// it.
func TestHostStatusNamesTheVersionBeforeTheFirstTurn(t *testing.T) {
	t.Parallel()
	h := newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, AgentVersion: "2.1.337",
		SessionID: testSession, HostID: testHostID, Driver: newFakeDriver(), API: &fakeAPI{err: map[string]error{}},
		Clock: newFakeClock(), Delay: func(int, time.Duration) time.Duration { return time.Second }, Registered: true})
	r := &hostRig{h: h}
	_, r.mark, _ = h.msgs.read(fresh, nil)
	h.flushState()
	check(t, "before a turn", r.shown(), "status idle  Claude Code 2.1.337")
	r.do(evReport{Report{Kind: ReportTurnStart, Version: "2.1.338", PermissionMode: "plan"}})
	check(t, "a turn's", r.shown(), "status active plan Claude Code 2.1.338")
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// Claude exiting by itself: a claude_exited failure goes to entire-api
// without its stderr; the terminals see the line redacted; open requests
// expire and the turn ends.
func TestHostAgentExited(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	key := "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	r.drv.exit = Exit{Code: 2, LastLine: "Error: bad key " + key}
	r.do(evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: "Bash", Summary: "ls"}}})
	r.send(t)
	r.do(evExited{})
	if !r.h.finished || r.h.exitCode != 2 {
		t.Fatalf("finished %v, exit %d", r.h.finished, r.h.exitCode)
	}
	sent := r.send(t)
	check(t, "to entire-api", sent, // it died mid-turn: the turn failed, its request expired with it
		"resolve r1 turn_end ",
		`turn.end {"reason":"failed"}`,
		`failure {"kind":"claude_exited","values":{"machine":"mbp","session_id":"`+testSession+`"}}`,
		"state ended - mode= terminals=0")
	if got := r.shown(); !contains(got, "failure: Claude exited: Error: bad key REDACTED (Resume it with `entire stream claude:"+testSession+" --console`)") {
		t.Fatalf("shown %q", got)
	}
	if _, _, ok := r.h.msgs.read(r.mark, nil); ok || r.h.msgs.lastMsg().Code != 2 {
		t.Fatalf("the terminals didn't hear the end: %+v", r.h.msgs.lastMsg())
	}
}

// What host/state and the permission request carry is redacted as the
// transcript is: task commands, subagent descriptions, the asking subagent.
func TestHostRedactsWhatItReports(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	key := "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	r.do(evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportTasks, Tasks: []Task{{ID: "b1", Command: "aws s3 ls --key " + key}}}},
		evReport{Report{Kind: ReportSubagents, Subagents: []Subagent{{ID: "a1", Description: "use " + key, Type: "x"}}}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: "Bash", Summary: "ls",
			SubagentID: "a1", Subagent: "use " + key}}})
	r.send(t)
	r.api.mu.Lock()
	defer r.api.mu.Unlock()
	if all := strings.Join(r.api.raw, "\n"); strings.Contains(all, key) || !strings.Contains(all, "REDACTED") {
		t.Fatalf("to entire-api: %s", all)
	}
}

// A request id reported twice is one request; the loop doesn't crash.
func TestHostDuplicatePermissionId(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	p := Permission{RequestID: "r1", Tool: "Bash", Summary: "ls"}
	r.do(evReport{Report{Kind: ReportTurnStart}}, evReport{Report{Kind: ReportPermission, Permission: p}},
		evReport{Report{Kind: ReportPermission, Permission: p}}, evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	opens := 0
	for _, c := range r.send(t) {
		if strings.HasPrefix(c, "open ") {
			opens++
		}
	}
	if opens != 1 {
		t.Fatalf("%d opens", opens)
	}
}

// Reports that change nothing entire-api's state carries (text, output, a
// permission's prompt, the same tasks again) send no host/state; the
// changes do, and so does the state once the host is back online (entire-
// api settled it offline meanwhile).
func TestHostSendsTheStateOnlyWhenItChanges(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	states := func() int {
		n := 0
		for _, c := range r.send(t) {
			if strings.HasPrefix(c, "state ") {
				n++
			}
		}
		return n
	}
	tasks := Report{Kind: ReportTasks, Tasks: []Task{{ID: "b1", Command: "sleep 9"}}}
	r.do(evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}}, evReport{tasks})
	if n := states(); n != 1 {
		t.Fatalf("%d states for the turn's start", n)
	}
	r.do(evReport{Report{Kind: ReportMessage, Message: Message{Role: "assistant", Parts: []Part{{Kind: PartText, Text: "hi"}}}}},
		evReport{Report{Kind: ReportOutput, Text: "x"}}, evReport{tasks},
		evReport{Report{Kind: ReportSubagents}}, evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}})
	if n := states(); n != 0 {
		t.Fatalf("%d states for reports that changed nothing", n)
	}
	r.do(evReport{Report{Kind: ReportTasks}})
	if n := states(); n != 1 {
		t.Fatalf("%d states for the tasks' end", n)
	}
	r.do(evOffline{down: true}, evOffline{down: false})
	if n := states(); n != 1 {
		t.Fatalf("%d states once back online", n)
	}
	r.do(evLogin{expired: true}, evLogin{expired: false})
	if n := states(); n != 1 {
		t.Fatalf("%d states once the login works again", n)
	}
	r.do(evRevived{}) // a beat after the machine slept
	if n := states(); n != 1 {
		t.Fatalf("%d states once revived", n)
	}
}

// claude_exited carries the session's checkout as its path, for the page to
// say where to resume; the terminal's resume command stays the console's.
func TestHostAgentExitedSendsItsPath(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.h.cfg.Checkout = "/work/repo"
	r.drv.exit = Exit{Code: 1}
	r.do(evExited{})
	r.send(t)
	r.api.mu.Lock()
	last := r.api.raw[len(r.api.raw)-1]
	r.api.mu.Unlock()
	if want := `"last_error":{"kind":"claude_exited","values":{"machine":"mbp","path":"/work/repo","session_id":"` + testSession + `"}}`; !strings.Contains(last, want) {
		t.Fatalf("state %s\nwant %s", last, want)
	}
	if got := r.shown(); !contains(got, "failure: Claude exited: exit status 1 (Resume it with `entire stream claude:"+testSession+" --console`)") {
		t.Fatalf("shown %q", got)
	}
}

// last_error never goes over entire-api's 4 KiB: the longest values are
// cut, at a UTF-8 boundary and marked; each stays within its 1,024 bytes.
func TestHostLastErrorFitsFourKiB(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("é<", 400) // 1,200 bytes; < is 6 bytes as sent
	r := newHostRig(t, true)
	r.h.cfg.Checkout = "/" + long
	r.h.cfg.Machine = long
	r.h.cfg.SessionID = long
	r.drv.exit = Exit{Code: 1}
	r.do(evExited{})
	r.send(t)
	r.api.mu.Lock()
	last := r.api.raw[len(r.api.raw)-1]
	r.api.mu.Unlock()
	var st struct {
		LastError json.RawMessage `json:"last_error"`
	}
	if err := json.Unmarshal([]byte(last), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.LastError) > maxLastErrorBytes || len(st.LastError) < maxLastErrorBytes-16 {
		t.Fatalf("last_error is %d bytes, want just within %d", len(st.LastError), maxLastErrorBytes)
	}
	var f livestream.HostFailure
	if err := json.Unmarshal(st.LastError, &f); err != nil {
		t.Fatal(err)
	}
	for k, v := range f.Values {
		if !utf8.ValidString(v) || len(v) > maxValueBytes {
			t.Fatalf("%s: %d bytes, valid %v", k, len(v), utf8.ValidString(v))
		}
	}
	if !strings.HasSuffix(f.Values["path"], cutMark) {
		t.Fatalf("path not marked as cut: %q", f.Values["path"])
	}
}

// 409 too_many_permissions is final for that request: it is not retried,
// the terminals say it is answered here only, the log has it, and its
// answer isn't sent; the session goes on reporting.
func TestHostTooManyPermissions(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	r.api.err["open"] = &livestream.HostError{StatusCode: 409, Code: livestream.CodeTooManyPermissions}
	r.do(evReport{Report{Kind: ReportTurnStart}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}})
	check(t, "to entire-api", r.send(t), "turn.start {}", "state active turn mode= terminals=0", `open r1 Bash "ls" redacted=false`)
	r.do(<-r.h.ev) // the refusal
	r.do(evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: true}}, evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	check(t, "after", r.send(t), `turn.end {"reason":"completed"}`, "state idle - mode= terminals=0")
	check(t, "to the agent", r.ops(), "answer  r1 true")
	if got := r.shown(); !contains(got, "notice: "+fmt.Sprintf(noticeTooManyAsks, "the Bash request")) {
		t.Fatalf("shown %q", got)
	}
	if !strings.Contains(strings.Join(r.log, "\n"), livestream.CodeTooManyPermissions) {
		t.Fatalf("log %q", r.log)
	}
}

// 413 control_log_full stops the control events and permission requests
// for good: the terminals and the log say so once; heartbeats and the
// state go on, and a request is answered here.
func TestHostControlLogFull(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	full := &livestream.HostError{StatusCode: 413, Code: livestream.CodeControlLogFull}
	r.api.err["events"] = full
	r.do(evReport{Report{Kind: ReportTurnStart}}, evTerminals{1})
	check(t, "to entire-api", r.send(t), "turn.start {}", "state active turn mode= terminals=1") // terminal.attached: dropped
	r.do(<-r.h.ev)                                                                               // the refusal
	r.api.err["events"] = nil
	r.do(evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: true}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}}, evTerminals{-1})
	check(t, "after", r.send(t), "state idle - mode= terminals=0")
	check(t, "to the agent", r.ops(), "answer  r1 true")
	r.do(evRefused{"turn.end", full})
	notices := 0
	for _, s := range r.shown() {
		if s == "notice: "+fmt.Sprintf(noticeLogFull, "Claude") {
			notices++
		}
	}
	if notices != 1 || len(r.log) != 1 || r.h.quiet {
		t.Fatalf("%d notices, log %q, quiet %v", notices, r.log, r.h.quiet)
	}
}

// What the host sends to entire-api is redacted with the repo's own rules
// too: a permission summary, the asking subagent, task commands, subagent
// descriptions, a failure's values; the terminals see the agent's last
// stderr line redacted the same way.
func TestHostRedactsWithTheRepoRules(t *testing.T) { //nolint:paralleltest // configures the process's redaction
	resetRedaction(t)
	var logged []string
	what, err := ConfigureRedaction(t.Context(), repoWith(t, map[string]string{settingsFile: acmeSettings}),
		func(s string) { logged = append(logged, s) })
	if err != nil {
		t.Fatal(err)
	}
	if what != "secrets redacted (built-in rules and the repo's redaction settings: 1 custom rule)" || len(logged) != 0 {
		t.Fatalf("applied %q, logged %q", what, logged)
	}
	r := newHostRig(t, true)
	r.h.cfg.Checkout = "/work/" + acmeSecret
	r.drv.exit = Exit{Code: 2, LastLine: "Error: no access to " + acmeSecret}
	r.do(evReport{Report{Kind: ReportTurnStart, Version: "2.1.3", Model: "model-" + acmeSecret, PermissionMode: "mode-" + acmeSecret}},
		evReport{Report{Kind: ReportTasks, Tasks: []Task{{ID: "b1", Command: "deploy " + acmeSecret}}}},
		evReport{Report{Kind: ReportSubagents, Subagents: []Subagent{{ID: "a1", Description: "check " + acmeSecret, Type: "x"}}}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "deploy " + acmeSecret,
			SubagentID: "a1", Subagent: "check " + acmeSecret}}})
	r.send(t)
	r.do(evExited{})
	sent := strings.Join(r.send(t), "\n")
	r.api.mu.Lock()
	raw := strings.Join(r.api.raw, "\n")
	r.api.mu.Unlock()
	for _, s := range []string{sent, raw} {
		if strings.Contains(s, acmeSecret) || !strings.Contains(s, "REDACTED") {
			t.Fatalf("to entire-api:\n%s", s)
		}
	}
	for _, want := range []string{`"summary":"deploy REDACTED"`, `"command":"deploy REDACTED"`, `"description":"check REDACTED"`,
		`"path":"/work/REDACTED"`, `"model":"model-REDACTED"`, `"permission_mode":"mode-REDACTED"`} {
		if !strings.Contains(raw, want) {
			t.Fatalf("no %s in what was sent:\n%s", want, raw)
		}
	}
	if got := r.shown(); !contains(got, "failure: Claude exited: Error: no access to REDACTED (Resume it with `entire stream claude:"+testSession+" --console`)") {
		t.Fatalf("shown %q", got)
	}
}
