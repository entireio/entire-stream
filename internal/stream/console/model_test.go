package console

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// modelCreds is a fixed token and target.
type modelCreds struct{ url string }

func (c modelCreds) Token(context.Context) (string, error) { return "owner-token", nil }
func (c modelCreds) Target(context.Context) (string, string, error) {
	return c.url, "01M5CMNQ3J4T730J7VG190KSD0", nil
}
func (modelCreds) RefreshToken(context.Context) error  { return nil }
func (modelCreds) RefreshTarget(context.Context) error { return nil }

// noPoll is the livestream client without the long-poll: the rig drives
// the host by hand.
type noPoll struct{ *livestream.Client }

func (noPoll) PollCommands(ctx context.Context, _, _ string, _ int64, _ bool, _ time.Duration) (livestream.HostCommands, error) {
	<-ctx.Done()
	return livestream.HostCommands{}, ctx.Err()
}

// modelHost is a host whose loop the test drives by hand, reporting
// through the livestream client to streamtest's model of entire-api.
type modelHost struct {
	h *host
	m *streamtest.Model
}

func newModelHost(t *testing.T) *modelHost {
	t.Helper()
	m, url := streamtest.NewModel(t, "owner-token")
	m.OpenSession(testSession, streamtest.Owner)
	client := livestream.NewClient(livestream.Config{Credentials: modelCreds{url}})
	t.Cleanup(client.Close)
	h := newHost(t.Context(), hostConfig{Names: claudeNames, AgentName: testAgentName, SessionID: testSession,
		HostID: testHostID, Machine: testMachine, Driver: newFakeDriver(), API: noPoll{client}, Clock: newFakeClock(),
		Delay: func(int, time.Duration) time.Duration { return time.Second }})
	h.queueRegister()
	x := &modelHost{h: h, m: m}
	x.do(t)
	return x
}

// do handles evs as the loop does, sends every queued call in order and
// handles what they post back (a registration, a refusal).
func (x *modelHost) do(t *testing.T, evs ...any) {
	t.Helper()
	for _, e := range evs {
		x.h.handle(e)
		x.h.flushState()
	}
	q := x.h.calls
	for {
		q.mu.Lock()
		if len(q.calls) == 0 {
			q.mu.Unlock()
			break
		}
		c := q.calls[0]
		q.calls = q.calls[1:]
		q.mu.Unlock()
		if err := c.call(t.Context()); err != nil {
			if q.retry(err) {
				t.Fatalf("%s: %v", c.what, err)
			}
			q.refused(c.what, err)
		}
		for len(x.h.ev) > 0 {
			x.h.handle(<-x.h.ev)
			x.h.flushState()
		}
	}
}

// calls is the model's answers since from, one "<route> <status>" each.
func (x *modelHost) calls(from int) []string {
	var out []string
	for _, c := range x.m.Calls()[from:] {
		out = append(out, fmt.Sprintf("%s %d", c.Route, c.Status))
	}
	return out
}

// Against the model: reports that change nothing post no host/state/report; a
// request over the session's pending cap (409 too_many_permissions) is
// answered here, its answer not sent; once the control log is full (413
// control_log_full) no event or request goes, and the state still does.
func TestHostAgainstTheModel(t *testing.T) {
	t.Parallel()
	x := newModelHost(t)
	x.m.SetLimits(streamtest.ModelLimits{PendingPermissions: 1, ControlEvents: 100, ControlBytes: 1 << 20})
	from := len(x.m.Calls())
	tasks := Report{Kind: ReportTasks, Tasks: []Task{{ID: "b1", Command: "sleep 9"}}}
	x.do(t, evReport{Report{Kind: ReportTurnStart, PermissionMode: testMode}}, evReport{tasks},
		evReport{Report{Kind: ReportOutput, Text: "x"}}, evReport{tasks}, evReport{tasks},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r1", Tool: testTool, Summary: "ls"}}},
		evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r2", Tool: testTool, Summary: "pwd"}}})
	x.do(t, evInput{wireMsg{Type: msgAnswer, RequestID: "r2", Allow: true}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r1", Allow: true}})
	check(t, "to the model", x.calls(from),
		"events 200", "state/report 204", "permissions 200", "permissions 409", "permissions/{request_id}/resolve 200")
	if !contains(x.shownAll(), "notice: "+fmt.Sprintf(noticeTooManyAsks, "the Bash request")) {
		t.Fatalf("shown %q", x.shownAll())
	}

	x.m.SetLimits(streamtest.ModelLimits{PendingPermissions: 256, ControlEvents: int64(len(x.m.Log(testSession))), ControlBytes: 1 << 20})
	from = len(x.m.Calls())
	x.do(t, evTerminals{1}, evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: "r3", Tool: testTool, Summary: "ls"}}},
		evInput{wireMsg{Type: msgAnswer, RequestID: "r3", Allow: false}},
		evReport{Report{Kind: ReportTurnEnd, Reason: TurnCompleted}})
	check(t, "at the cap", x.calls(from), "events 413", "state/report 204")
	if !contains(x.shownAll(), "notice: "+fmt.Sprintf(noticeLogFull, "Claude")) {
		t.Fatalf("shown %q", x.shownAll())
	}
	var st struct {
		Phase     string `json:"phase"`
		Terminals int    `json:"terminals_attached"`
	}
	if err := json.Unmarshal(x.m.State(testSession), &st); err != nil || st.Phase != phaseIdle || st.Terminals != 1 {
		t.Fatalf("state %s", x.m.State(testSession))
	}
	if _, _, online := x.m.Host(testSession); !online {
		t.Fatal("the host is offline")
	}
}

func (x *modelHost) shownAll() []string {
	out, _, _ := x.h.msgs.read(fresh, nil)
	var s []string
	for _, m := range out {
		if m.Line != nil {
			s = append(s, m.Line.Kind+": "+m.Line.Text)
		}
	}
	return s
}
