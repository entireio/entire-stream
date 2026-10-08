package acpdebug

import (
	"fmt"
	"strings"
	"testing"
)

//nolint:bodyclose // harness.postJSON closes response bodies before returning.
func TestObserverRefusesControlBeforeTracking(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	producer := h.initialize()
	hdr := map[string]string{headerConnectionID: producer, headerSessionID: "s1"}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"observer":{"readOnly":true}}}}}}`)
	h.postJSON(hdr, chunk("s1", "hello"))
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"turnEnd":{"stopReason":"end_turn"}}}}}}`)
	if !strings.Contains(string(h.srv.trk.snapshot()), `"status": "idle"`) {
		t.Fatal("observer turn did not end without a synthetic prompt response")
	}
	viewer := h.initialize()
	stream := h.openStream(t.Context(), viewer, "s1")
	h.postJSON(map[string]string{headerConnectionID: viewer}, resumeS1)
	for _, method := range []string{"session/prompt", "session/set_mode", "session/set_config_option", methodRequestPermission, "session/close"} {
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"method":%q,"params":{"sessionId":"s1","prompt":[{"type":"text","text":"MUST NOT APPEAR"}]}}`, method, method)
		h.postJSON(map[string]string{headerConnectionID: viewer, headerSessionID: "s1"}, body)
		got := next(t, stream)
		if got["error"] == nil || got["id"] != method {
			t.Fatalf("got %v", got)
		}
	}
	snapshot := string(h.srv.trk.snapshot())
	if !strings.Contains(snapshot, `"readOnly": true`) || strings.Contains(snapshot, "MUST NOT APPEAR") {
		t.Fatalf("snapshot: %s", snapshot)
	}
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/close","params":{"sessionId":"s1"}}`)
	if !strings.Contains(string(h.srv.trk.snapshot()), `"status": "closed"`) {
		t.Fatal("producer cannot close session")
	}
}
