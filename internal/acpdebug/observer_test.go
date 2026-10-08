package acpdebug

import (
	"encoding/json"
	"strings"
	"testing"
)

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
	for _, method := range []string{"session/prompt", "session/set_mode", "session/set_config_option", "session/request_permission", "session/close"} {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": method, "method": method, "params": map[string]any{"sessionId": "s1", "prompt": []any{map[string]any{"type": "text", "text": "MUST NOT APPEAR"}}}})
		h.postJSON(map[string]string{headerConnectionID: viewer, headerSessionID: "s1"}, string(body))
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
