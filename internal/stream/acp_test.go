package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/acpdebug"
)

// debugServer starts the real ACP debug server over HTTP/1.1 and h2c.
func debugServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := acpdebug.New(acpdebug.Options{})
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())
	hs := httptest.NewUnstartedServer(mux)
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	hs.Config.Protocols = &p
	hs.Start()
	t.Cleanup(func() { srv.Close(); hs.Close() })
	return hs
}

func getJSON(t *testing.T, url string, v any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("GET %s: %v: %s", url, err, b)
	}
}

const kindCodexNotification = "codex.notification"

var codexMeta = streamMeta{Version: 1, Provider: "codex", SourceSessionID: "thread-1", Boundary: "next-turn", ReadOnly: true}

func TestRemoteHandshakeAndNativeRecord(t *testing.T) {
	hs := debugServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := dialRemote(ctx, hs.URL+"/acp", codexMeta, "/work")
	if err != nil {
		t.Fatal(err)
	}
	if r.sessID == "" || !strings.Contains(r.viewerURL(), "/debug/view#"+r.sessID) {
		t.Fatalf("session %q viewer %q", r.sessID, r.viewerURL())
	}
	var sessions []struct {
		SessionID string      `json:"sessionId"`
		Stream    *streamMeta `json:"stream"`
		Status    string      `json:"status"`
	}
	getJSON(t, hs.URL+"/debug/sessions", &sessions)
	if len(sessions) != 1 || sessions[0].Stream == nil || sessions[0].Stream.SourceSessionID != "thread-1" || !sessions[0].Stream.ReadOnly {
		t.Fatalf("observation session not recorded: %+v", sessions)
	}

	user := `{"method":"item/completed","params":{"threadId":"thread-1","turnId":"t1","item":{"type":"userMessage","id":"u1","content":[{"type":"text","text":"hello"}]}},"emittedAtMs":1791461721494}`
	if _, err := r.send(ctx, Record{Kind: kindCodexNotification, Payload: json.RawMessage(user), ObservedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	var tr struct {
		Messages []struct {
			Role, Content string
		} `json:"messages"`
	}
	getJSON(t, hs.URL+"/debug/transcript?session="+r.sessID, &tr)
	if len(tr.Messages) != 1 || tr.Messages[0].Content != "hello" {
		t.Fatalf("native record not parsed: %+v", tr)
	}

	// Invalid records are refused visibly, not dropped.
	_, err = r.send(ctx, Record{Kind: "claude.transcript", Payload: json.RawMessage(`{}`), ObservedAt: time.Now()})
	if err == nil || !strings.Contains(err.Error(), "400") || !strings.Contains(err.Error(), "not valid for provider codex") {
		t.Fatalf("wrong kind: %v", err)
	}
	big := `{"x":"` + strings.Repeat("a", maxRecordBytes) + `"}`
	if _, err := r.send(ctx, Record{Kind: kindCodexNotification, Payload: json.RawMessage(big)}); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized: %v", err)
	}

	// Stopping closes only this observer's session and connection.
	r.close(ctx)
	getJSON(t, hs.URL+"/debug/sessions", &sessions)
	if sessions[0].Status != "closed" && sessions[0].Status != "ended" {
		t.Fatalf("session after close: %+v", sessions[0])
	}
}

func TestRemoteRequiresNativeCapability(t *testing.T) {
	// An ACP endpoint that does not advertise native ingestion.
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(headerConnectionID, "conn-1")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1,"agentCapabilities":{}}}`) //nolint:errcheck // the client reports what it got
	}))
	defer hs.Close()
	_, err := dialRemote(context.Background(), hs.URL+"/acp", codexMeta, "/work")
	if err == nil || !strings.Contains(err.Error(), "cannot parse native session streams") {
		t.Fatalf("got %v", err)
	}
}

func TestRemoteRefusedObservation(t *testing.T) {
	hs := debugServer(t)
	bad := codexMeta
	bad.Version = 9
	_, err := dialRemote(context.Background(), hs.URL+"/acp", bad, "/work")
	if err == nil || !strings.Contains(err.Error(), "unsupported native stream version") {
		t.Fatalf("got %v", err)
	}
}

// slowServer is the real debug server behind a hook that runs before each
// POST is handled (with its JSON-RPC method), e.g. to stall the handshake or
// slow down uploads. A non-zero status from before refuses the request.
func slowServer(t *testing.T, before func(method string) int) *httptest.Server {
	t.Helper()
	srv := acpdebug.New(acpdebug.Options{})
	mux := http.NewServeMux()
	mux.Handle("/acp", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(b))
			var m struct {
				Method string `json:"method"`
			}
			decodeLenient(b, &m) // not JSON-RPC: no method, nothing to intercept
			if code := before(m.Method); code != 0 {
				http.Error(w, `{"error":"refused by test"}`, code)
				return
			}
		}
		srv.ServeHTTP(w, r)
	}))
	mux.Handle("/debug/", srv.DebugHandler())
	hs := httptest.NewUnstartedServer(mux)
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	hs.Config.Protocols = &p
	hs.Start()
	t.Cleanup(func() { srv.Close(); hs.Close() })
	return hs
}
