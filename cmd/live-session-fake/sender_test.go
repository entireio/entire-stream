package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const testToken = "tok"

// stubServer answers each POST with the next scripted reply and records the
// seqs and Authorization header of every request.
type stubServer struct {
	mu      sync.Mutex
	replies []stubReply
	seqs    [][]int64
	auth    []string
}

type stubReply struct {
	status int
	body   string
}

func (st *stubServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []event `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	seqs := make([]int64, len(req.Events))
	for i, e := range req.Events {
		seqs[i] = e.Seq
	}
	st.seqs = append(st.seqs, seqs)
	st.auth = append(st.auth, r.Header.Get("Authorization"))
	reply := st.replies[0]
	st.replies = st.replies[1:]
	w.WriteHeader(reply.status)
	fmt.Fprint(w, reply.body)
}

func newStubSender(t *testing.T, replies ...stubReply) (*sender, *stubServer, *strings.Builder) {
	t.Helper()
	st := &stubServer{replies: replies}
	srv := httptest.NewServer(st)
	t.Cleanup(srv.Close)
	out := &strings.Builder{}
	return &sender{client: srv.Client(), url: srv.URL, token: testToken, out: out}, st, out
}

func evs(seqs ...int64) []event {
	out := make([]event, len(seqs))
	for i, s := range seqs {
		out[i] = event{Seq: s, Kind: "notice", Body: map[string]any{}}
	}
	return out
}

func TestSenderPostsBatchesAndPrintsAcks(t *testing.T) {
	s, st, out := newStubSender(t,
		stubReply{http.StatusOK, `{"ack":2}`},
		stubReply{http.StatusOK, `{"ack":3}`},
	)
	if err := s.send(t.Context(), evs(1, 2)); err != nil {
		t.Fatal(err)
	}
	if err := s.send(t.Context(), evs(3)); err != nil {
		t.Fatal(err)
	}
	if got := st.seqs; len(got) != 2 || len(got[0]) != 2 || got[1][0] != 3 {
		t.Fatalf("posted seqs %v, want [[1 2] [3]]", got)
	}
	if st.auth[0] != "Bearer "+testToken {
		t.Fatalf("Authorization %q", st.auth[0])
	}
	if !strings.Contains(out.String(), "ack 2") || !strings.Contains(out.String(), "ack 3") {
		t.Fatalf("output %q does not print each ack", out.String())
	}
}

func TestSenderResendsFromTheAckOnSeqGap(t *testing.T) {
	s, st, out := newStubSender(t,
		stubReply{http.StatusOK, `{"ack":2}`},
		stubReply{http.StatusConflict, `{"ack":1,"code":"seq_gap","error":"gap"}`},
		stubReply{http.StatusOK, `{"ack":4}`},
	)
	if err := s.send(t.Context(), evs(1, 2)); err != nil {
		t.Fatal(err)
	}
	if err := s.send(t.Context(), evs(3, 4)); err != nil {
		t.Fatal(err)
	}
	resent := st.seqs[2]
	if len(resent) != 3 || resent[0] != 2 || resent[2] != 4 {
		t.Fatalf("resent seqs %v, want [2 3 4]", resent)
	}
	if !strings.Contains(out.String(), "seq_gap") {
		t.Fatalf("output %q does not report the gap", out.String())
	}
}

func TestSenderStopsOnOtherRefusals(t *testing.T) {
	for name, reply := range map[string]stubReply{
		"invalid records": {http.StatusBadRequest, `{"title":"Bad Request","code":"invalid_records"}`},
		"session closed":  {http.StatusConflict, `{"ack":5,"code":"session_closed"}`},
		"server error":    {http.StatusInternalServerError, `{"title":"Internal Server Error"}`},
		"negative ack":    {http.StatusOK, `{"ack":-1}`},
	} {
		t.Run(name, func(t *testing.T) {
			s, st, _ := newStubSender(t, reply)
			err := s.send(t.Context(), evs(1))
			if err == nil || !strings.Contains(err.Error(), reply.body) {
				t.Fatalf("send error %v, want one carrying %s", err, reply.body)
			}
			if len(st.seqs) != 1 {
				t.Fatalf("%d requests, want 1 (no retry)", len(st.seqs))
			}
		})
	}
}
