package sessionsource

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// ingest is a small httptest model of entire-api's live-session ingest:
// per-stream contiguous ack, duplicates dropped, a newer stream replacing
// the session's older one. It records each stream's first new seq.
type ingest struct {
	srv *httptest.Server

	mu      sync.Mutex
	streams map[string][]int64 // stream ID -> seqs stored, in order
	order   []string           // stream IDs in the order they first posted
}

func newIngest(t *testing.T) *ingest {
	t.Helper()
	in := &ingest{streams: map[string][]int64{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", in.handle)
	in.srv = httptest.NewServer(mux)
	t.Cleanup(in.srv.Close)
	return in
}

func (in *ingest) handle(w http.ResponseWriter, r *http.Request) {
	stream := r.PathValue("stream")
	var req struct {
		Events []struct {
			Seq int64 `json:"seq"`
		} `json:"events"`
	}
	data, err := io.ReadAll(r.Body)
	if err != nil || json.Unmarshal(data, &req) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	seqs, ok := in.streams[stream]
	if !ok {
		in.order = append(in.order, stream)
	}
	for _, e := range req.Events {
		if e.Seq == int64(len(seqs))+1 {
			seqs = append(seqs, e.Seq)
		}
	}
	in.streams[stream] = seqs
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"ack":%d}`, len(seqs))
}

// stored is each stream's seqs, in the order the streams first posted.
func (in *ingest) stored() [][]int64 {
	in.mu.Lock()
	defer in.mu.Unlock()
	out := make([][]int64, 0, len(in.order))
	for _, id := range in.order {
		out = append(out, append([]int64(nil), in.streams[id]...))
	}
	return out
}

type testCredentials struct{ url string }

func (c testCredentials) Token(context.Context) (string, error) { return "token", nil }
func (c testCredentials) Target(context.Context) (string, string, error) {
	return c.url, "repo-1", nil
}
func (testCredentials) RefreshToken(context.Context) error  { return nil }
func (testCredentials) RefreshTarget(context.Context) error { return nil }

// streamOnce streams tr to in with a client on stateDir until it is
// flushed, then stops, leaving the stream open for a resume.
func streamOnce(t *testing.T, in *ingest, stateDir string, tr Transcript) {
	t.Helper()
	c := livestream.NewClient(livestream.Config{Credentials: testCredentials{in.srv.URL}, StateDir: stateDir, FlushDelay: time.Millisecond})
	defer c.Close()
	s, err := NewStarter(c, Options{CLIVersion: "0.1.0"}).Start(t.Context(), tr)
	if err != nil {
		t.Fatal(err)
	}
	s.Changed()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	s.Stop()
}

// Two sources of one session with different event sequences (Codex's daemon
// log and its rollout) must not resume each other's stream: a different
// FormatTag starts a new stream from seq 1, while the same tag resumes.
func TestFormatTagSeparatesStreams(t *testing.T) {
	data := readFixture(t, fixtures[0])
	lines := strings.SplitAfter(string(data), "\n")
	half := writeTemp(t, []byte(strings.Join(lines[:len(lines)/2], "")))
	whole := writeTemp(t, data)
	tagged := func(path, tag string) Transcript {
		tr := fileTranscript(path)
		tr.FormatTag = tag
		return tr
	}

	t.Run("same tag resumes", func(t *testing.T) {
		in, state := newIngest(t), t.TempDir()
		streamOnce(t, in, state, tagged(half, "a"))
		streamOnce(t, in, state, tagged(whole, "a"))
		if got := in.stored(); len(got) != 1 {
			t.Fatalf("got %d streams, want the first resumed", len(got))
		}
	})
	t.Run("another tag starts a new stream", func(t *testing.T) {
		in, state := newIngest(t), t.TempDir()
		streamOnce(t, in, state, tagged(half, "a"))
		streamOnce(t, in, state, tagged(whole, "b"))
		got := in.stored()
		if len(got) != 2 || len(got[1]) == 0 || got[1][0] != 1 {
			t.Fatalf("streams = %v, want a second stream from seq 1", got)
		}
	})
	t.Run("empty tag keeps the format", func(t *testing.T) {
		if got := newTestSource(t, tagged(whole, "")).Format(); got != streamFormat() {
			t.Fatalf("Format() = %q, want %q", got, streamFormat())
		}
		if got, want := newTestSource(t, tagged(whole, "codex-rollout")).Format(), streamFormat()+"+codex-rollout"; got != want {
			t.Fatalf("Format() = %q, want %q", got, want)
		}
	})
}
