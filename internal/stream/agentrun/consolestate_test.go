//nolint:goconst // test prompts and values
package agentrun

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

const consoleID = "3f2c9a10-5b7e-4c1d-9e8f-0a1b2c3d4e5f"

func TestConsoleStateRoundTrip(t *testing.T) {
	repo := t.TempDir()
	if st, err := readConsoleState(repo, consoleID); err != nil || st.LastSeq != 0 {
		t.Fatalf("no state: %+v %v", st, err)
	}
	if err := writeConsoleState(repo, consoleID, consoleState{LastSeq: 7, PID: 42, Machine: "devbox", Running: true}); err != nil {
		t.Fatal(err)
	}
	st, err := readConsoleState(repo, consoleID)
	if err != nil || st.LastSeq != 7 || st.PID != 42 || !st.Running {
		t.Fatalf("read back %+v %v", st, err)
	}
	info, err := os.Stat(filepath.Join(repo, ConsoleDir, consoleID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 { // Windows has no Unix permission bits
		t.Fatalf("state file mode %v, want 0600", info.Mode().Perm())
	}
}

// fakeAcker acks from a script and records the order of acks, saves and
// writes.
type fakeAcker struct {
	refuse map[int64]bool
	log    []string
}

func (a *fakeAcker) Ack(_ context.Context, _ string, seq int64) error {
	if a.refuse[seq] {
		a.log = append(a.log, fmt.Sprintf("refused %d", seq))
		return fmt.Errorf("ack: %w", &livestream.ReadError{StatusCode: 404, Code: "no_prompt"}) // refused for good
	}
	a.log = append(a.log, fmt.Sprintf("ack %d", seq))
	return nil
}

func TestDeliverAcksSavesThenWrites(t *testing.T) {
	repo := t.TempDir()
	a := &fakeAcker{refuse: map[int64]bool{2: true}}
	d := newDeliverer(repo, consoleID, a, func(seq int64, text string) {
		st, err := readConsoleState(repo, consoleID)
		if err != nil {
			t.Error(err)
		}
		a.log = append(a.log, fmt.Sprintf("write %d %s (saved %d)", seq, text, st.LastSeq))
	}, func(string) {}, func() {})
	for _, p := range []livestream.ConsoleCommand{{Seq: 1, Text: "one"}, {Seq: 2, Text: "late"}, {Seq: 3, Text: "three"}, {Seq: 1, Text: "one"}} {
		d.deliver(t.Context(), p)
	}
	want := []string{"ack 1", "write 1 one (saved 1)", "refused 2", "ack 3", "write 3 three (saved 3)"}
	if !slices.Equal(a.log, want) {
		t.Fatalf("log %q\nwant %q", a.log, want)
	}
}

// A network failure retries the ack; the prompt is written once.
func TestDeliverRetriesAFailedAck(t *testing.T) {
	repo := t.TempDir()
	calls := 0
	a := ackFunc(func(context.Context, string, int64) error {
		calls++
		if calls < 3 {
			return errors.New("connection reset")
		}
		return nil
	})
	var written int
	d := newDeliverer(repo, consoleID, a, func(int64, string) { written++ }, func(string) {}, func() {})
	d.deliver(t.Context(), livestream.ConsoleCommand{Seq: 1, Text: "p"})
	if calls != 3 || written != 1 {
		t.Fatalf("acks %d writes %d, want 3 and 1", calls, written)
	}
}

// The deliverer's seq and the host's running flag are saved from two
// goroutines: neither update loses the other's.
func TestConsoleStateUpdatesDontLoseEachOther(t *testing.T) {
	repo := t.TempDir()
	const n = 100
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := int64(1); i <= n; i++ {
			if err := updateConsoleState(repo, consoleID, func(st *consoleState) { st.LastSeq = i }); err != nil {
				t.Error(err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range n {
			if err := updateConsoleState(repo, consoleID, func(st *consoleState) { st.Running, st.PID = true, i+1 }); err != nil {
				t.Error(err)
			}
		}
	}()
	wg.Wait()
	st, err := readConsoleState(repo, consoleID)
	if err != nil || st.LastSeq != n || st.PID != n || !st.Running {
		t.Fatalf("state %+v %v: an update was lost", st, err)
	}
}

// An ack refused for the login (401, 403) or for a session not open yet
// (404 no_live_session) is retried, the login's expiry said once: the
// prompt is written once it goes through. Only the server's refusal of
// the prompt itself (409 cancelled, 404 gone, 422 invalid) drops it.
func TestDeliverRetriesAnAckTheLoginRefused(t *testing.T) {
	refusal := func(status int, code string) error {
		return fmt.Errorf("ack: %w", &livestream.ReadError{StatusCode: status, Code: code})
	}
	t.Run("retried", func(t *testing.T) {
		answers := []error{livestream.ErrUnauthorized, refusal(http.StatusForbidden, ""), refusal(http.StatusNotFound, "no_live_session"), nil}
		calls, expired := 0, 0
		a := ackFunc(func(context.Context, string, int64) error {
			err := answers[calls]
			calls++
			return err
		})
		var written []int64
		d := newDeliverer(t.TempDir(), consoleID, a, func(seq int64, _ string) { written = append(written, seq) }, func(string) {}, func() { expired++ })
		d.deliver(t.Context(), livestream.ConsoleCommand{Seq: 1, Text: "p"})
		if calls != len(answers) || !slices.Equal(written, []int64{1}) || expired != 1 {
			t.Fatalf("acks %d, written %v, login expired said %d times: want %d acks, the prompt written, said once", calls, written, expired, len(answers))
		}
	})
	for _, r := range []struct {
		status int
		code   string
	}{{http.StatusConflict, "prompt_cancelled"}, {http.StatusNotFound, "no_prompt"}, {http.StatusUnprocessableEntity, ""}} {
		t.Run(fmt.Sprint(r.status, r.code), func(t *testing.T) {
			calls, written := 0, 0
			a := ackFunc(func(context.Context, string, int64) error { calls++; return refusal(r.status, r.code) })
			d := newDeliverer(t.TempDir(), consoleID, a, func(int64, string) { written++ }, func(string) {}, func() { t.Error("a refusal said the login expired") })
			d.deliver(t.Context(), livestream.ConsoleCommand{Seq: 1, Text: "p"})
			if calls != 1 || written != 0 {
				t.Fatalf("acks %d, written %d: want one ack, the prompt dropped", calls, written)
			}
		})
	}
}
