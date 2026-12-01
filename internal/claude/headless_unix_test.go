//go:build unix

package claude

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/stream/streamtest"
)

// A claude that neither exits when its stdin closes nor stops on SIGTERM
// is killed: End never leaves it running.
func TestHeadlessEndKillsAClaudeThatIgnoresSIGTERM(t *testing.T) {
	endWait = 100 * time.Millisecond
	t.Cleanup(func() { endWait = 10 * time.Second })
	dir := streamtest.Checkout(t)
	streamtest.ConsoleClaude(t, dir, "http://127.0.0.1:1", streamtest.ClaudeScenario{Hang: true,
		Turns: map[string][]streamtest.FakeStep{"*": {{Text: "hi"}}}})
	bin, err := exec.LookPath("claude")
	if err != nil {
		t.Fatal(err)
	}
	var stops, kills int
	results := make(chan Output, 8)
	h, err := StartHeadless(HeadlessConfig{Bin: bin, Args: HeadlessArgs(headlessID, false, nil), Dir: dir,
		Stop: func(p *os.Process) error { stops++; return p.Signal(syscall.SIGTERM) },
		Kill: func(p *os.Process) error { kills++; return p.Kill() }}, func(o Output) {
		if o.Kind == OutResult {
			results <- o
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Send("hello"); err != nil {
		t.Fatal(err)
	}
	<-results // a turn played: the fake ignores SIGTERM by now
	if err := h.End(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("claude still runs after End")
	}
	if stops != 1 || kills != 1 {
		t.Fatalf("stops %d, kills %d: want SIGTERM, then SIGKILL", stops, kills)
	}
}
