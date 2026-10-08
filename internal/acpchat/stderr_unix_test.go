//go:build unix

package acpchat

import (
	"context"
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/acpclient"
)

// An agent that crashes at startup is reported with the last thing it
// printed, even when that is still in the pipe as the failure is noticed.
func TestStartupCrashReportsLastStderr(t *testing.T) {
	for i := 0; i < 20; i++ {
		script := "echo 'panic: boom' >&2; exit 2"
		if i%2 == 1 {
			// The panic lands just after stdout closed (and the failure
			// was noticed).
			script = "exec 1>&-; sleep 0.05; " + script
		}
		tail := &StderrTail{}
		reported := make(chan string, 4)
		chat := New(Options{In: strings.NewReader(""), Out: &safeBuf{}, Stderr: func() string {
			s := tail.Settled()
			reported <- s
			return s
		}})
		w, err := tail.Pipe(nil)
		if err != nil {
			t.Fatal(err)
		}
		conn, cmd, err := acpclient.SpawnStderr(context.Background(), chat, w, "sh", "-c", script)
		w.Close()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
		if err := chat.Run(ctx, conn); err == nil {
			t.Fatal("Run succeeded against a crashed agent")
		}
		cancel()
		_ = conn.Close()
		<-conn.Done()
		_ = cmd.Wait()
		select {
		case s := <-reported:
			if !strings.Contains(s, "panic: boom") {
				t.Fatalf("run %d: reported stderr %q, want the panic", i, s)
			}
		default:
			t.Fatalf("run %d: failure reported without stderr", i)
		}
	}
}
