//go:build unix

package agentrun

import (
	"os"
	"syscall"
	"testing"
)

// A close request (`entire stream stop --close`) winds the session up as a
// first Ctrl-C does, and one that comes while a close already runs (a
// second stop --close, or one after a Ctrl-C or the host's exit) never
// turns into "stop at once, left open".
func TestCloseRequestNeverLeavesItOpen(t *testing.T) {
	late := InterruptGrace + InterruptGrace/2
	for _, sigs := range [][]os.Signal{
		{closeRequest},
		{closeRequest, closeRequest},
		{os.Interrupt, closeRequest},
	} {
		ended, cancelled := attached(t, late, sigs...)
		if !ended || cancelled {
			t.Errorf("%v: ended=%v cancelled=%v, want the session closed", sigs, ended, cancelled)
		}
	}
	// A SIGTERM after it still stops at once.
	if _, cancelled := attached(t, late, closeRequest, syscall.SIGTERM); !cancelled {
		t.Error("SIGTERM after a close request: want it stopped at once")
	}
}
