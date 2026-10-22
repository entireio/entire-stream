package livecmd

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// errReader fails the test if the hook reads stdin.
type errReader struct{ t *testing.T }

func (r errReader) Read([]byte) (int, error) {
	r.t.Error("the hook read stdin")
	return 0, os.ErrClosed
}

// `entire live hook`, run by hooks an earlier build installed, reads
// nothing, prints nothing and succeeds, so it never fails Claude.
func TestHookIsANoOp(t *testing.T) {
	t.Parallel()
	var out, errout bytes.Buffer
	if err := Run(t.Context(), []string{"hook"}, errReader{t}, &out, &errout, false); err != nil || out.Len()+errout.Len() != 0 {
		t.Fatalf("err %v, output %q %q", err, out.String(), errout.String())
	}
	if err := Run(t.Context(), []string{"hooks", "install"}, strings.NewReader(""), &out, &errout, false); err == nil {
		t.Fatal("hooks install still runs")
	}
}
