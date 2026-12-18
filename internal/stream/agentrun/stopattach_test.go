package agentrun

import (
	"strings"
	"testing"

	"github.com/entireio/entire-stream/internal/livestream"
)

// After a stop --close, a session whose stream the server closed is done;
// one still open is an error; one with no saved stream was never opened (a
// close before attach sent anything), which is no error and nothing open.
func TestCloseOutcome(t *testing.T) {
	const id = "s1"
	for _, c := range []struct {
		name       string
		saved      map[string]livestream.Saved
		wantOpened bool
		wantErr    string
	}{
		{"closed", map[string]livestream.Saved{id: {Closed: true}}, true, ""},
		{"left open", map[string]livestream.Saved{id: {LastSeq: 3, LastAck: 3}}, true, "still open"},
		{"never opened", map[string]livestream.Saved{}, false, ""},
	} {
		opened, err := closeOutcome(c.saved, "claude", id, 42)
		if opened != c.wantOpened || (c.wantErr == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), c.wantErr) {
			t.Errorf("%s: opened=%v err=%v, want opened=%v err containing %q", c.name, opened, err, c.wantOpened, c.wantErr)
		}
	}
}
