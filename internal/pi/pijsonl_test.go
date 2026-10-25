package pi

import "testing"

// From the CLI's pijsonl tests (TestDecodeStringContent).
func TestDecodeStringContent(t *testing.T) {
	t.Parallel()
	if got := decodeStringContent([]byte(`"hello"`)); got != "hello" {
		t.Errorf("string content = %q", got)
	}
	if got := decodeStringContent([]byte(`[{"type":"text","text":"hi"}]`)); got != "" {
		t.Errorf("array content = %q, want \"\"", got)
	}
	if got := decodeStringContent(nil); got != "" {
		t.Errorf("nil content = %q, want \"\"", got)
	}
}
