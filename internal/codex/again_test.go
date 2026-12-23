package codex

import "testing"

// The hint to stream a session again is a resume by default (a launched
// run), and attach's own command when attach sets Again: a resume would
// launch a second codex beside the one attach follows.
func TestAgainHint(t *testing.T) {
	const id = "019d0000-0000-7000-8000-0000000000c4"
	if got, want := (Config{}).again(id), "entire stream codex -- resume "+id; got != want {
		t.Errorf("default = %q, want %q", got, want)
	}
	attach := Config{Again: func(id string) string { return "entire stream attach codex:" + id }}
	if got, want := attach.again(id), "entire stream attach codex:"+id; got != want {
		t.Errorf("attach = %q, want %q", got, want)
	}
}
