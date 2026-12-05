package console

import "testing"

// Where the host can't check who connects to its socket, --console is
// refused, naming the system; where it can, nothing is said.
func TestSupportedOn(t *testing.T) {
	if err := supportedOn("linux", true); err != nil {
		t.Fatalf("supportedOn(linux, true) = %v, want nil", err)
	}
	const want = "--console isn't supported on freebsd yet: it can't check who connects to its socket"
	if err := supportedOn("freebsd", false); err == nil || err.Error() != want {
		t.Fatalf("supportedOn(freebsd, false) = %v, want %q", err, want)
	}
}
