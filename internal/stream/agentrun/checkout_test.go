package agentrun

import (
	"path/filepath"
	"strings"
	"testing"
)

// A failed git call's error says what git printed, not only its exit status.
func TestResolveCheckoutQuotesGitsError(t *testing.T) {
	dir := t.TempDir()
	// git looks no further up than the temporary folder: not in a checkout.
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(dir))
	_, err := ResolveCheckout(t.Context(), dir)
	if err == nil || !strings.Contains(err.Error(), "not a git repository") {
		t.Fatalf("ResolveCheckout = %v, want git's own message", err)
	}
}
