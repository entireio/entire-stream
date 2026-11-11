package agentrun

import (
	"strings"
	"testing"
)

// Git for Windows' paths take backslashes; a Cygwin or MSYS git's are
// refused, naming the git needed.
func TestGitPath(t *testing.T) {
	t.Parallel()
	for out, want := range map[string]string{
		"C:/Users/me/repo\n":    `C:\Users\me\repo`,
		"//server/share/repo\n": `\\server\share\repo`,
	} {
		if got, err := gitPath([]byte(out)); err != nil || got != want {
			t.Errorf("gitPath(%q) = %q, %v; want %q", out, got, err, want)
		}
	}
	for _, out := range []string{"/cygdrive/c/Users/me/repo\n", "/c/Users/me/repo\n", "/C\n"} {
		if got, err := gitPath([]byte(out)); err == nil || !strings.Contains(err.Error(), "Git for Windows") {
			t.Errorf("gitPath(%q) = %q, %v; want an error naming Git for Windows", out, got, err)
		}
	}
}
