package agentrun

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
)

// posixDrive is a drive as Cygwin (/cygdrive/c/) or MSYS (/c/) git prints
// it.
var posixDrive = regexp.MustCompile(`^/(cygdrive/)?[A-Za-z](/|$)`)

// gitPath is the path a git rev-parse printed, as the agents record it:
// Git for Windows prints C:/Users/...; agents record C:\Users\..., and so
// does session.open's cwd. A Cygwin or MSYS git first on PATH prints
// /cygdrive/c/... or /c/..., which no Windows program opens, so it is an
// error naming the git needed rather than a failed git call later.
func gitPath(out []byte) (string, error) {
	path := strings.TrimSpace(string(out))
	if posixDrive.MatchString(path) {
		return "", fmt.Errorf("git printed %s, a Cygwin or MSYS path: entire stream needs Git for Windows (git-scm.com) first on PATH", path)
	}
	return filepath.FromSlash(path), nil
}
