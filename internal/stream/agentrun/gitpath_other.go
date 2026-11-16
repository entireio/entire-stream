//go:build !windows

package agentrun

import "strings"

// gitPath is the path a git rev-parse printed, as the agents record it.
func gitPath(out []byte) (string, error) {
	return strings.TrimSpace(string(out)), nil
}
