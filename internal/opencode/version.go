package opencode

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

// OpenCode 2 moved export under `session` and runs its commands through a
// background service shared by every repository unless --standalone is
// passed (a private server for the one command); OpenCode 1 has no
// --standalone. Both keep their database in the same data folder, and
// `session list --format json` prints the same fields.

// sessionCmd is opencode's command of session subcommands.
const sessionCmd = "session"

// versionTimeout bounds `opencode --version`.
const versionTimeout = 5 * time.Second

// semverPattern is a semantic version as the CLI accepts it (Go's
// semver.Canonical of it is itself): no build metadata.
var semverPattern = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$`)

// Version says which commands the installed opencode takes, as the CLI
// decides it (agent/opencode/cli_version.go): only a version that reads as
// 0.x or 1.x selects OpenCode 1's commands; OpenCode 2, an unreadable
// version or a failed probe select OpenCode 2's.
type Version struct {
	V1 bool // OpenCode 0.x or 1.x
	// Guessed: the version could not be read, so V1 is a guess; a command
	// that fails is tried again with the other version's.
	Guessed bool
	Raw     string // the version read, for messages; "" when unreadable
}

// DetectVersion runs `opencode --version` (bin, within 5 s).
func DetectVersion(ctx context.Context, bin string) Version {
	ctx, cancel := context.WithTimeout(ctx, versionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = withoutGitOverrides(os.Environ())
	ownGroup(cmd)
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return Version{Guessed: true}
	}
	v := readVersion(string(out))
	if v == "" {
		return Version{Guessed: true}
	}
	return Version{V1: strings.HasPrefix(v, "v0.") || strings.HasPrefix(v, "v1."), Raw: v}
}

// readVersion is the first field of out that is a version ("1.18.33",
// "v2.2.6"), with its v; "" when there is none.
func readVersion(out string) string {
	for _, field := range strings.Fields(out) {
		if v := "v" + strings.TrimPrefix(field, "v"); semverPattern.MatchString(v) {
			return v
		}
	}
	return ""
}

// listArgs are the arguments of `session list` printing JSON: OpenCode 2
// lists 100 sessions unless told otherwise.
func listArgs(v1 bool) []string {
	if v1 {
		return []string{sessionCmd, "list", "--format", "json"}
	}
	return []string{sessionCmd, "list", "--standalone", "--format", "json", "--max-count", "1000"}
}

// exportArgs are the arguments of the export of session id.
func exportArgs(v1 bool, id string) []string {
	if v1 {
		return []string{"export", id}
	}
	return []string{sessionCmd, "export", "--standalone", id}
}
