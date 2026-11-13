package streamcmd

// The heads-up hooks Claude gets for one run, on its command line: what
// they run (this program's heads-up subcommand) and where an owner's
// merged --settings file goes. The settings themselves, and their merge,
// are internal/claude's.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/entireio/entire-stream/internal/claude"
)

// claudeSubcommand is the claude subcommand args run (claude mcp …), which
// runs no session; false when they run a session.
func claudeSubcommand(args []string) (string, bool) {
	first := scanClaudeArgs(args).first
	return first, claude.Subcommand(first)
}

// headsUpHooks is the heads-up's hooks, each running exe's heads-up
// subcommand on socket for session (the streamed one: a hook of another
// conversation, after /clear or /resume, gets nothing), every argument
// shell-quoted.
func headsUpHooks(exe, socket, session string) map[string][]any {
	return claude.HeadsUpHooks(func(event string) string {
		return shellQuote(exe) + " " + headsUpCmd + " --socket " + shellQuote(socket) +
			" " + sessionFlag + " " + shellQuote(session) + " --event " + event
	})
}

// shellQuote quotes s for a POSIX shell: in single quotes, each single
// quote in s closed, escaped and reopened.
func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// withHeadsUp returns claude's arguments with hooks added for the run
// (claude.WithHooks, at the --settings scanClaudeArgs finds); an owner's
// --settings file is merged into settingsFile, written 0600 in the private
// socket folder (the caller removes it). The bool reports that the owner's
// --settings disable all hooks. A claude subcommand (claude mcp …), which
// runs no session, leaves the arguments as they are, with why.
func withHeadsUp(args []string, dir string, hooks map[string][]any, settingsFile string) ([]string, bool, error) {
	if sub, ok := claudeSubcommand(args); ok {
		return args, false, fmt.Errorf("claude %s runs no session", sub)
	}
	var at []int
	for _, s := range scanClaudeArgs(args).settings {
		at = append(at, s.arg)
	}
	//nolint:wrapcheck // claude's errors say what is wrong with --settings, as reported
	return claude.WithHooks(args, at, dir, hooks, func(data []byte) (string, error) {
		return settingsFile, writePrivate(settingsFile, data)
	})
}

// writePrivate writes data to a new file at path, 0600: whatever was there
// (a crashed run's file, a link) is removed first, and the file is created
// only if nothing took its place.
func writePrivate(path string, data []byte) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err //nolint:wrapcheck // the caller says which file
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|noFollow, 0o600) //nolint:gosec // our own file in the private socket folder
	if err != nil {
		return err //nolint:wrapcheck // the caller says which file
	}
	_, werr := f.Write(data)
	return errors.Join(werr, f.Close())
}
