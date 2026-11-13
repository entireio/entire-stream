package claude

// Which Claude session `entire stream claude` launches, from the arguments it
// passes to claude: the session's ID must be known before claude starts, so
// its transcript can be followed from its first line.

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	agent "github.com/entireio/entire-stream/internal/claude"
)

const (
	sessionIDOption = "--session-id"
	resumeOption    = "--resume"
)

// uuidPattern is what claude accepts as a session ID.
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// sessionChoice is what claude's arguments say about its session.
type sessionChoice struct {
	sessionID          string // --session-id's value ("" when absent)
	resume             string // the last --resume's value ("" when absent or without a value)
	hasResume, hasFork bool
	continues          []int  // where --continue / -c are
	joinedResume       string // a -r<id>, refused
	settings           []int  // where --settings is (--settings <v> or --settings=<v>)
	first              string // the first argument not an option nor a value read here ("" when none): a subcommand, or the prompt
}

// scanClaudeArgs finds the options that choose claude's session, and only
// those, before "--": --session-id <uuid>, --resume [id] (-r), --continue
// (-c) and --fork-session, each a whole argument (a long one may carry its
// value, --resume=<id>). --resume takes the next argument as its ID unless
// it starts with '-'. Claude's other options aren't read, so an argument
// that is another option's value and looks like one of these (-p --resume)
// is taken for it. -r<id> (which claude reads as -r <id>) is noted, to be
// refused; other grouped short options aren't read.
func scanClaudeArgs(args []string) sessionChoice {
	var c sessionChoice
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		name, value, attached := a, "", false
		if strings.HasPrefix(a, "--") {
			name, value, attached = strings.Cut(a, "=")
		}
		switch name {
		case sessionIDOption:
			if !attached && i+1 < len(args) {
				value = args[i+1]
				i++
			}
			c.sessionID = value
		case resumeOption, "-r":
			if !attached && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				value = args[i+1]
				i++
			}
			c.hasResume, c.resume = true, value
		case "--fork-session":
			c.hasFork = true
		case "--continue", "-c":
			c.continues = append(c.continues, i)
		case agent.SettingsOption:
			c.settings = append(c.settings, i)
			if !attached && i+1 < len(args) {
				i++
			}
		default:
			if !strings.HasPrefix(a, "-") && c.first == "" {
				c.first = a
			}
			if strings.HasPrefix(a, "-r") && !strings.HasPrefix(a, "--") && c.joinedResume == "" {
				c.joinedResume = a
			}
		}
	}
	return c
}

// errPicker is the refusal of claude's interactive session picker.
var errPicker = errors.New("entire stream claude must know the session's ID before claude starts")

// chooseSession maps claude's arguments to the session it will run and the
// arguments to run it with, and says whether --resume chose it (resumed):
//
//   - --session-id <uuid>: that session, the arguments unchanged;
//   - --resume <id> (-r <id>, --resume=<id>): that session, unchanged, resumed;
//   - --continue (-c): the newest session of the launch folder (latest),
//     passed as --resume <id> instead (a repeated one is dropped);
//   - none of them: a new session, newID, with --session-id <id> added first.
//
// It refuses the picker (--resume without an ID, or with a search term),
// --fork-session without --session-id (the session's ID would be unknown)
// and -r<id>.
func chooseSession(args []string, latest, newID func() (string, error)) (id string, claudeArgs []string, resumed bool, err error) {
	c := scanClaudeArgs(args)
	switch {
	case c.joinedResume != "":
		return "", nil, false, fmt.Errorf("pass -r and the session ID as two arguments, not %q", c.joinedResume)
	case c.sessionID != "":
		if !uuidPattern.MatchString(c.sessionID) {
			return "", nil, false, fmt.Errorf("--session-id %q is not a UUID (claude needs one)", c.sessionID)
		}
		return c.sessionID, args, false, nil
	case c.hasFork:
		return "", nil, false, fmt.Errorf("%w: --fork-session gives the session a new ID; add --session-id <uuid> to choose it", errPicker)
	case c.hasResume && len(c.continues) > 0:
		return "", nil, false, errors.New("pass either --resume <id> or --continue to claude, not both")
	case c.hasResume && c.resume == "":
		return "", nil, false, fmt.Errorf("%w: --resume without an ID opens claude's session picker; pass --resume <session-id> (see 'entire stream list')", errPicker)
	case c.hasResume:
		if !uuidPattern.MatchString(c.resume) {
			return "", nil, false, fmt.Errorf("%w: --resume %q is not a session ID (claude would open its picker to search for it); pass --resume <session-id> (see 'entire stream list')", errPicker, c.resume)
		}
		return c.resume, args, true, nil
	case len(c.continues) > 0:
		id, err := latest()
		if err != nil {
			return "", nil, false, err
		}
		return id, replaceContinue(args, c.continues, id), false, nil
	}
	id, err = newID()
	if err != nil {
		return "", nil, false, err
	}
	return id, append([]string{sessionIDOption, id}, args...), false, nil
}

// replaceContinue replaces the first --continue (or -c) at with --resume
// <id>, and drops the others.
func replaceContinue(args []string, at []int, id string) []string {
	out := make([]string, 0, len(args)+1)
	for i, a := range args {
		if slices.Contains(at, i) {
			if i == at[0] {
				out = append(out, resumeOption, id)
			}
			continue
		}
		out = append(out, a)
	}
	return out
}
