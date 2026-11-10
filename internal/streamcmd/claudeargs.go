package streamcmd

// Which Claude session `entire stream claude` launches, from the arguments it
// passes to claude: the session's ID must be known before claude starts, so
// its transcript can be followed from its first line.

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// argKind is how claude's command line parser (commander) reads an option.
type argKind int

const (
	boolArg     argKind = iota // no value
	requiredArg                // <value>, <values...>: the next argument, whatever it is
	optionalArg                // [value]: the next argument unless it starts with '-'
)

// claudeLongOptions are claude's long options that take a value (claude
// --help, 2.1.x, and a few hidden ones), so a value is never read as an
// option. Unknown options are read as having no value; claude refuses them.
// A variadic option's further values never start with '-', so they read as
// positional arguments, which are skipped.
var claudeLongOptions = map[string]argKind{
	"add-dir": requiredArg, agentName: requiredArg, "agents": requiredArg,
	"allowedTools": requiredArg, "allowed-tools": requiredArg,
	"append-system-prompt": requiredArg, "append-system-prompt-file": requiredArg,
	"autocompact": requiredArg, "betas": requiredArg, "cloud": optionalArg,
	"debug": optionalArg, "debug-file": requiredArg,
	"disallowedTools": requiredArg, "disallowed-tools": requiredArg,
	"effort": requiredArg, "environment": requiredArg, "fallback-model": requiredArg,
	"file": requiredArg, "from-pr": optionalArg, "input-format": requiredArg,
	"json-schema": requiredArg, "max-budget-usd": requiredArg, "max-turns": requiredArg,
	"max-thinking-tokens": requiredArg, "mcp-config": requiredArg, "model": requiredArg,
	"name": requiredArg, "output-format": requiredArg, "permission-mode": requiredArg,
	"permission-prompt-tool": requiredArg, "permission-prompts": requiredArg,
	"plugin-dir": requiredArg, "plugin-url": requiredArg, "prompt-suggestions": optionalArg,
	"remote-control": optionalArg, "remote-control-session-name-prefix": requiredArg,
	resumeName: optionalArg, "resume-session-at": requiredArg, "session-id": requiredArg,
	"setting-sources": requiredArg, "settings": requiredArg, "system-prompt": requiredArg,
	"system-prompt-file": requiredArg, "system-prompt-snapshot": requiredArg,
	"teleport": optionalArg, "tools": requiredArg, "worktree": optionalArg,
}

// claudeShortOptions are claude's short options, by letter, and their long
// names.
var claudeShortOptions = map[byte]string{
	'c': "continue", 'd': "debug", 'h': "help", 'n': "name", 'p': "print",
	'r': resumeName, 'v': "version", 'w': "worktree",
}

const (
	agentName       = "agent"
	sessionIDOption = "--session-id"
	resumeName      = "resume"
	resumeOption    = "--" + resumeName
)

// uuidPattern is what claude accepts as a session ID.
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// sessionChoice is what claude's arguments say about its session.
type sessionChoice struct {
	sessionID          string // --session-id's value ("" when absent)
	resume             string // the last --resume's value ("" when absent or without a value)
	hasResume, hasFork bool
	continues          []argAt // where --continue / -c are
	settings           []argAt // where --settings is (--settings <v> or --settings=<v>)
	first              string  // the first positional argument ("" when none): a subcommand, or the prompt
	agent              string  // the last --agent's value: the main agent's name ("" when absent)
}

// argAt is an option's place: its argument and, for a short option in a
// group (-pc), its letter's index in it (else -1).
type argAt struct{ arg, letter int }

// scanClaudeArgs reads claude's arguments the way claude's parser does:
// values attached (--resume=<id>, -r<id>) or separate, values of other
// options skipped, short options combined (-pc), and nothing after "--".
func scanClaudeArgs(args []string) sessionChoice {
	var c sessionChoice
	isOption := func(a string) bool { return len(a) > 1 && a[0] == '-' }
	set := func(name, value string, hasValue bool, at argAt) {
		switch name {
		case "session-id":
			c.sessionID = value
		case resumeName:
			c.hasResume, c.resume = true, ""
			if hasValue {
				c.resume = value
			}
		case "fork-session":
			c.hasFork = true
		case "continue":
			c.continues = append(c.continues, at)
		case "settings":
			c.settings = append(c.settings, at)
		case agentName:
			c.agent = value
		}
	}
	// value takes the value of an option of kind that is not attached:
	// the argument after i, when kind takes it.
	value := func(kind argKind, i int) (string, bool) {
		if i+1 >= len(args) || kind == boolArg || (kind == optionalArg && isOption(args[i+1])) {
			return "", false
		}
		return args[i+1], true
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		if !isOption(a) {
			if c.first == "" {
				c.first = a
			}
			continue // a positional argument, or the next value of a variadic option
		}
		if long, ok := strings.CutPrefix(a, "--"); ok {
			name, v, attached := strings.Cut(long, "=")
			kind := claudeLongOptions[name]
			if attached {
				set(name, v, true, argAt{i, -1})
				continue
			}
			v, took := value(kind, i)
			set(name, v, took, argAt{i, -1})
			if took {
				i++
			}
			continue
		}
		// Short options, possibly combined: -pc is -p -c, -r<id> is -r <id>.
		for j := 1; j < len(a); j++ {
			name := claudeShortOptions[a[j]]
			kind := claudeLongOptions[name]
			at := argAt{i, j}
			if kind == boolArg {
				set(name, "", false, at)
				continue
			}
			if j+1 < len(a) {
				set(name, a[j+1:], true, at)
			} else if v, took := value(kind, i); took {
				set(name, v, true, at)
				i++
			} else {
				set(name, "", false, at)
			}
			break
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
//   - --resume <id> (-r, --resume=<id>): that session, unchanged, resumed;
//   - --continue (-c): the newest session of the launch folder (latest),
//     passed as --resume <id> instead;
//   - none of them: a new session, newID, with --session-id <id> added first.
//
// It refuses the picker (--resume without an ID, or with a search term) and
// --fork-session without --session-id: the session's ID would be unknown.
func chooseSession(args []string, latest, newID func() (string, error)) (id string, claudeArgs []string, resumed bool, err error) {
	c := scanClaudeArgs(args)
	switch {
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

// replaceContinue replaces each --continue (or -c, also in a group of
// short options) at with --resume <id>. In a group, --resume <id> goes
// first: the group's last option may take the next argument as its value
// (-cn name is --resume <id> -n name).
func replaceContinue(args []string, at []argAt, id string) []string {
	out := make([]string, 0, len(args)+2)
	for i, a := range args {
		var letters []int
		for _, p := range at {
			if p.arg == i {
				letters = append(letters, p.letter)
			}
		}
		if len(letters) == 0 {
			out = append(out, a)
			continue
		}
		out = append(out, resumeOption, id)
		if !slices.Contains(letters, -1) {
			// -c takes no value: removing it from its group leaves the
			// other options as they were.
			var rest []byte
			for j := 1; j < len(a); j++ {
				if !slices.Contains(letters, j) {
					rest = append(rest, a[j])
				}
			}
			if len(rest) > 0 {
				out = append(out, "-"+string(rest))
			}
		}
	}
	return out
}
