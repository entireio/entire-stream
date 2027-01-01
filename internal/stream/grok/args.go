package grok

// Which Grok session `entire stream grok` launches, from the arguments it
// passes to grok: the session's ID must be known before grok starts, so its
// file can be followed from its first line.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	resumeOption    = "--resume"
	continueOption  = "--continue"
	sessionIDOption = "--session-id"
)

// grokResolver answers what chooseGrokSession can't decide from the arguments.
type grokResolver struct {
	expect func(id string) error // the new session, started with this ID
	resume func(id string) error // one of the checkout's sessions
	latest func() (string, error)
	newID  func() (string, error)
}

// elsewhere are the options that start a session whose ID or folder isn't
// known here, and why each is refused.
var elsewhere = map[string]string{
	"--fork-session": "it copies the session into a new one",
	"--worktree":     "it runs grok in a new git worktree",
	"-w":             "it runs grok in a new git worktree",
	"--cwd":          "it runs grok in another folder; run entire stream grok from that folder instead",
}

// chooseGrokSession maps grok's arguments to the session to stream and the
// arguments to run grok with:
//
//   - -r/--resume <id>: that session;
//   - -c/--continue, or -r/--resume with no ID: this folder's newest session,
//     given to grok by its ID so it can't pick another;
//   - -s/--session-id <uuid>: a new session with that ID;
//   - none of them: a new session, with an ID chosen here.
//
// It reads only those options, before "--", so another option's value that
// looks like one is taken for it.
func chooseGrokSession(args []string, r grokResolver) ([]string, error) {
	out := slices.Clone(args)
	chosen := -1 // where the option that chooses the session is
	var name, value string
	valueAt := -1 // the argument holding its value, when it is its own
	for i := 0; i < len(args) && args[i] != "--"; i++ {
		option, inline, hasInline := strings.Cut(args[i], "=")
		if why, refused := elsewhere[option]; refused {
			return nil, fmt.Errorf("%s is not supported by entire stream grok: %s", option, why)
		}
		if len(option) > 2 && option[0] == '-' && strings.ContainsRune("rcsw", rune(option[1])) {
			return nil, fmt.Errorf("write %s as separate arguments, such as %s <value>", args[i], option[:2])
		}
		switch option {
		case "-r":
			option = resumeOption
		case "-c":
			option = continueOption
		case "-s":
			option = sessionIDOption
		case resumeOption, continueOption, sessionIDOption:
		default:
			continue
		}
		if chosen >= 0 {
			return nil, errors.New("pass only one of --resume, --continue and --session-id")
		}
		chosen, name, value = i, option, inline
		if !hasInline && option != continueOption && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
			i++
			value, valueAt = args[i], i
		}
	}
	switch {
	case chosen < 0:
		id, err := r.newID()
		if err != nil {
			return nil, err
		}
		return append([]string{sessionIDOption, id}, out...), r.expect(id)
	case name == sessionIDOption:
		if value == "" {
			return nil, errors.New("--session-id needs a UUID")
		}
		return out, r.expect(value)
	case value != "":
		return out, r.resume(value)
	}
	id, err := r.latest()
	if err != nil {
		return nil, err
	}
	end := chosen + 1
	if valueAt >= 0 { // an empty value
		end = valueAt + 1
	}
	return slices.Replace(out, chosen, end, resumeOption, id), nil
}

// ResumeArgs are the arguments, after --, of the agent command that resumes
// session id: what entire stream grok:<id> runs.
func ResumeArgs(id string) []string { return []string{resumeOption, id} }
