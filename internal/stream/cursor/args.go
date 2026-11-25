package cursor

// Which Cursor session `entire stream cursor` launches, from the arguments
// it passes to cursor-agent: the session ID must be known before
// cursor-agent starts, so its transcript can be followed from its first
// line.

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	agent "github.com/entireio/entire-stream/internal/cursor"
)

const (
	cursorResumeOption     = "--resume"
	cursorContinueOption   = "--continue"
	cursorNewSessionOption = "--new-session-id"
)

// cursorElsewhere are the options that put the session's files outside
// this folder or Cursor's default folders: refused.
var cursorElsewhere = []string{"--workspace", "--worktree", "-w", "--worktree-base", "--data-dir"}

// cursorOpt is one of the options that choose the session.
type cursorOpt struct {
	name     string // its long name
	value    string
	hasValue bool
	at       int // the argument it is in
}

// cursorParsed is what cursor-agent's arguments say about its session.
type cursorParsed struct {
	resumeCmd bool   // resume is cursor-agent's first argument
	lsCmd     bool   // ls is
	resumeArg string // the argument after resume, when it isn't an option
	opts      []cursorOpt
	elsewhere string // the first option of cursorElsewhere given
}

// last is the last occurrence of option name.
func (p cursorParsed) last(name string) (cursorOpt, bool) {
	for i := len(p.opts) - 1; i >= 0; i-- {
		if p.opts[i].name == name {
			return p.opts[i], true
		}
	}
	return cursorOpt{}, false
}

// scanCursorArgs finds the options that choose cursor-agent's session, and
// only those, before "--": --resume [id], --continue, --new-session-id <id>
// (a long one may carry its value, --resume=<id>), the resume and ls
// subcommands as cursor-agent's first argument (and what follows resume, if
// not an option), and cursorElsewhere (-w also with its value, -w<path>).
// --resume takes the next argument as its ID unless it starts with '-'.
// cursor-agent's other options aren't read, so an argument that is another
// option's value and looks like one of these is taken for it.
func scanCursorArgs(args []string) cursorParsed {
	var p cursorParsed
	start := 0
	if len(args) > 0 {
		switch args[0] {
		case "resume":
			p.resumeCmd, start = true, 1
			if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
				p.resumeArg = args[1]
			}
		case "ls":
			p.lsCmd = true
		}
	}
	for i := start; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		name, value, attached := a, "", false
		if strings.HasPrefix(a, "--") {
			name, value, attached = strings.Cut(a, "=")
		}
		o := cursorOpt{name: name, value: value, hasValue: attached, at: i}
		switch {
		case name == cursorResumeOption:
			if !attached && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				o.value, o.hasValue = args[i+1], true
				i++
			}
		case name == cursorNewSessionOption:
			if !attached && i+1 < len(args) {
				o.value, o.hasValue = args[i+1], true
				i++
			}
		case name == cursorContinueOption:
		case slices.Contains(cursorElsewhere, name) || (strings.HasPrefix(a, "-w") && !strings.HasPrefix(a, "--")):
			if !strings.HasPrefix(name, "--") {
				name = "-w" // -w<path>
			}
			if p.elsewhere == "" {
				p.elsewhere = name
			}
			continue
		default:
			continue
		}
		p.opts = append(p.opts, o)
	}
	return p
}

// cursorResolver answers what chooseCursorSession can't decide from the
// arguments.
type cursorResolver struct {
	newSession func(id string) error  // a new session with ID id
	resume     func(id string) error  // --resume <id>
	latest     func() (string, error) // --continue: the session to resume
}

// errCursorPicker is the refusal of Cursor's interactive session picker.
var errCursorPicker = errors.New("entire stream cursor must know the session before cursor-agent starts")

// chooseCursorSession maps cursor-agent's arguments to the session to run
// and the arguments to run it with:
//
//   - --resume <id> (or --resume=<id>, the last one wins): that session,
//     the arguments as they are;
//   - --continue, or the resume subcommand: the newest session of the
//     launch folder (by Cursor's rule), run as --resume <id> instead;
//   - none of them: a new session, with --new-session-id <newID()> added
//     unless one is given.
//
// A session ID given in upper case is passed on in lower case (lowerID).
//
// It refuses what has no session ID before launch (the ls picker, --resume
// without an ID), an argument after resume, which cursor-agent would send
// to the newest session as a prompt, and what puts the session's files elsewhere
// (cursorElsewhere).
func chooseCursorSession(args []string, r cursorResolver, newID func() (string, error)) ([]string, error) {
	p := scanCursorArgs(args)
	if p.lsCmd {
		return nil, fmt.Errorf("%w: cursor-agent ls opens Cursor's session picker; pass --resume <id> (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", errCursorPicker)
	}
	if p.resumeArg != "" {
		return nil, fmt.Errorf("cursor-agent resume takes no session ID or prompt (got %q): it resumes the newest session; pass --resume <id> for another (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", p.resumeArg)
	}
	if p.elsewhere != "" {
		return nil, fmt.Errorf("%s moves the session out of this folder or Cursor's default folders; not supported by entire stream cursor", p.elsewhere)
	}
	resume, resumed := p.last(cursorResumeOption)
	given, newGiven := p.last(cursorNewSessionOption)
	_, continued := p.last(cursorContinueOption)
	continues := p.resumeCmd || continued
	switch {
	case newGiven && (resumed || continues):
		return nil, fmt.Errorf("%s cannot be combined with --resume, --continue or resume", cursorNewSessionOption)
	case resumed && continues:
		return nil, errors.New("pass either --resume or --continue (or resume) to cursor-agent, not both")
	case resumed && (!resume.hasValue || resume.value == ""):
		return nil, fmt.Errorf("%w: --resume without an ID opens Cursor's session picker; pass --resume <id> (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", errCursorPicker)
	case resumed:
		args, id := lowerID(args, resume)
		if err := r.resume(id); err != nil {
			return nil, err
		}
		return args, nil
	case continues:
		id, err := r.latest()
		if err != nil {
			return nil, err
		}
		out := []string{cursorResumeOption, id}
		for i, a := range args {
			if (i == 0 && p.resumeCmd) || slices.ContainsFunc(p.opts, func(o cursorOpt) bool { return o.at == i && o.name == cursorContinueOption }) {
				continue
			}
			out = append(out, a)
		}
		return out, nil
	case newGiven:
		args, id := lowerID(args, given)
		if err := r.newSession(id); err != nil {
			return nil, err
		}
		return args, nil
	}
	id, err := newID()
	if err != nil {
		return nil, err
	}
	if err := r.newSession(id); err != nil {
		return nil, err
	}
	return append([]string{cursorNewSessionOption, id}, args...), nil
}

// lowerID is option o's value, a session ID, in lower case, and args with it
// so: Cursor makes lower-case IDs and names a session's files after its ID,
// so an upper-case one would name other files (or, on a case-insensitive
// file system, the same ones under a name the stream would not recognise).
// Anything but a session ID is left as it is, for the resolver to refuse.
func lowerID(args []string, o cursorOpt) ([]string, string) {
	id := strings.ToLower(o.value)
	if id == o.value || !agent.ValidID(o.value) {
		return args, o.value
	}
	args = slices.Clone(args)
	if args[o.at] == o.name {
		args[o.at+1] = id
	} else {
		args[o.at] = o.name + "=" + id
	}
	return args, id
}

// ResumeArgs are the arguments, after --, of the agent command that resumes
// session id (--resume <id>): what entire stream <agent>:<id> runs.
func ResumeArgs(id string) []string { return []string{cursorResumeOption, id} }
