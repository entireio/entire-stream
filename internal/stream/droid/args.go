package droid

// Which Droid session `entire stream droid` launches, from the arguments it
// passes to droid: a resumed session is located before droid starts, and a
// new one is looked for in the launch folder's session folder.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	droidResumeOption   = "--resume"
	droidLastOption     = "--last"
	droidResumeCmd      = "resume"
	droidForkOption     = "--fork"
	droidCwdOption      = "--cwd"
	droidWorktreeOption = "--worktree"
)

// droidResolver answers what chooseDroidSession can't decide from the
// arguments.
type droidResolver struct {
	newSession func() error                    // a new session, launched in the launch folder
	byID       func(id string) (string, error) // the full ID of the checkout's session id (or ID prefix)
	latest     func() (string, error)          // the ID of the launch folder's newest session
}

// droidScan is what droid's arguments say about its session.
type droidScan struct {
	resumeCmd   bool  // resume is droid's first argument
	resume      int   // where -r / --resume is, or -1
	resumeValue int   // where its ID is (the token itself for --resume=<id>), or -1
	last        []int // where --last is
	refused     error
}

// scanDroidArgs finds the options that choose droid's session, and only
// those, before "--": -r/--resume [id] (--resume=<id>), --last, the resume
// subcommand as droid's first argument (its ID the next argument), and those
// that put the session's files elsewhere, refused (--fork, --cwd,
// -w/--worktree, -w<path>). -r<id>, which droid reads as -r <id>, is
// refused: pass the ID as its own argument. An ID is the next argument unless it starts with '-'.
// Droid's other options aren't read, so an argument that is another
// option's value and looks like one of these is taken for it.
func scanDroidArgs(args []string) droidScan {
	c := droidScan{resume: -1, resumeValue: -1}
	refuse := func(err error) {
		if c.refused == nil {
			c.refused = err
		}
	}
	start := 0
	if len(args) > 0 && args[0] == droidResumeCmd {
		c.resumeCmd, start = true, 1
		if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
			c.resumeValue, start = 1, 2
		}
	}
	for i := start; i < len(args); i++ {
		a := args[i]
		name, _, _ := strings.Cut(a, "=")
		switch {
		case a == "--":
			return c
		case a == "-r" || a == droidResumeOption:
			c.resume = i
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				c.resumeValue = i + 1
				i++
			}
		case name == droidResumeOption:
			c.resume, c.resumeValue = i, i
		case strings.HasPrefix(a, "-r") && !strings.HasPrefix(a, "--"):
			refuse(fmt.Errorf("pass -r and the session ID as two arguments, not %q", a))
		case a == droidLastOption:
			c.last = append(c.last, i)
		case name == droidForkOption:
			refuse(errors.New("--fork copies a session into a new one droid names itself; not supported by entire stream droid"))
		case name == droidCwdOption:
			refuse(errors.New("--cwd runs droid in another folder; run entire stream droid from that folder instead"))
		case name == droidWorktreeOption || (strings.HasPrefix(a, "-w") && !strings.HasPrefix(a, "--")):
			refuse(errors.New("--worktree runs droid in a new git worktree, whose sessions are another folder's; not supported by entire stream droid"))
		}
	}
	return c
}

// errDroidPicker is the refusal of Droid's interactive session picker.
var errDroidPicker = errors.New("entire stream droid must know the session before droid starts")

// chooseDroidSession maps droid's arguments to the session to stream and
// the arguments to run droid with:
//
//   - -r/--resume <id> or resume <id> [prompt...]: that session (an ID
//     prefix is replaced by the full ID);
//   - --resume --last or resume --last: the launch folder's newest session,
//     given to droid as --resume <id> or resume <id>, so it can't pick
//     another;
//   - none of them: a new session, whose file droid names.
//
// It refuses the picker (-r or resume with no ID), -r<id>, --fork, --cwd,
// -w/--worktree and a session link. Arguments after "--" are passed on as
// they are.
func chooseDroidSession(args []string, r droidResolver) ([]string, error) {
	c := scanDroidArgs(args)
	if c.refused != nil {
		return nil, c.refused
	}
	if !c.resumeCmd && c.resume < 0 {
		if len(c.last) > 0 {
			return nil, errors.New("--last goes with --resume: pass --resume --last to resume the newest session")
		}
		if err := r.newSession(); err != nil {
			return nil, err
		}
		return args, nil
	}
	if c.resumeCmd && c.resume >= 0 {
		return nil, errors.New("pass either droid resume or --resume, not both")
	}
	id := ""
	if c.resumeValue >= 0 {
		id = args[c.resumeValue]
		if c.resumeValue == c.resume {
			_, id, _ = strings.Cut(id, "=")
		}
	}
	out := slices.Clone(args)
	switch {
	case id != "" && len(c.last) > 0:
		return nil, errors.New("pass either a session ID or --last, not both")
	case id != "":
		if strings.Contains(id, "/") || strings.Contains(id, ":") {
			return nil, fmt.Errorf("%q looks like a session link; pass the session's ID (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", id)
		}
		full, err := r.byID(id)
		if err != nil {
			return nil, err
		}
		if c.resumeValue == c.resume {
			out[c.resumeValue] = droidResumeOption + "=" + full
		} else {
			out[c.resumeValue] = full
		}
		return out, nil
	case len(c.last) > 0:
		full, err := r.latest()
		if err != nil {
			return nil, err
		}
		after := c.resume // the ID goes after -r / --resume, or after resume
		if c.resumeCmd {
			after = 0
		} else if c.resumeValue == c.resume {
			out[after] = droidResumeOption // --resume= with no value
		}
		out = slices.Insert(out, after+1, full)
		for _, i := range slices.Backward(c.last) {
			if i > after {
				i++
			}
			out = slices.Delete(out, i, i+1)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: it opens Droid's session picker; pass --resume <id> or --resume --last (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)", errDroidPicker)
}

// ResumeArgs are the arguments, after --, of the agent command that resumes
// session id (--resume <id>): what entire stream <agent>:<id> runs.
func ResumeArgs(id string) []string { return []string{droidResumeOption, id} }
