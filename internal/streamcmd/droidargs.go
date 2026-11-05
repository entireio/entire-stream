package streamcmd

// Which Droid session `entire stream droid` launches, from the arguments it
// passes to droid: a resumed session is located before droid starts, and a
// new one is looked for in the launch folder's session folder.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// droidValueOptions are droid's options (0.243, Commander) that take the
// next argument as their value, whatever it is. --fork and --cwd take one
// too, but are refused.
var droidValueOptions = []string{
	"--settings", "--append-system-prompt", "--append-system-prompt-file",
	"--worktree-dir", droidAutoOption,
}

const (
	droidResumeOption   = "--resume"
	droidLastOption     = "--last"
	droidResumeCmd      = "resume"
	droidForkOption     = "--fork"
	droidCwdOption      = "--cwd"
	droidWorktreeOption = "--worktree"
	droidAutoOption     = "--auto"
)

// droidCommands are droid's subcommands other than resume and tui (which
// starts the default interactive mode), with their aliases (find is
// search's, sf software-factory's), when one is its first operand: exec
// isn't interactive and may fork or continue sessions itself; the others
// start no session. The list is Droid 1.1.0's, hidden ones included, read
// from its binary.
var droidCommands = []string{
	"exec", "daemon", "search", "find", "update", "mcp", "plugin", "computer", "doctor", helpCmd,
	"dataset", "deployment", "experiments", "pull-request", "record-triage-input", "rules",
	"software-factory", "sf", "space", "statusline-probe", "wiki-read", "wiki-search", "wiki-upload",
}

// droidResolver answers what chooseDroidSession can't decide from the
// arguments.
type droidResolver struct {
	newSession func() error                    // a new session, launched in the launch folder
	byID       func(id string) (string, error) // the full ID of the checkout's session id (or ID prefix)
	latest     func() (string, error)          // the ID of the launch folder's newest session
}

// droidScan is what droid's arguments say about its session.
type droidScan struct {
	operands    []int // where the operands are
	resume      int   // where -r / --resume is, or -1
	resumeValue int   // where its value is (the token itself for --resume=<id>), or -1
	last        []int // where --last is
	refused     error
}

// scanDroidArgs reads droid's arguments as Commander does: options
// anywhere before "--", a required value taken whatever it is, -r's
// optional value only when it doesn't start with '-'.
func scanDroidArgs(args []string) droidScan {
	c := droidScan{resume: -1, resumeValue: -1}
	refuse := func(err error) {
		if c.refused == nil {
			c.refused = err
		}
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, _, _ := strings.Cut(a, "=")
		switch {
		case a == "--":
			for j := i + 1; j < len(args); j++ {
				c.operands = append(c.operands, j)
			}
			return c
		case !strings.HasPrefix(a, "-") || a == "-":
			c.operands = append(c.operands, i)
		case a == "-r" || a == droidResumeOption:
			c.resume = i
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				c.resumeValue = i + 1
				i++
			}
		case name == droidResumeOption:
			c.resume, c.resumeValue = i, i
		case strings.HasPrefix(a, "-r"):
			refuse(fmt.Errorf("pass -r and the session ID as two arguments, not %q", a))
		case a == droidLastOption:
			c.last = append(c.last, i)
		case name == droidForkOption:
			refuse(errors.New("--fork copies a session into a new one droid names itself; not supported by entire stream droid"))
		case name == droidCwdOption:
			refuse(errors.New("--cwd runs droid in another folder; run entire stream droid from that folder instead"))
		case name == droidWorktreeOption || (strings.HasPrefix(a, "-w") && !strings.HasPrefix(a, "--")):
			refuse(errors.New("--worktree runs droid in a new git worktree, whose sessions are another folder's; not supported by entire stream droid"))
		case slices.Contains([]string{"-h", "--help", "-v", "--version"}, a):
			refuse(fmt.Errorf("droid %s starts no session; run it as plain droid", a))
		case slices.Contains(droidValueOptions, a):
			i++ // the value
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
// It refuses the picker (-r or resume with no ID), --fork, --cwd,
// -w/--worktree, a session link, exec and the subcommands that start no
// session (daemon, search, update, ...). Arguments after "--" are operands,
// passed on as they are.
func chooseDroidSession(args []string, r droidResolver) ([]string, error) {
	c := scanDroidArgs(args)
	if c.refused != nil {
		return nil, c.refused
	}
	cmd := ""
	if len(c.operands) > 0 {
		cmd = args[c.operands[0]]
	}
	if slices.Contains(droidCommands, cmd) {
		if cmd == "exec" {
			return nil, errors.New("droid exec runs without the terminal UI and may fork or continue sessions itself; run it as plain droid")
		}
		return nil, fmt.Errorf("droid %s is a droid subcommand with no session to stream; run it as plain droid", cmd)
	}
	resumeCmd := cmd == droidResumeCmd
	if !resumeCmd && c.resume < 0 {
		if len(c.last) > 0 {
			return nil, errors.New("--last goes with --resume: pass --resume --last to resume the newest session")
		}
		if err := r.newSession(); err != nil {
			return nil, err
		}
		return args, nil
	}
	if resumeCmd && c.resume >= 0 {
		return nil, errors.New("pass either droid resume or --resume, not both")
	}
	at := -1 // where the ID is
	if resumeCmd && len(c.operands) > 1 {
		at = c.operands[1]
	} else if !resumeCmd {
		at = c.resumeValue
	}
	id := ""
	if at >= 0 {
		id = args[at]
		if at == c.resume {
			_, id, _ = strings.Cut(id, "=")
		}
	}
	out := slices.Clone(args)
	switch {
	case id != "" && len(c.last) > 0:
		return nil, errors.New("pass either a session ID or --last, not both")
	case id != "":
		if strings.Contains(id, "/") || strings.Contains(id, ":") {
			return nil, fmt.Errorf("%q looks like a session link; pass the session's ID (see 'entire stream list')", id)
		}
		full, err := r.byID(id)
		if err != nil {
			return nil, err
		}
		if at == c.resume {
			out[at] = droidResumeOption + "=" + full
		} else {
			out[at] = full
		}
		return out, nil
	case len(c.last) > 0:
		full, err := r.latest()
		if err != nil {
			return nil, err
		}
		after := c.resume // the ID goes after -r / --resume, or after resume
		if resumeCmd {
			after = c.operands[0]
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
	return nil, fmt.Errorf("%w: it opens Droid's session picker; pass --resume <id> or --resume --last (see 'entire stream list')", errDroidPicker)
}
