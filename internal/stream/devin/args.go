package devin

// Which Devin session `entire stream devin` launches, from the arguments it
// passes to devin. Devin names a new session itself, so a new one is found
// after the launch; a resumed one must be known before devin starts.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// optionArg is how a devin option takes a value.
type optionArg int

const (
	noValue       optionArg = iota
	value                   // the next argument, or --opt=value
	optionalValue           // the next argument unless it starts with -, or --opt=value
)

const (
	resumeOption   = "--resume"
	continueOption = "--continue"
	cloudOption    = "--cloud"
	helpOption     = "--help"
	versionOption  = "--version"
)

// options are devin's own (devin --help, 3000.18.13), by long name.
var options = map[string]optionArg{
	"--print": optionalValue, continueOption: noValue, resumeOption: optionalValue, "--prompt-file": value,
	"--model": value, "--permission-mode": value, "--sandbox": noValue, cloudOption: noValue,
	"--process-model": value, "--config": value, "--verbosity": value, "--export": optionalValue,
	"--respect-workspace-trust": optionalValue, helpOption: noValue, versionOption: noValue,
}

var shorts = map[string]string{"-p": "--print", "-c": continueOption, "-r": resumeOption, "-h": helpOption, "-V": versionOption}

// subcommands are devin's: as its first operand, one runs instead of a
// session. Any other operand before -- is a path, which opens Devin Desktop.
var subcommands = strings.Fields(`list ls rm cloud ssh forward desktop mcp rules skills plugins models
	sandbox computer-use setup auth migrate completion doctor update uninstall version acp daemon help`)

// resolver answers what chooseSession can't decide from the arguments.
type resolver struct {
	resume func(id string) error  // --resume <id>: the session to resume
	latest func() (string, error) // --continue: the session to resume
}

// parsed is what devin's arguments say about its session.
type parsed struct {
	resumes   []string // each --resume's value
	continues []int    // the arguments that are --continue
	refused   string   // the first option given that runs no session on this machine
}

// chooseSession maps devin's arguments to the session to run and the
// arguments to run it with; fresh is true for a new session (found after the
// launch):
//
//   - -r/--resume <id> (or --resume=<id>): that session, the arguments as
//     they are;
//   - -c/--continue: the session last active in the launch folder (r.latest),
//     run as --resume <id> instead, so that devin can't pick another;
//   - neither: a new session.
//
// It refuses --resume without an ID (devin's picker), both, --cloud, devin's
// subcommands, a path, --help and --version, and grouped short options with
// -c or -r. What follows -- is the prompt.
func chooseSession(args []string, r resolver) (out []string, fresh bool, err error) {
	p, err := parse(args)
	if err != nil {
		return nil, false, err
	}
	switch {
	case p.refused == cloudOption:
		return nil, false, errors.New("--cloud runs the session on Devin's machines, not here; not supported by entire stream devin")
	case p.refused != "":
		return nil, false, fmt.Errorf("%s runs no session; run it as plain devin", p.refused)
	case len(p.resumes) > 1:
		return nil, false, errors.New("pass --resume to devin once")
	case len(p.resumes) == 1 && len(p.continues) > 0:
		return nil, false, errors.New("pass either --resume or --continue to devin, not both")
	case len(p.resumes) == 1 && p.resumes[0] == "":
		return nil, false, errors.New("--resume needs a session ID (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)")
	case len(p.resumes) == 1:
		return args, false, r.resume(p.resumes[0])
	case len(p.continues) > 0:
		id, err := r.latest()
		if err != nil {
			return nil, false, err
		}
		out = ResumeArgs(id)
		for i, a := range args {
			if !slices.Contains(p.continues, i) {
				out = append(out, a)
			}
		}
		return out, false, nil
	}
	return args, true, nil
}

func parse(args []string) (parsed, error) {
	var p parsed
	unknown := false // an option devin may read with a value: later operands are not checked
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break // the prompt
		}
		name, val, hasValue := a, "", false
		if strings.HasPrefix(a, "-") {
			name, val, hasValue = strings.Cut(a, "=")
		}
		if long, ok := shorts[name]; ok {
			name = long
		}
		kind, known := options[name]
		switch {
		case known:
		case len(a) > 2 && a[0] == '-' && a[1] != '-' && strings.ContainsAny(a[1:], "cr"):
			return p, fmt.Errorf("%s: pass -c and -r to devin on their own (e.g. -r <id>), so entire stream can tell the session", a)
		case strings.HasPrefix(a, "-") && len(a) > 1:
			unknown = true
			continue
		case unknown:
			continue
		case slices.Contains(subcommands, a):
			return p, fmt.Errorf("devin %s is a devin subcommand, not a session entire stream devin can stream; run it as plain devin", a)
		default:
			return p, fmt.Errorf("%q: a path opens Devin Desktop, which entire stream devin doesn't stream; a prompt goes after another -- (entire stream devin -- -- %q)", a, a)
		}
		at := i
		if !hasValue && kind != noValue && i+1 < len(args) && args[i+1] != "--" &&
			(kind == value || !strings.HasPrefix(args[i+1], "-")) {
			i++
			val = args[i]
		}
		switch name {
		case resumeOption:
			p.resumes = append(p.resumes, val)
		case continueOption:
			p.continues = append(p.continues, at)
		case cloudOption, helpOption, versionOption:
			if p.refused == "" {
				p.refused = name
			}
		}
	}
	return p, nil
}

// ResumeArgs are the arguments, after --, of the agent command that resumes
// session id (--resume <id>): what entire stream devin:<id> runs.
func ResumeArgs(id string) []string { return []string{resumeOption, id} }
