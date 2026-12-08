package opencode

// Which OpenCode session `entire stream opencode` launches, from the
// arguments it passes to opencode. OpenCode names a new session itself (at
// its first prompt), so a new one is found after the launch; a resumed one
// must be known before opencode starts.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// openCodeOptionArg is how an opencode root option takes a value.
type openCodeOptionArg int

const (
	openCodeFlag  openCodeOptionArg = iota // no value
	openCodeValue                          // the next argument, or --opt=value
	openCodeArray                          // the next arguments up to an option
)

const (
	openCodeSessionOption  = "--session"
	openCodeContinueOption = "--continue"
	openCodeForkOption     = "--fork"
	openCodeHelpOption     = "--help"
	openCodeVersionOption  = "--version"
	openCodeModelOption    = "--model"
	openCodePromptOption   = "--prompt"
)

// openCodeArgs is how one opencode version reads its root command's
// arguments: its options by long name (shorts maps the short ones to it),
// its subcommands (as its first operand, opencode runs one of them instead
// of its TUI), the options refused with why, and whether --fork forks the
// session of --session or --continue.
type openCodeArgs struct {
	options     map[string]openCodeOptionArg
	shorts      map[string]string
	subcommands []string
	refused     map[string]string
	fork        bool
}

// openCode1Args is OpenCode 1's root command (1.18, yargs, strict).
var openCode1Args = openCodeArgs{
	options: map[string]openCodeOptionArg{
		openCodeHelpOption: openCodeFlag, openCodeVersionOption: openCodeFlag, "--print-logs": openCodeFlag,
		"--log-level": openCodeValue, "--pure": openCodeFlag, "--port": openCodeValue, "--hostname": openCodeValue,
		"--mdns": openCodeFlag, "--mdns-domain": openCodeValue, "--cors": openCodeArray, openCodeModelOption: openCodeValue,
		openCodeContinueOption: openCodeFlag, openCodeSessionOption: openCodeValue, openCodeForkOption: openCodeFlag,
		openCodePromptOption: openCodeValue, "--agent": openCodeValue, "--auto": openCodeFlag, "--mini": openCodeFlag,
		"--no-replay": openCodeFlag, "--replay-limit": openCodeValue,
	},
	shorts: map[string]string{
		"-h": openCodeHelpOption, "-v": openCodeVersionOption, "-m": openCodeModelOption, "-c": openCodeContinueOption, "-s": openCodeSessionOption,
	},
	subcommands: strings.Fields(`completion acp mcp attach run debug providers auth agent upgrade
		uninstall serve web models stats export import github pr session plugin plug db`),
	fork: true,
}

// openCode2Args is OpenCode 2's root command (2.2) with its global flags.
// It runs in the background service unless --standalone is given, which is
// the user's choice either way: its sessions are in the same database.
// --server connects to a server whose sessions may be elsewhere.
var openCode2Args = openCodeArgs{
	options: map[string]openCodeOptionArg{
		openCodeHelpOption: openCodeFlag, openCodeVersionOption: openCodeFlag, "--wizard": openCodeFlag,
		"--completions": openCodeValue, "--log-level": openCodeValue, "--print-logs": openCodeFlag,
		"--standalone": openCodeFlag, "--server": openCodeValue, "--auto": openCodeFlag, "--yolo": openCodeFlag,
		"--dangerously-skip-permissions": openCodeFlag, openCodeContinueOption: openCodeFlag,
		openCodeSessionOption: openCodeValue, openCodePromptOption: openCodeValue,
	},
	shorts: map[string]string{
		"-h": openCodeHelpOption, "-v": openCodeVersionOption, "-c": openCodeContinueOption, "-s": openCodeSessionOption,
	},
	subcommands: strings.Fields(`upgrade update uninstall acp api debug auth mcp plugin models stats
		mini run session service reload pair serve`),
	refused: map[string]string{
		"--server":      "connects opencode to another server, whose sessions this machine's OpenCode database may not have; not supported by entire stream opencode",
		"--wizard":      "runs no session; run it as plain opencode",
		"--completions": "runs no session; run it as plain opencode",
	},
}

// valued is a's options that take a value, long and short.
func (a openCodeArgs) valued() []string {
	var valued []string
	for name, kind := range a.options {
		if kind == openCodeValue {
			valued = append(valued, name)
		}
	}
	for short, long := range a.shorts {
		if a.options[long] == openCodeValue {
			valued = append(valued, short)
		}
	}
	return valued
}

// openCodeResolver answers what chooseOpenCodeSession can't decide from the
// arguments.
type openCodeResolver struct {
	resume func(id string) error  // --session <id>: the session to resume
	latest func() (string, error) // --continue: the session to resume
}

// chooseOpenCodeSession maps opencode's arguments to the session to run and
// the arguments to run it with; fresh is true for a new session (found
// after the launch):
//
//   - -s/--session <id> (or --session=<id>): that session, the arguments as
//     they are;
//   - -c/--continue: the newest session of the launch folder (r.latest),
//     run as --session <id> instead;
//   - with either, OpenCode 1's --fork: a new session forked from it,
//     found after the launch;
//   - none of them: a new session.
//
// spec is how the installed opencode reads its arguments (OpenCode 1 or
// 2). It refuses a project path (opencode would run elsewhere), opencode's
// subcommands, --help and --version, the options spec refuses, --fork
// alone, grouped short options with -c or -s, and both -s and -c.
func chooseOpenCodeSession(args []string, spec openCodeArgs, r openCodeResolver) (out []string, fresh bool, err error) {
	type opt struct {
		name, value string
		at          int
	}
	var opts []opt
	unknown := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			if i+1 < len(args) && !unknown {
				return nil, false, spec.operand(args[i+1])
			}
			break
		}
		name, value, hasValue := a, "", false
		if strings.HasPrefix(a, "-") && len(a) > 1 {
			if n, v, ok := strings.Cut(a, "="); ok {
				name, value, hasValue = n, v, true
			}
		}
		if long, ok := spec.shorts[name]; ok {
			name = long
		}
		kind, known := spec.options[name]
		switch {
		case known:
			o := opt{name: name, value: value, at: i}
			if kind == openCodeValue && !hasValue && i+1 < len(args) {
				i++
				o.value = args[i]
			}
			for kind == openCodeArray && !hasValue && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
			opts = append(opts, o)
		case len(a) > 2 && a[0] == '-' && a[1] != '-' && strings.ContainsAny(a[1:], "cs"):
			return nil, false, fmt.Errorf("%s: pass -c and -s to opencode on their own (e.g. -s <id>), so entire stream can tell the session", a)
		case strings.HasPrefix(a, "-") && len(a) > 1:
			unknown = true // opencode reads it, maybe with a value: later operands are not checked
		case !unknown:
			return nil, false, spec.operand(a)
		}
	}
	var sessions []opt
	continues, fork := false, false
	for _, o := range opts {
		if why, ok := spec.refused[o.name]; ok {
			return nil, false, fmt.Errorf("%s %s", o.name, why)
		}
		switch o.name {
		case openCodeHelpOption, openCodeVersionOption:
			return nil, false, fmt.Errorf("%s runs no session; run it as plain opencode", o.name)
		case openCodeSessionOption:
			sessions = append(sessions, o)
		case openCodeContinueOption:
			continues = true
		case openCodeForkOption:
			fork = spec.fork
		}
	}
	switch {
	case len(sessions) > 1:
		return nil, false, errors.New("pass --session to opencode once")
	case len(sessions) == 1 && continues:
		return nil, false, errors.New("pass either --session or --continue to opencode, not both")
	case len(sessions) == 1 && (sessions[0].value == "" || strings.HasPrefix(sessions[0].value, "-")):
		return nil, false, errors.New("--session needs a session ID (see 'entire stream list', and 'entire stream list --unstreamed' for those never streamed)")
	case len(sessions) == 1:
		if err := r.resume(sessions[0].value); err != nil {
			return nil, false, err
		}
		return args, fork, nil
	case continues:
		id, err := r.latest()
		if err != nil {
			return nil, false, err
		}
		out = []string{"--session", id}
		for i, a := range args {
			if !slices.ContainsFunc(opts, func(o opt) bool { return o.at == i && o.name == openCodeContinueOption }) {
				out = append(out, a)
			}
		}
		return out, fork, nil
	case fork:
		return nil, false, errors.New("--fork forks the session of --session or --continue; pass one of them too")
	}
	return args, true, nil
}

// operand is the refusal of an operand: a subcommand, or the project path
// (OpenCode 2: directory) opencode would run in.
func (spec openCodeArgs) operand(a string) error {
	if slices.Contains(spec.subcommands, a) {
		return fmt.Errorf("opencode %s is an opencode subcommand, not a session entire stream opencode can stream; run it as plain opencode", a)
	}
	return fmt.Errorf("%q: a project path runs opencode in another folder; cd there and run entire stream opencode without it", a)
}

// ResumeArgs are the arguments, after --, of the agent command that resumes
// session id (--session <id>): what entire stream opencode:<id> runs.
func ResumeArgs(id string) []string { return []string{openCodeSessionOption, id} }
