package streamcmd

// Which Pi session `entire stream pi` launches, from the arguments it passes
// to pi: the session file must be known before pi starts, so it can be
// followed from its first line.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// piValueOptions are pi's options that take the next argument as their
// value, whatever it is, when there is one (Pi 1.1's cli/args.js); a
// trailing one takes none.
var piValueOptions = []string{
	"--provider", "--model", "--api-key", "--system-prompt",
	"--append-system-prompt", "--name", "-n", piSessionOption, piSessionIDOption,
	piForkOption, piSessionDirOption, "--models", "--tools", "-t",
	"--exclude-tools", "-xt", "--thinking", "--export", "--extension", "-e",
	"--skill", "--prompt-template", "--theme",
}

// piDashlessValueOptions take the next argument as their value only when it
// does not start with '-'. --list-models, --print (-p) and unknown long
// options also need it not to start with '@' (--print accepts "---..."), so
// their values are never options either and need no skipping.
var piDashlessValueOptions = []string{"--mode", "--use-theme", "--tui-mode"}

const (
	piSessionOption    = "--session"
	piSessionIDOption  = "--session-id"
	piForkOption       = "--fork"
	piSessionDirOption = "--session-dir"
)

// piResolver answers what choosePiSession can't decide from the arguments.
// Each returns the session file to run with, absolute.
type piResolver struct {
	newFile func() (string, error)            // a new session file in the launch folder's session folder
	byPath  func(path string) (string, error) // --session <path>
	byID    func(prefix string) (string, error)
	latest  func() (string, error) // --continue: "" when there is none
}

// piChoice is what pi's arguments say about its session.
type piChoice struct {
	sessions                         []int // where --session <value> is, by the option's index
	continues                        []int // where -c / --continue are
	resume, fork, noSession, sessDir bool
	sessionID                        bool // --session-id <id>
}

// scanPiArgs reads pi's arguments the way Pi's parser does: one by one,
// exact tokens only (no --opt=value, no grouped short options), values of
// options skipped, and nothing after "--", which is all message text.
func scanPiArgs(args []string) piChoice {
	var c piChoice
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch a {
		case "--":
			return c
		case "-c", "--continue":
			c.continues = append(c.continues, i)
			continue
		case "-r", resumeOption:
			c.resume = true
			continue
		case "--no-session":
			c.noSession = true
			continue
		}
		if slices.Contains(piDashlessValueOptions, a) {
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++ // the value
			}
			continue
		}
		if !slices.Contains(piValueOptions, a) || i+1 >= len(args) {
			continue
		}
		switch a {
		case piSessionOption:
			c.sessions = append(c.sessions, i)
		case piSessionIDOption:
			c.sessionID = true
		case piForkOption:
			c.fork = true
		case piSessionDirOption:
			c.sessDir = true
		}
		i++ // the value
	}
	return c
}

// piSubcommands are what Pi runs as a command, not a session, when one is
// its first argument (Pi's handleConfigCommand and parsePackageCommand).
var piSubcommands = []string{"config", "install", "uninstall", "remove", "update", "list", "auth", "mcp"}

// errPiPicker is the refusal of Pi's interactive session picker.
var errPiPicker = errors.New("entire stream pi must know the session file before pi starts")

// choosePiSession maps Pi's arguments to the session file to run and the
// arguments to run Pi with, which always hold --session <file>:
//
//   - --session <path or ID prefix>: that session (the last one wins),
//     every --session replaced by one --session <file> where the last was
//     (when the last is empty, Pi reads it as none: every --session is
//     dropped and the rules below apply);
//   - --continue (-c): the newest session of the launch folder, or a new
//     one when there is none, with --continue removed;
//   - none of them: a new session file.
//
// It refuses Pi's subcommands (config, install, ...), the picker (--resume,
// -r), --session-id, --fork, --no-session and --session-dir: the session
// file would be unknown, missing or elsewhere. Arguments after "--" are
// message text, passed on as they are.
func choosePiSession(args []string, r piResolver) (file string, piArgs []string, err error) {
	// --session <file> goes first, so Pi would read a subcommand as a prompt.
	if len(args) > 0 && slices.Contains(piSubcommands, args[0]) {
		return "", nil, fmt.Errorf("pi %s is a pi subcommand with no session to stream; run it as plain pi", args[0])
	}
	c := scanPiArgs(args)
	if n := len(c.sessions); n > 0 && args[c.sessions[n-1]+1] == "" {
		args = replaceSessions(args, c.sessions, "")
		c = scanPiArgs(args)
	}
	// --session with --resume or --continue is refused on purpose, though
	// Pi would use --session and ignore the other.
	switch {
	case c.resume:
		return "", nil, fmt.Errorf("%w: --resume opens Pi's session picker; pass --session <id or file> (see 'entire stream list')", errPiPicker)
	case c.sessionID:
		return "", nil, errors.New("--session-id names a session pi creates or finds itself; pass --session <id or file> (see 'entire stream list') or no session option")
	case c.fork:
		return "", nil, errors.New("--fork copies a session into a new file pi names itself; not supported by entire stream pi")
	case c.noSession:
		return "", nil, errors.New("--no-session writes no session file, so there is nothing to stream")
	case c.sessDir:
		return "", nil, errors.New("--session-dir moves Pi's sessions; entire stream pi follows the default session folders only")
	case len(c.sessions) > 0 && len(c.continues) > 0:
		return "", nil, errors.New("pass either --session or --continue to pi, not both")
	case len(c.sessions) > 0:
		last := c.sessions[len(c.sessions)-1]
		v := args[last+1]
		if strings.ContainsAny(v, `/\`) || strings.HasSuffix(v, ".jsonl") { // Pi's test for a path
			file, err = r.byPath(v)
		} else {
			file, err = r.byID(v)
		}
		if err != nil {
			return "", nil, err
		}
		return file, replaceSessions(args, c.sessions, file), nil
	case len(c.continues) > 0:
		file, err = r.latest()
		if err != nil {
			return "", nil, err
		}
		if file == "" {
			if file, err = r.newFile(); err != nil {
				return "", nil, err
			}
		}
		out := []string{piSessionOption, file}
		for i, a := range args {
			if !slices.Contains(c.continues, i) {
				out = append(out, a)
			}
		}
		return file, out, nil
	}
	file, err = r.newFile()
	if err != nil {
		return "", nil, err
	}
	return file, append([]string{piSessionOption, file}, args...), nil
}

// replaceSessions drops each --session and its value at, putting
// --session <file> where the last one was (nothing when file is "").
func replaceSessions(args []string, at []int, file string) []string {
	last := at[len(at)-1]
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		if slices.Contains(at, i) {
			if i == last && file != "" {
				out = append(out, piSessionOption, file)
			}
			i++ // the value
			continue
		}
		out = append(out, args[i])
	}
	return out
}
