package cursor

// Which Cursor session `entire stream cursor` launches, from the arguments
// it passes to cursor-agent: the session ID must be known before
// cursor-agent starts, so its transcript can be followed from its first
// line.

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	agent "github.com/entireio/entire-stream/internal/cursor"
)

// cursorOptionArg is how a cursor-agent option (2026.10.19's root command)
// takes a value.
type cursorOptionArg int

const (
	cursorFlag     cursorOptionArg = iota // no value
	cursorRequired                        // <value>: the next argument, whatever it is
	cursorOptional                        // [value]: the next argument unless it is an option
)

// cursorOptionKinds are cursor-agent's root options, the hidden ones included,
// by their long name; cursorShort maps the short ones to it.
var cursorOptionKinds = map[string]cursorOptionArg{
	cursorVersionOption: cursorFlag, "--debug": cursorFlag, "--stderr": cursorFlag, cursorHelpOption: cursorFlag,
	"--api-key": cursorRequired, "--header": cursorRequired, "--statsig-overrides": cursorRequired,
	"--disable-project-configs": cursorFlag, "--auth-token": cursorRequired, "--endpoint": cursorRequired,
	"--website-url": cursorRequired, "--agent-endpoint": cursorRequired, "--base-url": cursorRequired,
	"--local-agent-api-key": cursorRequired, "--enable-bedrock": cursorFlag, "--enable-local-bedrock": cursorFlag,
	"--authless": cursorFlag, "--insecure": cursorFlag, "--http-version": cursorRequired,
	"--repo-endpoint": cursorRequired, "--repo-insecure": cursorFlag, "--repo-http-version": cursorRequired,
	"--print": cursorFlag, "--output-format": cursorRequired, "--stream-partial-output": cursorFlag,
	"--show-thinking": cursorFlag, "--printenv": cursorFlag, "--single-turn": cursorFlag,
	"--background-shell-timeout": cursorRequired, "--image": cursorRequired, "--disable-indexing": cursorFlag,
	"--disable-codebase-ref": cursorFlag, "--warm-request-context": cursorFlag, "--mode": cursorRequired,
	"--plan": cursorFlag, "--cloud": cursorFlag, "--background": cursorFlag, cursorResumeOption: cursorOptional,
	cursorContinueOption: cursorFlag, cursorNewSessionOption: cursorRequired, "--model": cursorRequired,
	"--dev-raw-model-slug": cursorRequired, "--list-models": cursorFlag, "--system-prompt": cursorRequired,
	"--conversation-history-file": cursorRequired, "--harness": cursorRequired,
	"--computer-use-coords": cursorRequired, "--exclude-workspace-context": cursorFlag,
	"--allowed-tools": cursorRequired, "--exclude-tools": cursorRequired, "--data-dir": cursorRequired,
	"--force": cursorFlag, "--yolo": cursorFlag, "--auto-review": cursorFlag, "--sandbox": cursorRequired,
	"--approve-mcps": cursorFlag, "--trust": cursorFlag, "--workspace": cursorRequired,
	"--add-dir": cursorRequired, "--plugin-dir": cursorRequired, "--worktree": cursorOptional,
	"--worktree-base": cursorRequired, "--skip-worktree-setup": cursorFlag, "--min-version": cursorRequired,
	"--disable-auto-update": cursorFlag, "--endless-retries": cursorFlag,
	"--retry-all-inference-errors": cursorFlag, "--conversation-group-id": cursorRequired,
}

var cursorShort = map[string]string{
	"-v": cursorVersionOption, "-h": cursorHelpOption, "-H": "--header", "-e": "--endpoint", "-k": "--insecure",
	"-p": "--print", "-c": "--cloud", "-b": "--background", "-f": "--force", "-w": "--worktree",
}

const (
	cursorResumeOption     = "--resume"
	cursorContinueOption   = "--continue"
	cursorNewSessionOption = "--new-session-id"
	cursorHelpOption       = "--help"
	cursorHelpCommand      = "help"
	cursorVersionOption    = "--version"
	cursorMCPCommand       = "mcp"
	cursorUpdateCommand    = "update"
)

// cursorSubcommands are cursor-agent's commands, hidden ones and aliases
// included, other than agent (the root command again), resume and ls: as
// its first operand, cursor-agent runs one of them instead of a session.
var cursorSubcommands = []string{
	"about", "acp", "automations", "bedrock", "cleanup-install-versions", "cloud", "create-chat",
	"dev", "dev-login", "env", "generate-rule", "rule", "get-channel", cursorHelpCommand, "install",
	"install-shell-integration", "local-worker", "login", "logout", cursorMCPCommand, "models", "persist",
	"plugin", "record", "repaint-debug", "repo", "sandbox", "set-channel", "shell-integration",
	"status", "whoami", "team", "uninstall-shell-integration", cursorUpdateCommand, "upgrade", "worker",
	"worker-server", "opus", "sonnet", "gpt5", "gpt-5",
}

// cursorOpt is one option cursor-agent's parser reads.
type cursorOpt struct {
	name     string // its long name
	value    string
	hasValue bool
	at       int // the argument it is in
}

// cursorParsed is what cursor-agent's parser reads from its arguments.
type cursorParsed struct {
	opts     []cursorOpt
	operands []int // where the operands are, before any unknown option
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

func (p cursorParsed) has(names ...string) string {
	for _, o := range p.opts {
		if slices.Contains(names, o.name) {
			return o.name
		}
	}
	return ""
}

// optionLike is Commander's test for an option: two characters or more,
// starting with -.
func optionLike(a string) bool { return len(a) > 1 && a[0] == '-' }

var negativeNumber = regexp.MustCompile(`^-\d*\.?\d+(e[+-]?\d+)?$`)

// cursorOption is the long name and value kind of option a, exact.
func cursorOption(a string) (string, cursorOptionArg, bool) {
	if long, ok := cursorShort[a]; ok {
		a = long
	}
	kind, ok := cursorOptionKinds[a]
	return a, kind, ok
}

// scanCursorArgs reads cursor-agent's arguments the way its parser
// (Commander 14) does: options anywhere (the root command reads them for
// its subcommands too), --opt=value, grouped short options and a value
// joined to a short one, an option's value skipped, and everything after
// "--" an operand.
func scanCursorArgs(args []string) cursorParsed {
	var p cursorParsed
	type token struct {
		s  string
		at int
	}
	queue := make([]token, len(args))
	for i, a := range args {
		queue[i] = token{a, i}
	}
	unknown := false
	operand := func(at int) {
		if !unknown && (len(p.operands) == 0 || p.operands[len(p.operands)-1] != at) {
			p.operands = append(p.operands, at)
		}
	}
	for len(queue) > 0 {
		t := queue[0]
		queue = queue[1:]
		if t.s == "--" {
			for _, rest := range queue {
				operand(rest.at)
			}
			break
		}
		if optionLike(t.s) {
			if name, kind, ok := cursorOption(t.s); ok {
				o := cursorOpt{name: name, at: t.at}
				switch {
				case kind == cursorRequired && len(queue) > 0:
					o.value, o.hasValue = queue[0].s, true
					queue = queue[1:]
				case kind == cursorOptional && len(queue) > 0 && (!optionLike(queue[0].s) || negativeNumber.MatchString(queue[0].s)):
					o.value, o.hasValue = queue[0].s, true
					queue = queue[1:]
				}
				p.opts = append(p.opts, o)
				continue
			}
		}
		if len(t.s) > 2 && t.s[0] == '-' && t.s[1] != '-' {
			if name, kind, ok := cursorOption(t.s[:2]); ok {
				if kind == cursorFlag {
					p.opts = append(p.opts, cursorOpt{name: name, at: t.at})
					queue = append([]token{{"-" + t.s[2:], t.at}}, queue...)
				} else {
					p.opts = append(p.opts, cursorOpt{name: name, value: t.s[2:], hasValue: true, at: t.at})
				}
				continue
			}
		}
		if strings.HasPrefix(t.s, "--") {
			if name, value, ok := strings.Cut(t.s, "="); ok {
				if name, kind, ok := cursorOption(name); ok && kind != cursorFlag {
					p.opts = append(p.opts, cursorOpt{name: name, value: value, hasValue: true, at: t.at})
					continue
				}
			}
		}
		if optionLike(t.s) {
			unknown = true // cursor-agent fails on it; later operands are not its
			continue
		}
		operand(t.at)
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
// without an ID or with -N), what isn't an interactive local session in
// the default folders (--print, --output-format, --stream-partial-output,
// --workspace, --worktree, --worktree-base, --data-dir, --cloud,
// --background), and cursor-agent's other subcommands and options that run
// no session.
func chooseCursorSession(args []string, r cursorResolver, newID func() (string, error)) ([]string, error) {
	p := scanCursorArgs(args)
	resumeCmd := -1
	if len(p.operands) > 0 {
		first := args[p.operands[0]]
		switch {
		case first == "agent":
		case first == "resume":
			if len(p.operands) > 1 {
				return nil, fmt.Errorf("cursor-agent resume takes no prompt (got %q)", args[p.operands[1]])
			}
			resumeCmd = p.operands[0]
		case first == "ls":
			return nil, fmt.Errorf("%w: cursor-agent ls opens Cursor's session picker; pass --resume <id> (see 'entire stream list')", errCursorPicker)
		case slices.Contains(cursorSubcommands, first):
			return nil, fmt.Errorf("cursor-agent %s is a cursor-agent subcommand, not a session entire stream cursor can stream; run it as plain cursor-agent", first)
		}
	}
	if o := p.has("--print", "--output-format", "--stream-partial-output"); o != "" {
		return nil, fmt.Errorf("%s runs cursor-agent without its interactive session; entire stream cursor streams interactive sessions only", o)
	}
	if o := p.has("--workspace", "--worktree", "--worktree-base", "--data-dir"); o != "" {
		return nil, fmt.Errorf("%s moves the session out of this folder or Cursor's default folders; not supported by entire stream cursor", o)
	}
	if o := p.has("--cloud", "--background"); o != "" {
		return nil, fmt.Errorf("%s is deprecated and runs no local session; not supported by entire stream cursor", o)
	}
	if o := p.has(cursorVersionOption, cursorHelpOption, "--list-models"); o != "" {
		return nil, fmt.Errorf("%s runs no session; run it as plain cursor-agent", o)
	}
	resume, resumed := p.last(cursorResumeOption)
	given, newGiven := p.last(cursorNewSessionOption)
	continues := resumeCmd >= 0 || p.has(cursorContinueOption) != ""
	switch {
	case newGiven && (resumed || continues):
		return nil, fmt.Errorf("%s cannot be combined with --resume, --continue or resume", cursorNewSessionOption)
	case resumed && continues:
		return nil, errors.New("pass either --resume or --continue (or resume) to cursor-agent, not both")
	case resumed && (!resume.hasValue || resume.value == ""):
		return nil, fmt.Errorf("%w: --resume without an ID opens Cursor's session picker; pass --resume <id> (see 'entire stream list')", errCursorPicker)
	case resumed && strings.HasPrefix(resume.value, "-"):
		return nil, fmt.Errorf("%w: --resume %s picks a session by its age; pass --resume <id> (see 'entire stream list')", errCursorPicker, resume.value)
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
			if i != resumeCmd && !(a == cursorContinueOption && slices.ContainsFunc(p.opts, func(o cursorOpt) bool { return o.at == i && o.name == cursorContinueOption })) {
				out = append(out, a)
			}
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
