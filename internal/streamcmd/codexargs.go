package streamcmd

// Which Codex session `entire stream codex` runs, from the arguments it
// passes to codex. Codex runs on its app-server daemon (--remote unix://)
// in a folder of the checkout (-C), both added here.

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/codex"
)

// codexValueOptions are codex's options that take a value (codex --help
// and codex resume --help, 0.156.1). --opt=value and -ovalue are one
// argument.
var codexValueOptions = []string{
	"-c", "--config", "-m", "--model", "-p", "--profile", "-s", "--sandbox",
	"-a", "--ask-for-approval", "--enable", "--disable", "--add-dir",
	"--local-provider", "--remote-auth-token-env", codexRemoteOption, "-C", "--cd",
}

// codexImageOptions take every following argument up to the next one
// starting with '-' (clap's num_args 1..).
var codexImageOptions = []string{"-i", "--image"}

const (
	codexRemoteOption   = "--remote"
	codexResumeCmd      = "resume"
	codexLastOption     = "--last"
	codexNoDaemonOption = "--no-daemon"
	codexRemoteAddr     = "unix://"
	codexDebugCmd       = "debug"
	codexHelpCmd        = "help"
	codexWorktreeOption = "--worktree"
)

// codexRefusedOptions are refused anywhere: entire stream codex sets where
// Codex runs, and on which server.
var codexRefusedOptions = map[string]string{
	codexNoDaemonOption: "--no-daemon runs Codex without its daemon, where entire stream codex can't see the session",
	codexRemoteOption:   "--remote: entire stream codex connects Codex to the local daemon itself (--remote unix://)",
	"-C":                "-C/--cd: entire stream codex runs Codex in the folder you start it from; cd there instead",
	"--cd":              "-C/--cd: entire stream codex runs Codex in the folder you start it from; cd there instead",
	codexWorktreeOption: "--worktree runs the session in a new worktree, outside this checkout's stream",
	"-h":                "run `codex --help` directly: there is nothing to stream",
	"--help":            "run `codex --help` directly: there is nothing to stream",
	"-V":                "run `codex --version` directly: there is nothing to stream",
	"--version":         "run `codex --version` directly: there is nothing to stream",
}

// codexPermissionRefusal: Codex 0.156.1 on its daemon refuses permission
// overrides on resume ("Permission overrides are not supported when resuming
// a remote task.") and exits, after the stream started.
const codexPermissionRefusal = "Codex doesn't accept permission overrides when resuming a session on its daemon; set them in the resumed session instead"

// codexResumePermissions are the permission overrides refused with resume,
// before or after it (-a and -s take a value; the others are flags).
var codexResumePermissions = map[string]string{
	"-a": codexPermissionRefusal, "--ask-for-approval": codexPermissionRefusal,
	"-s": codexPermissionRefusal, "--sandbox": codexPermissionRefusal,
	"--approve-for-me":                           codexPermissionRefusal,
	"--dangerously-bypass-approvals-and-sandbox": codexPermissionRefusal,
}

// codexResumeRefused are refused with resume: they widen its picker.
var codexResumeRefused = map[string]string{
	"--all":                     "--all widens resume's picker; pass resume <session-id> (see 'entire stream list')",
	"--include-non-interactive": "--include-non-interactive widens resume's picker; pass resume <session-id>",
}

// codexSubcommands are codex's commands other than resume (codex --help,
// 0.156.1), each refused with its reason.
var codexSubcommands = map[string]string{
	"exec":             "runs Codex non-interactively, without its daemon",
	"e":                "runs Codex non-interactively, without its daemon",
	"review":           "runs a review non-interactively, without its daemon",
	"fork":             "forks into a new session Codex names itself; resume the fork with entire stream codex resume <id>",
	"agents":           "browses sessions; it starts none",
	"login":            "manages login",
	"logout":           "manages login",
	"mcp":              "manages MCP servers",
	"plugin":           "manages plugins",
	"app-server":       "manages the app server",
	"remote-control":   "manages the daemon",
	"app":              "launches the desktop app",
	"completion":       "prints shell completions",
	"update":           "updates Codex",
	"doctor":           "diagnoses the installation",
	"sandbox":          "runs a sandboxed command",
	codexDebugCmd:      "is debugging tooling",
	"apply":            "applies a diff",
	"a":                "applies a diff",
	"queue":            "queues a message for another session",
	"archive":          "archives a session",
	"delete":           "deletes a session",
	"migrate-rollouts": "migrates sessions",
	"unarchive":        "unarchives a session",
	"cloud":            "browses Codex Cloud tasks",
	"exec-server":      "runs the exec server",
	"features":         "inspects feature flags",
	codexHelpCmd:       "prints help",
}

// codexResolver answers what chooseCodexSession can't decide from the
// arguments.
type codexResolver struct {
	expect func(dir string) (codex.Session, error) // a new session launched in dir
	locate func(id string) (codex.Session, error)  // resume <id>
	latest func(dir string) (codex.Listed, error)  // resume --last: dir's newest thread
}

// codexArg is one of codex's arguments as its parser reads it.
type codexArg struct {
	i      int    // its index
	option string // the option's name ("" for a positional), without =value
	value  bool   // an option's value, or -i's
	text   string // a positional's text
}

// scanCodexArgs reads args the way codex's parser (clap) does, from start:
// options with their values skipped, positionals in order, everything
// after "--" positional.
func scanCodexArgs(args []string, start int) []codexArg {
	var out []codexArg
	for i := start; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			out = append(out, codexArg{i: i, option: "--"})
			for j := i + 1; j < len(args); j++ {
				out = append(out, codexArg{i: j, text: args[j]})
			}
			return out
		case strings.HasPrefix(a, "--"):
			name, _, inline := strings.Cut(a, "=")
			out = append(out, codexArg{i: i, option: name})
			if inline {
				continue
			}
			if slices.Contains(codexImageOptions, name) {
				for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
					i++
					out = append(out, codexArg{i: i, value: true})
				}
			} else if slices.Contains(codexValueOptions, name) && i+1 < len(args) {
				i++
				out = append(out, codexArg{i: i, value: true})
			}
		case strings.HasPrefix(a, "-") && len(a) >= 2:
			name := a[:2]
			out = append(out, codexArg{i: i, option: name})
			if len(a) > 2 { // -ovalue, or grouped flags
				continue
			}
			if slices.Contains(codexImageOptions, name) {
				for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
					i++
					out = append(out, codexArg{i: i, value: true})
				}
			} else if slices.Contains(codexValueOptions, name) && i+1 < len(args) {
				i++
				out = append(out, codexArg{i: i, value: true})
			}
		default:
			out = append(out, codexArg{i: i, text: a})
		}
	}
	return out
}

// refusedOption is the refusal of the first option of scanned found in
// refused, if any.
func refusedOption(scanned []codexArg, refused map[string]string) error {
	for _, a := range scanned {
		if a.value || a.option == "" {
			continue
		}
		if why, ok := refused[a.option]; ok {
			return errors.New(why)
		}
	}
	return nil
}

// chooseCodexSession maps codex's arguments to the session to follow and
// the arguments to run codex with, which always run it on the daemon in a
// folder of the checkout:
//
//   - no subcommand: a new session in dir, run as
//     codex --remote unix:// -C <dir> <args…>;
//   - resume <uuid>: that thread, run as
//     codex <pre> resume --remote unix:// -C <its cwd> <rest…> (the launch
//     folder when its cwd no longer exists): resume's own options, and so
//     these, go after resume;
//   - resume --last: dir's newest thread, as resume <its uuid>.
//
// It refuses codex's other subcommands, resume without a UUID (a name, or
// the picker), and options that change where or on which server Codex
// runs. Expect is called last, so a refusal leaves no connection open.
func chooseCodexSession(args []string, dir string, r codexResolver) (codex.Session, []string, error) {
	scanned := scanCodexArgs(args, 0)
	if err := refusedOption(scanned, codexRefusedOptions); err != nil {
		return codex.Session{}, nil, err
	}
	sub, name := -1, "" // the first positional: a subcommand or the prompt
	for _, a := range scanned {
		if a.option == "--" {
			break
		}
		if a.option == "" && !a.value {
			sub, name = a.i, a.text
			break
		}
	}
	if sub >= 0 {
		if why, ok := codexSubcommands[name]; ok {
			return codex.Session{}, nil, fmt.Errorf("codex %s %s; entire stream codex streams interactive sessions only (run it as plain codex)", name, why)
		}
		if name == codexResumeCmd {
			if err := refusedOption(scanned, codexResumePermissions); err != nil {
				return codex.Session{}, nil, err
			}
			return chooseCodexResume(args, sub, dir, r)
		}
	}
	s, err := r.expect(dir)
	if err != nil {
		return codex.Session{}, nil, err
	}
	return s, append(codexDaemonArgs(dir), args...), nil
}

// codexDaemonArgs run Codex on the local daemon, in dir.
func codexDaemonArgs(dir string) []string {
	return []string{codexRemoteOption, codexRemoteAddr, "-C", dir}
}

// chooseCodexResume handles codex <pre> resume <rest> (resume at index at).
func chooseCodexResume(args []string, at int, dir string, r codexResolver) (codex.Session, []string, error) {
	rest := scanCodexArgs(args, at+1)
	if err := refusedOption(rest, codexResumeRefused); err != nil {
		return codex.Session{}, nil, err
	}
	id, idAt, last, images := "", -1, false, false
	var lasts []int // where --last is, as an option (not after --)
	for _, a := range rest {
		switch {
		case a.option == codexLastOption:
			last = true
			lasts = append(lasts, a.i)
		case slices.Contains(codexImageOptions, a.option) && slices.Contains(codexImageOptions, args[a.i]):
			images = true // -i written apart: it takes the words that follow
		case a.option == "" && !a.value && idAt < 0:
			id, idAt = a.text, a.i
		}
	}
	if lower := strings.ToLower(id); lower != id && validCodexID(lower) {
		id = lower // Codex's IDs are lower case; accept them in any
	}
	var s codex.Session
	var err error
	var tail []string
	for i := at + 1; i < len(args); i++ {
		switch {
		case slices.Contains(lasts, i):
		case i == idAt:
			tail = append(tail, id)
		default:
			tail = append(tail, args[i])
		}
	}
	switch {
	case last && idAt >= 0 && validCodexID(id):
		return codex.Session{}, nil, errors.New("pass either resume <session-id> or resume --last, not both")
	case last && images:
		// In `resume -i a.png --last look`, --last ends -i's values; the
		// rewrite drops --last and puts the ID first, so look would become
		// another image.
		return codex.Session{}, nil, errors.New("pass the session ID instead of --last when attaching images")
	case last:
		l, lerr := r.latest(dir)
		if errors.Is(lerr, codex.ErrUnknownSession) {
			return codex.Session{}, nil, errors.New("no Codex session in this folder to resume (see 'entire stream list')")
		}
		if lerr != nil {
			return codex.Session{}, nil, lerr
		}
		if s, err = r.locate(l.ID); err != nil {
			return codex.Session{}, nil, err
		}
		tail = append([]string{l.ID}, tail...)
	case idAt < 0:
		return codex.Session{}, nil, errors.New("codex resume needs a session ID here (its picker can't be followed): pass resume <session-id> or resume --last (see 'entire stream list')")
	case !validCodexID(id):
		return codex.Session{}, nil, fmt.Errorf("codex resume %q: not a session ID (a UUID); resuming by name isn't supported (see 'entire stream list')", id)
	default:
		if s, err = r.locate(id); err != nil {
			return codex.Session{}, nil, err
		}
	}
	runIn := s.Dir
	if info, err := os.Stat(runIn); err != nil || !info.IsDir() {
		runIn = dir
	}
	s.Dir = runIn // where codex runs
	out := slices.Clone(args[:at+1])
	out = append(out, codexDaemonArgs(runIn)...)
	return s, append(out, tail...), nil
}

// validCodexID reports whether id is a thread ID (a lower-case UUID).
func validCodexID(id string) bool {
	return len(id) == 36 && strings.Count(id, "-") == 4 && strings.Trim(id, "0123456789abcdef-") == "" &&
		id[8] == '-' && id[13] == '-' && id[18] == '-' && id[23] == '-'
}
