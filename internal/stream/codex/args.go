package codex

// Which Codex session `entire stream codex` runs, from the arguments it
// passes to codex. Codex runs as plain codex with the user's arguments,
// unchanged except resume --last, which becomes resume <its session ID> so
// codex resumes the session the stream follows.

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	agent "github.com/entireio/entire-stream/internal/codex"
)

// codexValueOptions are codex's options that take a value (codex --help
// and codex resume --help, 0.166.0). --opt=value and -ovalue are one
// argument.
var codexValueOptions = []string{
	"-c", "--config", "-m", codexModelOption, "-p", "--profile", "-s", codexSandboxOption,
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
	codexHelpCmd        = "help"
	codexWorktreeOption = "--worktree"
	codexExecCmd        = "exec"
	codexModelOption    = "--model"
	codexSandboxOption  = "--sandbox"
	codexHelpOption     = "--help"
	codexMCPCmd         = "mcp"
	codexPluginCmd      = "plugin"
	codexUpdateCmd      = "update"
	codexDebugCmd       = "debug"
	codexCloudCmd       = "cloud"
)

// codexHelpRefusal and codexVersionRefusal refuse codex's -h and -V.
const (
	codexHelpRefusal    = "run `codex --help` directly: there is nothing to stream"
	codexVersionRefusal = "run `codex --version` directly: there is nothing to stream"
	codexCdRefusal      = "-C/--cd: entire stream codex runs Codex in the folder you start it from; cd there instead"
)

// codexRefusedOptions are refused anywhere: each makes the session one
// whose saved files the stream can't find, or starts none.
var codexRefusedOptions = map[string]string{
	codexRemoteOption:   "--remote runs the session on another Codex app-server, whose saved files the stream can't follow; stream it where it runs instead",
	"-C":                codexCdRefusal,
	"--cd":              codexCdRefusal,
	codexWorktreeOption: "--worktree runs the session in a new worktree, outside this checkout's stream",
	"-h":                codexHelpRefusal,
	codexHelpOption:     codexHelpRefusal,
	"-V":                codexVersionRefusal,
	"--version":         codexVersionRefusal,
}

// codexResumeRefused are refused with resume: they widen its picker.
var codexResumeRefused = map[string]string{
	"--all":                     "--all widens resume's picker; pass resume <session-id> (codex's /status shows a session's ID)",
	"--include-non-interactive": "--include-non-interactive widens resume's picker; pass resume <session-id>",
}

// codexSubcommands are codex's commands other than resume (codex --help,
// 0.166.0, and the hidden ones its binary answers), each refused with its
// reason.
var codexSubcommands = map[string]string{
	codexExecCmd:       "runs Codex non-interactively, in its own process, where entire stream codex can't follow it",
	"e":                "runs Codex non-interactively, in its own process, where entire stream codex can't follow it",
	"review":           "runs a review non-interactively, in its own process, where entire stream codex can't follow it",
	"fork":             "forks into a new session Codex names itself; resume the fork with entire stream codex resume <id>",
	"agents":           "browses sessions; it starts none",
	"login":            "manages login",
	"logout":           "manages login",
	codexMCPCmd:        "manages MCP servers",
	codexPluginCmd:     "manages plugins",
	"app-server":       "manages the app server",
	"remote-control":   "manages Codex's daemon",
	"app":              "launches the desktop app",
	"completion":       "prints shell completions",
	codexUpdateCmd:     "updates Codex",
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
	codexCloudCmd:      "browses Codex Cloud tasks",
	"exec-server":      "runs the exec server",
	"features":         "inspects feature flags",
	codexHelpCmd:       "prints help",
	"tcp-tunnel":       "runs a TCP tunnel",
	"migrate-nfs-db":   "migrates Codex's database",
	// Hidden from codex --help (0.166.0), each answering its own --help.
	"cloud-tasks":         "browses Codex Cloud tasks",
	"execpolicy":          "is exec policy tooling",
	"stdio-to-uds":        "relays stdio to a socket",
	"responses-api-proxy": "runs the responses API proxy",
}

// codexResolver answers what chooseCodexSession can't decide from the
// arguments.
type codexResolver struct {
	expect func(dir string) (agent.Session, error) // a new session launched in dir
	resume func(id string) (agent.Session, error)  // resume <id>
	latest func(dir string) (agent.Listed, error)  // resume --last: dir's newest session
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
		case strings.HasPrefix(a, "-") && len(a) >= 2:
			// --opt=value, and -ovalue or grouped flags, are one argument.
			name, _, inline := strings.Cut(a, "=")
			if !strings.HasPrefix(a, "--") {
				name, inline = a[:2], len(a) > 2
			}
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

// codexThreadStore is the config key that saves sessions somewhere other
// than Codex's local rollout files (a remote thread store).
const codexThreadStore = "experimental_thread_store"

// refusedConfig refuses a -c/--config override of codexThreadStore: the
// session would have no local rollout to follow. (One set in config.toml
// or a profile isn't seen: its session is never found.)
func refusedConfig(args []string, scanned []codexArg) error {
	for _, a := range scanned {
		if a.option != "-c" && a.option != "--config" {
			continue
		}
		value := args[a.i]
		switch {
		case strings.HasPrefix(value, "--config="):
			value = strings.TrimPrefix(value, "--config=")
		case value != a.option:
			value = strings.TrimPrefix(value, "-c")
		case a.i+1 < len(args):
			value = args[a.i+1]
		default:
			continue
		}
		if strings.HasPrefix(strings.TrimSpace(value), codexThreadStore) {
			return fmt.Errorf("-c %s: Codex would save the session in another thread store, not its local session files, which is all entire stream codex follows", codexThreadStore)
		}
	}
	return nil
}

// chooseCodexSession maps codex's arguments to the session to follow and
// the arguments to run codex with:
//
//   - no subcommand: a new session in dir, codex's arguments unchanged;
//   - resume <uuid>: that session, the arguments unchanged (the ID lower
//     case);
//   - resume --last: dir's newest session, as resume <its uuid>, so codex
//     resumes the session followed.
//
// It refuses codex's other subcommands, resume without a UUID (a name, or
// the picker), and options that make the session one the stream can't
// find. Expect is called last.
func chooseCodexSession(args []string, dir string, r codexResolver) (agent.Session, []string, error) {
	scanned := scanCodexArgs(args, 0)
	if err := refusedOption(scanned, codexRefusedOptions); err != nil {
		return agent.Session{}, nil, err
	}
	if err := refusedConfig(args, scanned); err != nil {
		return agent.Session{}, nil, err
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
			return agent.Session{}, nil, fmt.Errorf("codex %s %s; entire stream codex streams interactive sessions only (run it as plain codex)", name, why)
		}
		if name == codexResumeCmd {
			return chooseCodexResume(args, sub, dir, r)
		}
	}
	s, err := r.expect(dir)
	if err != nil {
		return agent.Session{}, nil, err
	}
	return s, slices.Clone(args), nil
}

// chooseCodexResume handles codex <pre> resume <rest> (resume at index at).
func chooseCodexResume(args []string, at int, dir string, r codexResolver) (agent.Session, []string, error) {
	rest := scanCodexArgs(args, at+1)
	if err := refusedOption(rest, codexResumeRefused); err != nil {
		return agent.Session{}, nil, err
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
	if lower := strings.ToLower(id); lower != id && agent.ValidID(lower) {
		id = lower // Codex's IDs are lower case; accept them in any
	}
	var s agent.Session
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
	case last && idAt >= 0 && agent.ValidID(id):
		return agent.Session{}, nil, errors.New("pass either resume <session-id> or resume --last, not both")
	case last && images:
		// In `resume -i a.png --last look`, --last ends -i's values; the
		// rewrite drops --last and puts the ID first, so look would become
		// another image.
		return agent.Session{}, nil, errors.New("pass the session ID instead of --last when attaching images")
	case last:
		l, lerr := r.latest(dir)
		if errors.Is(lerr, agent.ErrUnknownSession) {
			return agent.Session{}, nil, errors.New("no Codex session in this folder to resume")
		}
		if lerr != nil {
			return agent.Session{}, nil, lerr
		}
		if s, err = r.resume(l.ID); err != nil {
			return agent.Session{}, nil, err
		}
		tail = append([]string{l.ID}, tail...)
	case idAt < 0:
		return agent.Session{}, nil, errors.New("codex resume needs a session ID here (its picker can't be followed): pass resume <session-id> (codex's /status shows a session's ID) or resume --last")
	case !agent.ValidID(id):
		return agent.Session{}, nil, fmt.Errorf("codex resume %q: not a session ID (a UUID); resuming by name isn't supported (codex's /status shows a session's ID)", id)
	default:
		if s, err = r.resume(id); err != nil {
			return agent.Session{}, nil, err
		}
	}
	return s, append(slices.Clone(args[:at+1]), tail...), nil
}

// ResumeArgs are the arguments, after --, of the agent command that resumes
// session id (resume <id>): what entire stream <agent>:<id> runs.
func ResumeArgs(id string) []string { return []string{codexResumeCmd, id} }
