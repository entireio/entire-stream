package streamcmd

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
)

// batchFile reports whether bin is a batch file, which Windows runs through
// cmd.exe: npm installs pi as pi.cmd and Cursor installs cursor-agent.cmd.
func batchFile(bin string) bool {
	ext := strings.ToLower(filepath.Ext(bin))
	return ext == ".cmd" || ext == ".bat"
}

// batchUnsafe lists what cmd.exe changes in an argument even inside double
// quotes, where it leaves & | < > ( ) and ^ alone: " ends the quotes, %
// expands a variable, ! does too in a launcher that enables delayed
// expansion (cursor-agent.cmd), and a line break ends the command.
const batchUnsafe = `"%!`

// batchCommandLine is the cmd.exe command line (after the program, cmd.exe)
// that runs batch file bin with args, each reaching the program it wraps
// unchanged: every argument quoted, so cmd.exe reads none of & | < > ( ) ^
// as its own, and its trailing backslashes doubled, so the program's
// argument parsing doesn't read the closing quote as an escaped one. Like
// Rust's std::process, it runs cmd.exe explicitly, without AutoRun
// commands (/d), with delayed expansion off (/v:off) and taking the line
// after /c as it is (/s). An argument (or bin) with a character of
// batchUnsafe or a control character can't be passed safely, and is an
// error: cmd.exe would rewrite it, or run part of it as a command.
func batchCommandLine(bin string, args []string) (string, error) {
	var b strings.Builder
	b.WriteString(`cmd.exe /d /e:on /v:off /s /c "`)
	for i, a := range append([]string{bin}, args...) {
		if j := strings.IndexFunc(a, func(r rune) bool { return strings.ContainsRune(batchUnsafe, r) || (r < ' ' && r != '\t') || r == 0x7f }); j >= 0 {
			what := "argument " + strconv.Itoa(i)
			if i == 0 {
				what = "path"
			}
			return "", fmt.Errorf("%s is a batch file, which Windows runs through cmd.exe, and its %s has %q, which cmd.exe would rewrite or run as a command: leave %s and line breaks out of the arguments (type the prompt in the agent instead)", filepath.Base(bin), what, a[j:j+1], strings.Join(strings.Split(batchUnsafe, ""), " "))
		}
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteByte('"')
		b.WriteString(a)
		// Backslashes before the closing quote escape it in the wrapped
		// program's parsing (CommandLineToArgvW and Node's): double them.
		b.WriteString(a[len(strings.TrimRight(a, `\`)):])
		b.WriteByte('"')
	}
	b.WriteByte('"')
	return b.String(), nil
}
