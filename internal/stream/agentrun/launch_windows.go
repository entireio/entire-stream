package agentrun

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// prepareAgent makes cmd run a batch file agent (pi.cmd, cursor-agent.cmd)
// through cmd.exe with each argument passed unchanged, or fails when one
// can't be (batchCommandLine). Go would otherwise leave its command line to
// cmd.exe's parsing, which splits, expands and runs parts of arguments.
func prepareAgent(cmd *exec.Cmd) error {
	if !batchFile(cmd.Path) {
		return nil
	}
	line, err := batchCommandLine(cmd.Path, cmd.Args[1:])
	if err != nil {
		return err
	}
	root := os.Getenv("SystemRoot")
	if root == "" {
		root = `C:\Windows`
	}
	cmd.Path = filepath.Join(root, "System32", "cmd.exe")
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: line}
	return nil
}

// batchFile reports whether bin is a batch file, which Windows runs through
// cmd.exe: npm installs pi as pi.cmd and Cursor installs cursor-agent.cmd.
func batchFile(bin string) bool {
	ext := strings.ToLower(filepath.Ext(bin))
	return ext == ".cmd" || ext == ".bat"
}

// batchCommandLine is the cmd.exe command line (after the program, cmd.exe)
// that runs batch file bin with args, each reaching the program it wraps
// unchanged: every argument quoted, so cmd.exe reads none of & | < > ( ) ^
// as its own, each % written as %%cd:~,% (cmd.exe expands %cd:~,% to
// nothing, so the % before it stays, where a bare one would start a
// variable), and its trailing backslashes doubled, so the program's
// argument parsing doesn't read the closing quote as an escaped one. Like
// Rust's std::process, it runs cmd.exe explicitly, without AutoRun
// commands (/d), with delayed expansion off (/v:off) and taking the line
// after /c as it is (/s). What can't be passed safely is an error, before
// anything runs (batchRefused).
func batchCommandLine(bin string, args []string) (string, error) {
	var b strings.Builder
	b.WriteString(`cmd.exe /d /e:on /v:off /s /c "`)
	for i, a := range append([]string{bin}, args...) {
		if j, why := batchRefused(a); why != "" {
			what := "argument " + strconv.Itoa(i)
			if i == 0 {
				what = "path"
			}
			return "", fmt.Errorf("%s is a batch file, which Windows runs through cmd.exe, and its %s has %q: %s; leave it out of the arguments (type the prompt in the agent instead)", filepath.Base(bin), what, a[j:j+1], why)
		}
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteByte('"')
		b.WriteString(strings.ReplaceAll(a, "%", "%%cd:~,%"))
		// Backslashes before the closing quote escape it in the wrapped
		// program's parsing (CommandLineToArgvW and Node's): double them.
		b.WriteString(a[len(strings.TrimRight(a, `\`)):])
		b.WriteByte('"')
	}
	b.WriteByte('"')
	return b.String(), nil
}

// batchRefused is the index of the first character of a that cmd.exe would
// change even quoted, and why, or "" when there is none: " ends the quotes;
// a line break (or another control character) ends the command; and ! is
// expanded as a variable by a launcher that enables delayed expansion itself
// (cursor-agent.cmd), in its own path and in %*, which no quoting on this
// command line prevents.
func batchRefused(a string) (int, string) {
	for j, r := range a {
		switch {
		case r == '"':
			return j, "a double quote ends cmd.exe's quoting, and the rest would run as a command"
		case r == '!':
			return j, "a launcher that enables delayed expansion (cursor-agent.cmd does) rewrites it as a variable, and no quoting prevents that"
		case (r < ' ' && r != '\t') || r == 0x7f:
			return j, "cmd.exe ends the command at a line break or control character"
		}
	}
	return 0, ""
}
