package agentguide

import (
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"mvdan.cc/sh/v3/syntax"
)

// ShellFiles is what ScanShell finds in a shell command.
type ShellFiles struct {
	// Writes are, best effort, the files the command would write or
	// delete: the targets of output redirections (>, >>, >|, &>, &>>, <>),
	// and of tee, sed -i, perl -i, cp, mv (both ends: the source goes),
	// install, rm, truncate, dd of=, ln, patch, git rm/mv/checkout --/
	// restore and an apply_patch call's patch, in pipelines and lists (;,
	// &&, ||), in subshells and blocks, and one level into sh -c or bash
	// -c. A relative path is from the command's folder: after a cd to a
	// literal folder it is joined to it; after any other cd it is left
	// out. Only literal words count: a path with a variable, a command
	// substitution, a glob or ~ is left out, as is anything the command
	// writes through a program it runs (a script, an editor, a generator).
	Writes []string
	// Named are the files an interpreter's inline script names (python,
	// node, ruby, perl... fed a heredoc, a here-string, or code after -c,
	// -e or --eval): its quoted strings that look like paths. Whether the
	// script writes them can't be told; they are only candidates.
	Named []string
}

// ScanShell reads a shell command for the files it writes (Writes) and
// those its inline scripts name (Named), each relative to the folder the
// command runs in, at most MaxEditPaths in all. A command over
// maxShellCommand bytes, or one it can't parse, gives none.
func ScanShell(command string) ShellFiles {
	if len(command) > maxShellCommand {
		return ShellFiles{}
	}
	s := shellScan{known: true, seen: map[string]bool{}}
	s.script(command, 0)
	return ShellFiles{Writes: s.out, Named: s.named}
}

// maxShellCommand bounds the command ScanShell reads, so the check stays
// within its time: an agent's command is rarely over a few KiB.
const maxShellCommand = 256 << 10

// maxShellDepth is how many sh -c levels ScanShell reads into.
const maxShellDepth = 1

// shellScan walks a parsed command, in order, with the folder its cd's
// lead to (relative to where it started; known false after a cd it can't
// follow).
type shellScan struct {
	dir   string
	known bool
	out   []string
	named []string
	seen  map[string]bool
	depth int
}

func (s *shellScan) script(src string, depth int) {
	f, err := syntax.NewParser(syntax.Variant(syntax.LangBash)).Parse(strings.NewReader(src), "")
	if err != nil {
		return
	}
	saved := s.depth
	s.depth = depth
	s.stmts(f.Stmts)
	s.depth = saved
}

func (s *shellScan) stmts(list []*syntax.Stmt) {
	for _, st := range list {
		s.stmt(st)
	}
}

func (s *shellScan) stmt(st *syntax.Stmt) {
	if st == nil {
		return
	}
	for _, r := range st.Redirs {
		s.redir(r)
	}
	switch c := st.Cmd.(type) {
	case *syntax.CallExpr:
		s.call(c)
		s.inlineScript(c, st.Redirs)
		s.applyPatch(c, st.Redirs)
	case *syntax.BinaryCmd:
		s.stmt(c.X)
		s.stmt(c.Y)
	case *syntax.Block:
		s.stmts(c.Stmts)
	case *syntax.Subshell:
		dir, known := s.dir, s.known
		s.stmts(c.Stmts)
		s.dir, s.known = dir, known // a subshell's cd stays in it
	case *syntax.FuncDecl, nil:
		// A function's body runs only if it is called: not read.
	default:
		// if, while, for, case...: their redirections and commands (not
		// those of functions declared in them); a cd in them may or may
		// not have run, so the folder is unknown after.
		dir, known := s.dir, s.known
		syntax.Walk(c, func(n syntax.Node) bool {
			switch n := n.(type) {
			case *syntax.FuncDecl:
				return false
			case *syntax.Redirect:
				s.redir(n)
			case *syntax.CallExpr:
				s.call(n)
			}
			return true
		})
		if s.dir != dir || s.known != known {
			s.dir, s.known = dir, false
		}
	}
}

// writeOps are the redirections that write their target.
var writeOps = []syntax.RedirOperator{syntax.RdrOut, syntax.AppOut, syntax.ClbOut, syntax.RdrAll, syntax.AppAll, syntax.RdrInOut}

func (s *shellScan) redir(r *syntax.Redirect) {
	if r == nil || !slices.Contains(writeOps, r.Op) || r.N != nil && r.N.Value != "1" && r.N.Value != "2" {
		return // another fd's redirection: >&3, 5>f (rare): left out
	}
	if p, ok := literal(r.Word); ok {
		s.add(p)
	}
}

// add records path p (as the command spells it) as written.
func (s *shellScan) add(p string) {
	if p = s.resolve(p); p != "" && !s.seen[p] && len(s.out)+len(s.named) < MaxEditPaths {
		s.seen[p] = true
		s.out = append(s.out, p)
	}
}

// addNamed records path p as named by an inline script.
func (s *shellScan) addNamed(p string) {
	if p = s.resolve(p); p != "" && !s.seen[p] && len(s.out)+len(s.named) < MaxEditPaths {
		s.seen[p] = true
		s.named = append(s.named, p)
	}
}

// resolve is p from where the command started: "" when it can't be told.
func (s *shellScan) resolve(p string) string {
	switch {
	case p == "" || p == "-" || strings.ContainsRune(p, 0):
		return ""
	case filepath.IsAbs(p) || path.IsAbs(p):
	case !s.known:
		return ""
	default:
		p = path.Join(s.dir, p)
	}
	return p
}

// literal is w's text when it is literal (plain, quoted, escaped); false
// when it holds an expansion, a glob or a leading ~.
func literal(w *syntax.Word) (string, bool) {
	if w == nil {
		return "", false
	}
	var b strings.Builder
	for i, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			v := p.Value
			if strings.ContainsAny(v, "*?[") || (i == 0 && strings.HasPrefix(v, "~")) {
				return "", false
			}
			b.WriteString(unescape(v))
		case *syntax.SglQuoted:
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, q := range p.Parts {
				l, ok := q.(*syntax.Lit)
				if !ok {
					return "", false
				}
				b.WriteString(strings.NewReplacer(`\"`, `"`, `\\`, `\`, `\$`, `$`, "\\`", "`").Replace(l.Value))
			}
		default:
			return "", false
		}
	}
	return b.String(), true
}

// unescape drops an unquoted word's backslashes (a\ b is "a b").
func unescape(v string) string {
	var b strings.Builder
	for i := 0; i < len(v); i++ {
		if v[i] == '\\' && i+1 < len(v) {
			i++
		}
		b.WriteByte(v[i])
	}
	return b.String()
}

// wrappers run the command after them, and their options that take a
// value (the next argument, when not attached).
var wrappers = map[string][]string{
	"sudo":    {"-u", "-g", "-C", "-D", "-h", "-p", "-r", "-t", "-U", chdirOpt, "--user", "--group"},
	"env":     {"-u", "-C", "-S", "--unset", chdirOpt, "--split-string"},
	"xargs":   {"-I", "-n", "-L", "-s", "-d", "-E", "-P", "-a"},
	"time":    {"-f", "-o"},
	"command": nil, "nohup": nil, "exec": nil, "builtin": nil,
}

func (s *shellScan) call(c *syntax.CallExpr) {
	var args []string
	for _, w := range c.Args {
		a, ok := literal(w)
		if !ok {
			a = "\x00" // not literal: never a path, still an argument
		}
		args = append(args, a)
	}
	// env -C DIR, env --chdir DIR, sudo -D DIR, sudo --chdir DIR: the
	// command runs in DIR, followed like a cd for this call only.
	dir, known, moved := s.dir, s.known, false
	defer func() {
		if moved {
			s.dir, s.known = dir, known
		}
	}()
	for len(args) > 0 {
		valued, ok := wrappers[path.Base(args[0])]
		if !ok {
			break
		}
		wrapper := path.Base(args[0])
		args = args[1:]
		for len(args) > 0 && (strings.HasPrefix(args[0], "-") || strings.Contains(args[0], "=")) {
			if args[0] == "--" {
				args = args[1:]
				break
			}
			if d, ok := chdirOf(wrapper, args); ok {
				s.cd([]string{d})
				moved = true
			}
			if slices.Contains(valued, args[0]) && len(args) > 1 {
				args = args[1:] // sudo -u bob: bob is -u's
			}
			args = args[1:] // an option, or env's VAR=x
		}
	}
	if len(args) == 0 {
		return
	}
	name, rest := path.Base(args[0]), args[1:]
	switch name {
	case "cd", "pushd":
		s.cd(rest)
	case "tee":
		for _, a := range positional(rest, nil) {
			s.add(a)
		}
	case "sed", "gsed":
		s.sed(rest)
	case "perl":
		s.perl(rest)
	case "cp", "install":
		s.copy(rest, false)
	case "mv":
		s.copy(rest, true)
	case "rm", "unlink", "shred":
		for _, a := range positional(rest, nil) {
			s.add(a)
		}
	case "truncate":
		for _, a := range positional(rest, []string{"-s", "--size", "-r", "--reference"}) {
			s.add(a)
		}
	case "dd":
		for _, a := range rest {
			if p, ok := strings.CutPrefix(a, "of="); ok {
				s.add(p)
			}
		}
	case "git":
		s.git(rest)
	case "ln":
		s.copy(rest, false) // the link's path, as cp's destination
	case "patch":
		s.patch(rest)
	case "sh", "bash", "zsh", "dash", "ksh":
		if s.depth >= maxShellDepth {
			return
		}
		for i, a := range rest {
			if strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && strings.Contains(a, "c") && i+1 < len(rest) {
				s.script(rest[i+1], s.depth+1)
				return
			}
		}
	}
}

// chdirOf is the folder args' first option makes wrapper run its command
// in (env -C/--chdir, sudo -D/--chdir), with or without "=".
func chdirOf(wrapper string, args []string) (string, bool) {
	opt := map[string][]string{"env": {"-C", chdirOpt}, "sudo": {"-D", chdirOpt}}[wrapper]
	a := args[0]
	for _, o := range opt {
		switch {
		case a == o && len(args) > 1:
			return args[1], true
		case strings.HasPrefix(o, "--") && strings.HasPrefix(a, o+"="):
			return strings.TrimPrefix(a, o+"="), true
		case !strings.HasPrefix(o, "--") && strings.HasPrefix(a, o) && len(a) > len(o):
			return a[len(o):], true // attached: env -Csub, sudo -Dsub
		}
	}
	return "", false
}

func (s *shellScan) cd(args []string) {
	p := positional(args, nil)
	if len(p) != 1 || p[0] == "\x00" || p[0] == "-" {
		s.known = false
		return
	}
	switch {
	case filepath.IsAbs(p[0]) || path.IsAbs(p[0]):
		s.dir = p[0]
	default:
		s.dir = path.Join(s.dir, p[0])
	}
}

// positional is args without options (and the values of those in
// valued) and without what follows a lone "--" being taken for one.
func positional(args, valued []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			out = append(out, args[i+1:]...)
			return out
		case slices.Contains(valued, a):
			i++
		case strings.HasPrefix(a, "-") && a != "-":
		default:
			out = append(out, a)
		}
	}
	return out
}

// sed writes its files only with -i (GNU -i[SUFFIX], --in-place[=SUFFIX];
// BSD -i SUFFIX, often -i ”): its files are what follows the script (the
// first positional argument, unless -e, --expression or -f gives it).
func (s *shellScan) sed(args []string) {
	inPlace, script := false, false
	var files []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			files = append(files, args[i+1:]...)
			i = len(args)
		case a == "-e" || a == "--expression" || a == "-f" || a == "--file":
			script = true
			i++
		case strings.HasPrefix(a, "--expression=") || strings.HasPrefix(a, "--file="):
			script = true
		case a == "-i" || strings.HasPrefix(a, "--in-place"):
			inPlace = true
			if a == "-i" && i+1 < len(args) && args[i+1] == "" {
				i++ // BSD's empty suffix
			}
		case strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && len(a) > 1:
			// combined short options: -i.bak, -Ei, -ni
			if k := strings.IndexByte(a, 'i'); k > 0 {
				inPlace = true
			}
			if strings.Contains(a[1:], "e") || strings.Contains(a[1:], "f") {
				if j := strings.IndexAny(a, "ef"); j == len(a)-1 && (strings.IndexByte(a, 'i') < 0 || strings.IndexByte(a, 'i') > j) {
					script = true
					i++
				}
			}
		case strings.HasPrefix(a, "-"):
		default:
			files = append(files, a)
		}
	}
	if !inPlace {
		return
	}
	if !script && len(files) > 0 {
		files = files[1:]
	}
	for _, f := range files {
		s.add(f)
	}
}

// perl writes its files only with -i (in a cluster of switches: -i,
// -pi, -i.bak, -pi.bak): they are its positional arguments, after the
// script file when no -e or -E gives the script. In a cluster, -i takes the
// rest as its suffix; -e and -E the rest (or the next argument) as the
// script; -M, -m, -I, -x, -d, -D, -l, -0 and -C the rest as their value (-M,
// -m and -I the next argument when nothing is attached), so -Mstrict isn't
// read as -i.
func (s *shellScan) perl(args []string) {
	inPlace, script := false, false
	var files []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			files = append(files, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(a, "-") || len(a) < 2 {
			files = append(files, a)
			continue
		}
	cluster:
		for k := 1; k < len(a); k++ {
			rest := a[k+1:]
			switch a[k] {
			case 'i':
				inPlace = true
				break cluster
			case 'e', 'E':
				script = true
				if rest == "" {
					i++
				}
				break cluster
			case 'M', 'm', 'I':
				if rest == "" {
					i++
				}
				break cluster
			case 'x', 'd', 'D', 'l', '0', 'C':
				break cluster
			}
		}
	}
	if !inPlace {
		return
	}
	if !script && len(files) > 0 {
		files = files[1:]
	}
	for _, f := range files {
		s.add(f)
	}
}

// git: git rm's paths (unless --cached keeps the files) and git mv's
// destination and sources, after git's own options (-C DIR is followed
// like a cd).
func (s *shellScan) git(args []string) {
	dir, known := s.dir, s.known
	defer func() { s.dir, s.known = dir, known }()
	for len(args) > 0 && strings.HasPrefix(args[0], "-") {
		switch a := args[0]; {
		case a == "-C" && len(args) > 1:
			s.cd(args[1:2])
			args = args[1:]
		case a == "-c" && len(args) > 1:
			args = args[1:]
		case strings.HasPrefix(a, "--git-dir") || strings.HasPrefix(a, "--work-tree"):
			s.known = false
			if !strings.Contains(a, "=") && len(args) > 1 {
				args = args[1:]
			}
		}
		args = args[1:]
	}
	if len(args) == 0 {
		return
	}
	switch args[0] {
	case "rm":
		if slices.Contains(args, "--cached") {
			return
		}
		for _, a := range positional(args[1:], []string{"--pathspec-from-file"}) {
			s.add(a)
		}
	case "mv":
		s.copy(args[1:], true)
	case "checkout":
		// Only what follows "--" is surely paths (else a branch's name).
		if i := slices.Index(args, "--"); i > 0 {
			for _, a := range args[i+1:] {
				s.add(a)
			}
		}
	case "restore":
		s.restore(args[1:])
	}
}

// patch is the file patch changes when the command names it (patch FILE
// [PATCHFILE]), or, with -o, only its output (FILE is then read); with the
// patch alone on its input, the files are in the patch, which isn't read.
func (s *shellScan) patch(args []string) {
	for i, a := range args {
		switch {
		case (a == "-o" || a == "--output") && i+1 < len(args):
			s.add(args[i+1])
			return
		case strings.HasPrefix(a, "--output="):
			s.add(strings.TrimPrefix(a, "--output="))
			return
		case strings.HasPrefix(a, "-o") && len(a) > 2:
			s.add(a[2:])
			return
		}
	}
	p := positional(args, []string{"-i", "--input", "-o", "--output", "-d", "--directory", "-D", "-r", "-B", "-F", "-V", "-z", "-Y", "-p"})
	if len(p) > 0 {
		s.add(p[0])
	}
}

// restore is git restore's paths when it changes the working tree: without
// --staged (-S), or with --worktree (-W) too.
func (s *shellScan) restore(args []string) {
	staged, worktree := false, false
	for _, a := range args {
		if a == "--" {
			break
		}
		switch {
		case a == "--staged" || a == "--worktree":
			staged, worktree = staged || a == "--staged", worktree || a == "--worktree"
		case strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--"):
			staged = staged || strings.ContainsRune(a, 'S')
			worktree = worktree || strings.ContainsRune(a, 'W')
		}
	}
	if staged && !worktree {
		return
	}
	for _, a := range positional(args, []string{"-s", "--source", "--pathspec-from-file"}) {
		s.add(a)
	}
}

// copy is cp's, install's and mv's destination (move: and its sources): the
// last positional argument, or, with -t DIR or several sources or a
// destination ending in /, each source's name in it.
func (s *shellScan) copy(args []string, move bool) {
	target := ""
	var p []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			p = append(p, args[i+1:]...)
			i = len(args)
		case a == "-t" || a == "--target-directory":
			if i+1 < len(args) {
				target = args[i+1]
			}
			i++
		case strings.HasPrefix(a, "--target-directory="):
			target = strings.TrimPrefix(a, "--target-directory=")
		case a == "-m" || a == "-o" || a == "-g" || a == "-S" || a == "--mode" || a == "--owner" || a == "--group" || a == "--suffix":
			i++ // install's and cp's valued options
		case strings.HasPrefix(a, "-") && a != "-":
		default:
			p = append(p, a)
		}
	}
	sources := p
	if target == "" {
		if len(p) < 2 {
			return
		}
		sources, target = p[:len(p)-1], p[len(p)-1]
		if len(sources) == 1 && !strings.HasSuffix(target, "/") {
			s.add(target) // a file; when it is a folder, the copy's path is missed
			s.add(path.Join(target, path.Base(sources[0])))
			if move {
				s.add(sources[0])
			}
			return
		}
	}
	if target == "\x00" {
		return
	}
	for _, src := range sources {
		if src == "\x00" {
			continue
		}
		s.add(path.Join(target, path.Base(src)))
		if move {
			s.add(src)
		}
	}
}

// writeShaped matches a call in an inline script that writes, moves or
// deletes a file: only a script with one names candidate files (whether it
// writes them can't be told; one that only reads is checked after it ran).
// It is matched against the script with its comments and prose strings
// taken out (prose), and only in call forms: shutil.copy, not d.copy().
// Python: open(…, "w"/"a"/"x"/"+"), .open("w") (pathlib), .write_text,
// .write_bytes, .unlink, shutil.copy*/move/rmtree, os.remove/rename/
// replace/unlink/truncate/rmdir; Node, Bun, Deno: writeFile(Sync),
// appendFile(Sync), createWriteStream, copyFile(Sync), renameSync,
// unlinkSync, rmSync, fs.rename/unlink/rm/cp, Deno.writeTextFile/
// writeFile/remove/rename, Bun.write; Ruby: File.write/binwrite/delete/
// rename/unlink, File.open(…, "w"/"a"), FileUtils, IO.write; Perl:
// open(… ">" …), unlink/rename with an argument; PHP: file_put_contents,
// fopen(…, "w"/"a"/"x"/"c"/"+"), copy(/unlink(/rename( as functions; R:
// writeLines, write.csv/table, saveRDS, file.remove; Lua: io.open(…,
// "w"/"a"), os.remove/rename.
var writeShaped = regexp.MustCompile(`\bopen\([^)]*,\s*(?:mode\s*=\s*)?['"][rbt]*[wax+]` +
	`|\.open\(\s*(?:mode\s*=\s*)?['"][rbt]*[wax+]` +
	`|\.write_(?:text|bytes)\(|\.unlink\(|\bshutil\.(?:copy\w*|move|rmtree)\(|\bos\.(?:remove|rename|replace|unlink|truncate|rmdir|removedirs)\(` +
	`|\b(?:writeFileSync|writeFile|appendFileSync|appendFile|createWriteStream|copyFileSync|copyFile|renameSync|unlinkSync|rmSync|cpSync)\s*\(|\bfs\.(?:promises\.)?(?:rename|unlink|rm|cp)\(` +
	`|\bDeno\.(?:writeTextFile|writeFile|remove|rename)(?:Sync)?\(|\bBun\.write\(` +
	`|\bFile\.(?:write|binwrite|delete|rename|unlink)\b|\bFile\.open\([^)]*['"][wa]|\bFileUtils\.\w|\bIO\.(?:write|binwrite)\b` +
	`|\bopen\s*\(?[^;]*['"]\s*\+?>|(?:^|[;{(\s])(?:unlink|rename)\s*\(?\s*['"$]` +
	`|\bfile_put_contents\(|\bfopen\([^)]*,\s*['"][rbt]*[waxc+]|(?:^|[^.>\w$])(?:copy|unlink|rename)\(` +
	`|\b(?:writeLines|saveRDS)\(|\bwrite\.(?:csv|table)\(|\bfile\.remove\(|\bio\.open\([^)]*,\s*['"][wa]`)

// Comments and strings as each interpreter family writes them, matched
// from left to right (so quotes pair as the script's do): writeShaped looks
// past the comments and the strings that read as prose (codeOf).
const (
	quotedStrings = `"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'`
	backtickText  = "|`(?:[^`\\\\]|\\\\.)*`" // JavaScript's template literals
	hashComment   = `|(?:^|\s)#[^\n]*`
	slashComment  = `|(?:^|\s)//[^\n]*`
)

// php is PHP's interpreter, and its family in proseOf.
const php = "php"

var proseOf = map[string]*regexp.Regexp{
	// Node, Bun, Deno: // comments (# isn't one), backtick strings.
	"js": regexp.MustCompile(`(?m)` + quotedStrings + backtickText + slashComment),
	// PHP: // and # comments.
	php: regexp.MustCompile(`(?m)` + quotedStrings + slashComment + hashComment),
	// Python, Ruby, Perl, R, awk, jq: # comments (// is Python's floor
	// division).
	"hash": regexp.MustCompile(`(?m)` + quotedStrings + hashComment),
	// Others (Lua's and AppleScript's -- comments): strings only.
	"": regexp.MustCompile(quotedStrings),
}

// family is an interpreter's family in proseOf.
func family(interpreter string) string {
	switch interpreter {
	case "node", "bun", "deno":
		return "js"
	case php:
		return php
	case "lua", "osascript":
		return ""
	}
	return "hash"
}

// perlMode starts a Perl two-argument open's mode string: "> out.txt" is a
// write, not prose.
var perlMode = regexp.MustCompile(`^["']\s*(?:\+?[<>]|>>|\|)`)

// codeOf is a script, as interpreter reads it, without its comments and
// the strings that read as prose (with a space in them, unless they start
// with an open mode).
func codeOf(interpreter, script string) string {
	return proseOf[family(interpreter)].ReplaceAllStringFunc(script, func(m string) string {
		t := strings.TrimSpace(m)
		switch {
		case strings.HasPrefix(t, "#") || strings.HasPrefix(t, "//"):
			return " "
		case perlMode.MatchString(m):
			return m
		case strings.Contains(m, " "):
			return " "
		}
		return m
	})
}

// firstWriteArg is the first argument of a write-shaped call when it is a
// quoted string: a file's name even without a folder or an extension
// (Gemfile, Makefile, Dockerfile).
var firstWriteArg = regexp.MustCompile(`(?:(?:^|[^.\w])open|\bFile\.(?:write|binwrite|open)|IO\.write|Path|file_put_contents|fopen|writeFileSync|writeFile|appendFileSync|appendFile|createWriteStream|writeTextFile|Bun\.write)\(\s*['"]([^'"\n]{1,255})['"]`)

// interpreters run inline code: each with the options whose value is the
// code (none: the code comes only on standard input, a heredoc or <<<).
var interpreters = map[string][]string{
	"python": {"-c"}, "python3": {"-c"}, "python2": {"-c"}, "pypy3": {"-c"},
	"node": {"-e", "--eval", "-p", "--print"}, "bun": {"-e", "--eval", "-p", "--print"},
	"deno": {"eval"}, "ruby": {"-e"}, "perl": {"-e", "-E"}, php: {"-r"},
	"Rscript": {"-e"}, "R": {"-e"}, "lua": {"-e"}, "osascript": {"-e"}, "awk": nil, "jq": nil,
}

// maxScriptNames bounds the files one inline script names.
const maxScriptNames = 50

// pathLike is a quoted string in a script that may be a file's path: no
// spaces at its ends, no URL, a folder or an extension in it.
var pathLike = regexp.MustCompile(`^[^\s'"` + "`" + `:*?<>|]{1,255}$`)

// scriptString is a quoted string in a script: "…", '…' or `…`, on one
// line.
var scriptString = regexp.MustCompile(`"([^"\\\n]{1,255})"|'([^'\\\n]{1,255})'|` + "`([^`\\n]{1,255})`")

// inlineScript records the files c's inline script names, when c runs an
// interpreter on code given inline: a heredoc or here-string in redirs,
// or the value of its code option.
func (s *shellScan) inlineScript(c *syntax.CallExpr, redirs []*syntax.Redirect) {
	if len(c.Args) == 0 {
		return
	}
	name, ok := literal(c.Args[0])
	if !ok {
		return
	}
	codeOpts, ok := interpreters[path.Base(name)]
	if !ok {
		return
	}
	var scripts []string
	for _, r := range redirs {
		switch r.Op { //nolint:exhaustive // only the redirections that feed code
		case syntax.Hdoc, syntax.DashHdoc:
			scripts = append(scripts, words(r.Hdoc))
		case syntax.WordHdoc:
			scripts = append(scripts, words(r.Word))
		}
	}
	for i := 1; i+1 < len(c.Args); i++ {
		if a, ok := literal(c.Args[i]); ok && slices.Contains(codeOpts, a) {
			scripts = append(scripts, words(c.Args[i+1]))
		}
	}
	if !slices.ContainsFunc(scripts, func(c string) bool { return writeShaped.MatchString(codeOf(path.Base(name), c)) }) {
		return // a script that only reads: checked after it ran, not paused before
	}
	n := 0
	for _, text := range scripts {
		for _, m := range firstWriteArg.FindAllStringSubmatch(text, maxScriptNames) {
			if v := m[1]; pathLike.MatchString(v) && n < maxScriptNames {
				s.addNamed(v)
				n++
			}
		}
	}
	for _, text := range scripts {
		for _, m := range scriptString.FindAllStringSubmatch(text, -1) {
			v := m[1] + m[2] + m[3]
			if mode := perlMode.FindString(`"` + v); mode != "" {
				v = strings.TrimSpace(v[len(mode)-1:]) // "> out.txt": out.txt
			}
			if n >= maxScriptNames {
				return
			}
			if !pathLike.MatchString(v) || !strings.ContainsAny(v, "/.") || strings.HasPrefix(v, ".") && len(v) < 3 {
				continue
			}
			if ext := path.Ext(v); !strings.Contains(v, "/") && (len(ext) < 2 || len(ext) > 9 || !strings.ContainsFunc(ext, unicode.IsLetter)) {
				continue // not a file's name: "v1.0", "utf-8"
			}
			s.addNamed(v)
			n++
		}
	}
}

// applyPatch records the files a call of Codex's apply_patch changes:
// those its patch names (PatchPaths), from a heredoc, a here-string or its
// argument, relative to the folder the command's cd's lead to (cd DIR &&
// apply_patch <<'EOF' … EOF, as Codex runs it through its shell).
func (s *shellScan) applyPatch(c *syntax.CallExpr, redirs []*syntax.Redirect) {
	if len(c.Args) == 0 {
		return
	}
	if name, ok := literal(c.Args[0]); !ok || (path.Base(name) != "apply_patch" && path.Base(name) != "applypatch") {
		return
	}
	var patches []string
	for _, r := range redirs {
		switch r.Op { //nolint:exhaustive // only the redirections that feed it
		case syntax.Hdoc, syntax.DashHdoc:
			patches = append(patches, words(r.Hdoc))
		case syntax.WordHdoc:
			patches = append(patches, words(r.Word))
		}
	}
	for _, w := range c.Args[1:] {
		patches = append(patches, words(w))
	}
	for _, p := range patches {
		for _, f := range PatchPaths(p) {
			s.add(f)
		}
	}
}

// words is w's text as written, its expansions left out: an inline
// script's code.
func words(w *syntax.Word) string {
	if w == nil {
		return ""
	}
	var b strings.Builder
	syntax.Walk(w, func(n syntax.Node) bool {
		switch n := n.(type) {
		case *syntax.Lit:
			b.WriteString(n.Value)
		case *syntax.SglQuoted:
			b.WriteString(n.Value)
			return false
		}
		return true
	})
	return b.String()
}

// chdirOpt is env's and sudo's long option for the folder to run in.
const chdirOpt = "--chdir"
