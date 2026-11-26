package agentguide

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// Files the shell tests share.
const (
	devNull = "/dev/null"
	outTxt  = "out.txt"
)

// The files a shell command writes or deletes, as its words name them; what
// can't be told (variables, globs, an unknown cd, a parse failure) is left
// out, and reads name nothing.
func TestShellWrites(t *testing.T) {
	t.Parallel()
	for cmd, want := range map[string][]string{
		// The live finding: a heredoc written with cat.
		"set -e; cat > src/app/api/items/route.ts <<'EOF'\nexport const x = 1;\nEOF": {"src/app/api/items/route.ts"},
		"echo hi >> a.go":                          {fileA},
		"echo hi >| a.go; echo 2 &> b.go":          {fileA, fileB},
		"printf x 2>/dev/null > out.txt":           {devNull, outTxt},
		"go test ./... 2>&1 | tee -a log.txt":      {"log.txt"},
		"echo x | tee a.go b.go > /dev/null":       {devNull, fileA, fileB},
		"sed -i 's/a/b/' a.go b.go":                {fileA, fileB},
		"sed -i '' -e 's/a/b/' a.go":               {fileA},
		"sed -i.bak -e s/a/b/ -e s/c/d/ a.go":      {fileA},
		"sed --in-place=.orig 's/a/b/' a.go":       {fileA},
		"sed -E -i 's/a/b/' a.go":                  {fileA},
		"sed 's/a/b/' a.go > b.go":                 {fileB},
		"perl -pi -e 's/a/b/' a.go":                {fileA},
		"perl -i.bak -pe 's/a/b/' a.go":            {fileA},
		"cp a.go b.go":                             {fileB, "b.go/a.go"},
		"cp -r a.go b.go dir/":                     {"dir/a.go", "dir/b.go"},
		"mv old.go new.go":                         {"new.go", "new.go/old.go", oldGo},
		"cp -t dir a.go":                           {"dir/a.go"},
		"install -m 644 a.go /usr/local/b.go":      {"/usr/local/b.go", "/usr/local/b.go/a.go"},
		"rm -f a.go 'b c.go'":                      {fileA, "b c.go"},
		"rm -rf -- -weird.go":                      {"-weird.go"},
		"truncate -s 0 a.go":                       {fileA},
		"dd if=/dev/zero of=a.go bs=1 count=0":     {fileA},
		`echo x > "my file.go"`:                    {"my file.go"},
		`echo x > my\ file.go`:                     {"my file.go"},
		"cd src && echo x > a.go":                  {bobsFile},
		"cd /abs/repo && rm a.go":                  {"/abs/repo/a.go"},
		"cd src; cd ../lib; echo x > a.go":         {"lib/a.go"},
		"cd $DIR && echo x > a.go; echo y > /abs":  {"/abs"},
		"(cd sub && echo x > a.go); echo y > b.go": {subA, fileB},
		"sh -c 'echo x > a.go'":                    {fileA},
		"bash -lc \"sed -i s/a/b/ b.go\"":          {fileB},
		"bash -c \"bash -c 'echo x > deep.go'\"":   nil, // one level only
		"sudo tee /etc/hosts < x":                  {"/etc/hosts"},
		"if true; then echo x > a.go; fi":          {fileA},
		"for f in a b; do echo x > $f.go; done":    nil,
		"echo x > $OUT":                            nil,
		"echo x > ~/a.go":                          nil,
		"echo x > *.go":                            nil,
		"echo x > \"$(pwd)/a.go\"":                 nil,
		"cat a.go":                                 nil,
		"grep -rn foo src | head":                  nil,
		"git diff > /dev/null 2>&1":                {devNull},
		"touch a.go":                               nil,
		// Third review: perl's -M/-I values aren't -i; function bodies run only if called;
		// a cd in a conditional leaves the folder unknown; sudo's -u value; git rm and mv.
		"perl -Mstrict -ne 'print' data.txt":             nil,
		"perl -Mwarnings -e 'print 1' input.txt":         nil,
		"perl -I lib -i -pe 's/a/b/' x.go":               {"x.go"},
		"f() { rm important.go; }; echo ok":              nil,
		"if true; then cd sub; fi; echo hi > out.txt":    nil,
		"if true; then cd sub; fi; echo hi > /abs/o.txt": {"/abs/o.txt"},
		"for d in a; do echo x > in-loop.go; done":       {"in-loop.go"},
		"sudo -u bob rm x.go":                            {"x.go"},
		"git rm -r --quiet old.go":                       {oldGo},
		"git rm --cached kept.go":                        nil,
		"git mv old.go new.go":                           {"new.go", "new.go/old.go", oldGo},
		"git -C sub rm y.go":                             {"sub/y.go"},
		// Fourth review: apply_patch through the shell, and what restores or links files.
		"cd src && apply_patch <<'EOF'\n*** Begin Patch\n*** Update File: a.go\n@@\n-x\n+y\n*** End Patch\nEOF": {bobsFile},
		"bash -lc \"apply_patch <<EOF\n*** Begin Patch\n*** Add File: n.go\n+x\n*** End Patch\nEOF\"":           {"n.go"},
		"git checkout -- a.go b.go":            {fileA, fileB},
		"git checkout main -- a.go":            {fileA},
		"git checkout feature":                 nil,
		"git restore a.go":                     {fileA},
		"git restore --source=HEAD~1 -- a.go":  {fileA},
		"git restore --staged a.go":            nil,
		"git restore -SW a.go":                 {fileA},
		"ln -sf ../shared/a.go b.go":           {fileB, "b.go/a.go"},
		"patch a.go fix.diff":                  {fileA},
		"patch -p1 -o out.txt a.go < fix.diff": {outTxt},
		"patch -o out.go src/a.go fix.diff":    {"out.go"},
		"patch -oout.go src/a.go fix.diff":     {"out.go"},
		"patch -p1 < fix.diff":                 nil,
		"env -C sub rm a.go":                   {subA},
		"env --chdir=sub VAR=1 rm a.go":        {subA},
		"sudo -D /abs/repo rm a.go":            {"/abs/repo/a.go"},
		"sudo --chdir sub tee b.go < x":        {"sub/b.go"},
		"env -Csub rm a.go":                    {subA},
		"sudo -Dsub rm a.go":                   {subA},
		"env -C sub rm a.go; rm c.go":          {subA, "c.go"},
		"env -C \"$D\" rm a.go":                nil,
		"echo 'unterminated":                   nil,
		"":                                     nil,
	} {
		if got := ScanShell(cmd).Writes; !slices.Equal(got, want) {
			t.Errorf("ScanShell(%q).Writes = %q, want %q", cmd, got, want)
		}
	}
}

// Large commands stay cheap: over maxShellCommand bytes none is named, and
// under it the paths are deduplicated in linear time and capped at
// MaxEditPaths.
func TestShellWritesIsBounded(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	for i := 0; b.Len() < 4<<20; i++ {
		fmt.Fprintf(&b, "echo x > f%d\n", i)
	}
	start := time.Now()
	if got := ScanShell(b.String()).Writes; got != nil {
		t.Errorf("a 4 MiB command named %d files", len(got))
	}
	big := b.String()[:maxShellCommand-100]
	big = big[:strings.LastIndexByte(big, '\n')+1]
	if got := ScanShell(big).Writes; len(got) != MaxEditPaths {
		t.Errorf("named %d files, want the first %d", len(got), MaxEditPaths)
	}
	in, err := json.Marshal(map[string]any{"cwd": t.TempDir(), "paths": strings.Split(strings.Repeat("a.go\n", 400000), "\n")})
	if err != nil {
		t.Fatal(err)
	}
	if e, err := ParseEdit(in); err != nil || len(e.Paths) != 1 {
		t.Errorf("ParseEdit of 2 MiB of paths: %d, %v", len(e.Paths), err)
	}
	// Generous for a shared CI runner under -race (about 0.5 s locally, 4.4 s
	// seen in CI); a quadratic pass over these 400,000 paths takes minutes.
	if d := time.Since(start); d > 30*time.Second {
		t.Errorf("took %v", d)
	}
	t.Logf("took %v", time.Since(start))
}

// An interpreter's inline script (a heredoc, a here-string, -c/-e code)
// names candidate files: its quoted strings that look like paths, from the
// command's folder. Reads by plain commands name none.
func TestScanShellInlineScripts(t *testing.T) {
	t.Parallel()
	for cmd, want := range map[string][]string{
		// The live finding.
		"python3 - <<'EOF'\np='src/app/api/items/route.ts'\ns=open(p).read()\nopen(p,'w').write(s)\nEOF": {"src/app/api/items/route.ts"},
		`python3 -c "open('out/data.json','w').write('{}')"`:                                             {"out/data.json"},
		`node -e "require('fs').writeFileSync('lib/x.js', 'y')"`:                                         {"lib/x.js"},
		"cd src && ruby -e 'File.write(\"a.rb\", 1)'":                                                    {"src/a.rb"},
		"python3 <<< \"open('notes.txt','a').write('x')\"":                                               {"notes.txt"},
		"node <<'EOF'\nconst u = 'https://example.com/a.js'; const m = 'utf-8'\nEOF":                     nil,
		// Scripts that only read: no candidates (checked after they ran).
		`python3 -c "import json; print(json.load(open('package.json'))['name'])"`:                nil,
		`node -e "console.log(require('./package.json').version)"`:                                nil,
		`ruby -e 'puts File.read("Gemfile.lock").lines.count'`:                                    nil,
		"python3 - <<'EOF'\nimport yaml\nprint(yaml.safe_load(open('config/app.yml'))['v'])\nEOF": nil,
		"python3 - <<'EOF'\nopen('out.txt','w').write('v1.0')\nEOF":                               {outTxt},
		`perl -e 'open(my $f, ">", "log/x.log"); print $f 1'`:                                     {"log/x.log"},
		`php -r 'file_put_contents("cache/a.php", "x");'`:                                         {"cache/a.php"},
		`python3 -c "import os; os.remove('tmp/old.txt')"`:                                        {"tmp/old.txt"},
		// Round 5: no call form, no write (d.copy(), prose, comments); pathlib's
		// open("w"); a file's name without folder or extension as a write's
		// first argument.
		`python3 -c 'd = cfg.copy(); print(open("package.json").read())'`:                    nil,
		`python3 -c 'print("rename the file"); print(open("package.json").read())'`:          nil,
		"python3 - <<'EOF'\n# os.remove('x') later\nprint(open('package.json').read())\nEOF": nil,
		`php -r '$a->copy(); echo file_get_contents("x.json");'`:                             nil,
		`python3 -c 'import pathlib; pathlib.Path("out.json").open("w").write("{}")'`:        {"out.json"},
		`python3 -c 'import pathlib; pathlib.Path("log.txt").open(mode="a").write("x")'`:     {"log.txt"},
		`ruby -e 'File.write("Gemfile", "x")'`:                                               {"Gemfile"},
		`python3 -c "open('Makefile','w').write('x')"`:                                       {"Makefile"},
		`ruby -e 'puts "Gemfile"; File.write("out.txt", 1)'`:                                 {outTxt},
		// Final check: // is Python's floor division, not a comment; a JS
		// template literal's apostrophe; a Perl 2-arg open's spaced mode.
		`python3 -c 'n = 7 // 2; open("o.txt", "w").write(str(n))'`:                                               {"o.txt"},
		"node <<'EOF'\nconst fs = require(\"fs\")\nconsole.log(`it's ${1}`); fs.writeFileSync('a.txt', 'y')\nEOF": {"a.txt"},
		`perl -e 'open(FH, "> out2.txt"); print FH 1'`:                                                            {"out2.txt"},
		"php <<'EOF'\n<?php\n# file_put_contents('note.txt', 'x');\necho file_get_contents('data.json');\nEOF":    nil,
		"php <<'EOF'\n<?php\n# a comment\nfile_put_contents('real.txt', 'x');\nEOF":                               {"real.txt"},
		`node -e "// fs.writeFileSync('x.txt')
console.log(require('./package.json').version)"`: nil,
		`perl -e 'unlink "old.log"'`:               {"old.log"},
		`php -r 'copy("a.json", "b.json");'`:       {"a.json", "b.json"},
		"python3 script.py":                        nil,
		"cat src/app/api/items/route.ts":           nil,
		"grep -n route src/app/api/items/route.ts": nil,
	} {
		f := ScanShell(cmd)
		if !slices.Equal(f.Named, want) || len(f.Writes) != 0 {
			t.Errorf("ScanShell(%q) = writes %q named %q, want named %q", cmd, f.Writes, f.Named, want)
		}
	}
}

// subA is a.go in the folder sub.
const subA = "sub/a.go"
