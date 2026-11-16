package sessionsource

import (
	"strings"
	"testing"
)

// Claude on Windows names the files it edits in Windows form: a drive
// letter, backslashes or slashes, the drive and folders in any case. They
// are placed under the root and sent slash-separated, a nested checkout is
// re-rooted, and a path elsewhere, on another drive or share, or not
// absolute nor relative to the working folder counts nothing.
func TestWindowsEditPaths(t *testing.T) {
	t.Parallel()
	const root = `C:\Users\me\repo`
	n := claudeEdits("", "")
	n.Root, n.RootResolved, n.WorkDir = root, root, root+`\sub`
	n.Rebase = func(rel string) (string, bool) {
		if rest, ok := strings.CutPrefix(rel, ".claude/worktrees/w1/"); ok {
			return rest, true
		}
		return rel, true
	}
	e := newEdits(n)
	for _, c := range []struct {
		in, want string
		ok       bool
	}{
		{root + `\src\w.go`, "src/w.go", true},
		{`C:/Users/me/repo/src/b.go`, "src/b.go", true},
		{`c:\users\ME\Repo\Src\C.go`, "Src/C.go", true}, // the name as written
		{root + `\sub\..\d.go`, "d.go", true},
		{`sub2\e.go`, "sub/sub2/e.go", true},
		{`..\f.go`, "f.go", true},
		{root + `\.claude\worktrees\w1\k.go`, "k.go", true},
		{`\Users\me\repo\g.go`, "", false}, // on the current drive
		{`C:h.go`, "", false},              // in C:'s current folder
		{`D:\Users\me\repo\i.go`, "", false},
		{`\\server\share\repo\j.go`, "", false},
		{`C:\Users\me\elsewhere\l.go`, "", false},
		{root, "", false},
		{root + `\..\..\m.go`, "", false},
	} {
		got, ok := e.editPath(c.in)
		if got != c.want || ok != c.ok {
			t.Errorf("editPath(%q) = %q, %v; want %q, %v", c.in, got, ok, c.want, c.ok)
		}
	}
}
