package agentguide

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// maxInstructionBytes bounds an instruction file init-agents reads and
// writes: it never writes a file it couldn't read back.
const maxInstructionBytes = 4 << 20

// Change is one file init-agents changed: its path relative to the
// repository's root and what happened to it.
type Change struct {
	Path string
	What string // "created", "updated", "removed the block from" or "deleted"
	// Note is what the user should know of the change, or "".
	Note string
}

// Options are what the caller knows about the checkout that the files
// don't say.
type Options struct {
	// GitLinks are the instruction files git records as symbolic links
	// (index mode 120000). With core.symlinks=false (Git for Windows'
	// default) git checks such a link out as a regular file holding the
	// link's target, so the file on disk doesn't say it is a link.
	GitLinks map[string]bool
	// Pi is set when the user asked for the Pi extension too
	// (init-agents --pi): Install also writes PiExtensionFile. Remove
	// deletes init-agents' PiExtensionFile either way.
	Pi bool
	// Claude, Codex and OpenCode are set when the user asked for the
	// per-edit check in that agent too (init-agents --claude, --codex,
	// --opencode): Install adds check-edit's hook to ClaudeSettingsFile or
	// CodexHooksFile, or writes OpenCodePluginFile. Remove takes all of them
	// out either way.
	Claude, Codex, OpenCode bool
	// CodexRoot is the folder whose CodexHooksFile Codex reads when it
	// isn't the repository's own: in a linked git worktree, the primary
	// checkout (or a .bare layout's root), the caller having resolved it
	// from git's metadata. Install with Codex adds check-edit's hook there
	// too, Remove takes it out of there too, each with that folder's own
	// HookRecordFile; "" when Codex reads the repository's own file.
	CodexRoot string
	// KeepCodex is set on Remove when another checkout (a linked worktree
	// reading this one's file) still wants check-edit's hook in
	// CodexHooksFile: Remove leaves that file, and its record entry, as
	// they are.
	KeepCodex bool
	// Guard, when set, is asked about every file the run writes or
	// deletes (its absolute path: the guide, the instruction files, the
	// hook, plugin and extension files, the record), all of them before
	// any is written or any folder made, and each again right before its
	// write, on install and on remove: an error refuses the run (the
	// caller's one check that no file is the user's own settings for
	// every project).
	Guard func(file string) error
}

// target is one instruction file.
type target struct {
	name   string // AGENTS.md or CLAUDE.md
	data   string // its content now ("" when missing)
	exists bool
	mode   fs.FileMode
	// alias names the instruction file this one is under another name (a
	// link to it, a hard link of it, or a CLAUDE.md importing AGENTS.md):
	// only that one carries the block.
	alias string
	// imports is set on a CLAUDE.md that imports AGENTS.md: it carries no
	// block (one it has is taken out), but is written.
	imports bool
	// inPlace is set when the file is a hard link of the other instruction
	// file: an atomic rename would break the link, so it is rewritten in
	// place.
	inPlace bool
}

// Install writes the guide to GuideFile and the managed block to the
// repository's AGENTS.md and CLAUDE.md (creating them when missing), in the
// repository whose root is repo. It changes nothing outside its own block
// and file, and nothing at all when they are already current. Every file is
// checked before any is written, so a refusal leaves the repository as it
// was.
func Install(repo string, opts Options) ([]Change, error) {
	return apply(repo, opts, true)
}

// Remove takes the managed block out of AGENTS.md and CLAUDE.md, giving
// back what Install changed (deleting a file Install created), and deletes
// GuideFile and init-agents' own PiExtensionFile (with its folders, when
// that leaves them empty), with or without opts.Pi: after Remove nothing of
// init-agents' runs in any agent. A file there that isn't init-agents' is
// left alone.
func Remove(repo string, opts Options) ([]Change, error) {
	return apply(repo, opts, false)
}

// holdsHook reports whether the file at p (relative to root), read through
// any link (bounded: maxInstructionBytes), holds check-edit's command.
func holdsHook(root *os.Root, p string) bool {
	f, err := os.Open(filepath.Join(root.Name(), filepath.FromSlash(p)))
	if err != nil {
		return false
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxInstructionBytes))
	return err == nil && bytes.Contains(data, []byte(checkEditPrefix))
}

// LeftHook is Change.What for a hook file Remove left as it is (a link, a
// hard-linked file, one it can't read): any hook of init-agents' in it
// stays, and so does its record entry.
const LeftHook = "left the hook (if any) in"

// deleted is Change.What for a file init-agents deleted.
const deleted = "deleted"

// made is Change.What for a file init-agents wrote: "updated" when it
// existed, else "created".
func made(existed bool) string {
	if existed {
		return "updated"
	}
	return "created"
}

type fileWrite struct {
	t    *target
	data string
	del  bool
}

func apply(repo string, opts Options, install bool) ([]Change, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open repository %s: %w", repo, err)
	}
	defer root.Close()
	targets, err := readTargets(root, opts)
	if err != nil {
		return nil, err
	}
	guideDir, guideName := path.Split(GuideFile)
	guideDir = strings.TrimSuffix(guideDir, "/")
	guide, guideExists, err := readGuide(root, guideDir, guideName)
	if err != nil {
		return nil, err
	}
	writes, err := plan(targets, install)
	if err != nil {
		return nil, err
	}
	owns := []struct {
		f    ownFile
		want bool
	}{{piFile, opts.Pi}, {ocFile, opts.OpenCode}}
	ownStates := make([]ownState, len(owns))
	for i, o := range owns {
		if ownStates[i], err = readOwn(root, o.f, !install || !o.want); err != nil {
			return nil, err
		}
	}
	var files []hookFile
	for _, h := range []struct {
		f    hookFile
		want bool
	}{{claudeHooks, opts.Claude}, {codexHooks, opts.Codex}} {
		if h.f.path == CodexHooksFile && !install && opts.KeepCodex {
			continue
		}
		if !install || h.want {
			files = append(files, h.f)
		}
	}
	hooks, err := planHooks(root, "", files, install)
	hooks.guard = opts.Guard
	if err != nil {
		return nil, err
	}
	// The file Codex reads in a linked worktree, in another folder: planned
	// with the rest, so a refusal there leaves both folders as they were.
	var elsewhere hooksPlan
	var codexRoot *os.Root
	if opts.CodexRoot != "" && (opts.Codex || !install) {
		if codexRoot, err = os.OpenRoot(opts.CodexRoot); err != nil {
			return nil, fmt.Errorf("open %s, whose %s Codex reads here: %w", opts.CodexRoot, CodexHooksFile, err)
		}
		defer codexRoot.Close()
		if elsewhere, err = planHooks(codexRoot, opts.CodexRoot, []hookFile{codexHooks}, install); err != nil {
			return nil, err
		}
		elsewhere.guard = opts.Guard
	}

	// Every file this run writes or deletes passes the guard before any
	// is written or any folder made: a refusal leaves everything as it
	// was. Each is asked again right before its write.
	if opts.Guard != nil {
		var planned []string
		at := func(r *os.Root, p string) { planned = append(planned, filepath.Join(r.Name(), filepath.FromSlash(p))) }
		if (install && (!guideExists || guide != Guide)) || (!install && guideExists) {
			at(root, GuideFile)
		}
		for _, w := range writes {
			at(root, w.t.name)
		}
		for i, o := range owns {
			if st := ownStates[i]; (install && o.want && st != ownCurrent) || (!install && st != ownNone) {
				at(root, o.f.path)
			}
		}
		for _, p := range []struct {
			r *os.Root
			h hooksPlan
		}{{root, hooks}, {codexRoot, elsewhere}} {
			if p.r == nil {
				continue
			}
			for _, w := range p.h.writes {
				at(p.r, w.h.path)
			}
			if p.h.recordWrite {
				at(p.r, HookRecordFile)
			}
		}
		for _, f := range planned {
			if err := opts.Guard(f); err != nil {
				return nil, err
			}
		}
	}

	var changes []Change
	// The other folder's file first: a failure there (a read-only folder)
	// leaves the repository as it was.
	if codexRoot != nil {
		if changes, err = elsewhere.apply(codexRoot, changes); err != nil {
			return changes, err
		}
	}
	if install && (!guideExists || guide != Guide) {
		if err := ask(opts.Guard, root, GuideFile); err != nil {
			return changes, err
		}
		if err := writeGuide(root, guideDir, guideName); err != nil {
			return changes, err
		}
		changes = append(changes, Change{Path: GuideFile, What: made(guideExists)})
	}
	for _, w := range writes {
		if err := ask(opts.Guard, root, w.t.name); err != nil {
			return changes, err
		}
		c, err := writeTarget(root, w, targets)
		if err != nil {
			return changes, err
		}
		changes = append(changes, c)
	}
	if !install && guideExists {
		if err := ask(opts.Guard, root, GuideFile); err != nil {
			return changes, err
		}
		if err := removeGuide(root, guideDir, guideName); err != nil {
			return changes, err
		}
		changes = append(changes, Change{Path: GuideFile, What: deleted})
	}
	for i, o := range owns {
		switch st := ownStates[i]; {
		case install && o.want && st != ownCurrent:
			if err := writeFileChecked(root, o.f.path, []byte(o.f.content), opts.Guard); err != nil {
				return changes, err
			}
			changes = append(changes, Change{Path: o.f.path, What: made(st == ownOurs)})
		case !install && st != ownNone:
			if err := removeFileChecked(root, o.f.path, opts.Guard); err != nil {
				return changes, err
			}
			changes = append(changes, Change{Path: o.f.path, What: deleted})
		}
	}
	return hooks.apply(root, changes)
}

// hookWrite is a hook file's new content, or its deletion.
type hookWrite struct {
	h       hookFile
	edit    hookEdit
	existed bool
}

// hooksPlan is one folder's hook file changes and its hookRecord after
// them.
type hooksPlan struct {
	// where is the folder's path when it isn't the repository (the file
	// Codex reads in a linked worktree): changes name their files by it.
	where  string
	writes []hookWrite
	// guard checks a hook file (absolute) right before it is written.
	guard func(file string) error
	// left is the files remove left as they are (LeftHook).
	left   []Change
	record hookRecord
	// recordWrite is set when the record changes: written, or deleted when
	// nothing is left in it.
	recordWrite, recordExists bool
}

// planHooks works out the new content of a folder's hook files before
// anything is written: on install, those the user asked for; on remove,
// all of them (a file behind a link is left alone, not init-agents' to
// change). where is the folder's path when it isn't the repository's
// root, else "". The record's entries for files are its to change; others
// (another agent's, in a folder only Codex's file is planned for) are kept.
func planHooks(root *os.Root, where string, files []hookFile, install bool) (hooksPlan, error) {
	p := hooksPlan{where: where}
	var err error
	if p.record, p.recordExists, err = readHookRecord(root, !install); err != nil {
		return p, p.named(err)
	}
	for _, f := range files {
		data, err := inspect(root, f.path, false)
		switch {
		case err != nil && install:
			return p, p.named(err)
		case err != nil:
			// A link, a hard-linked file or one that can't be read: not
			// init-agents' to change. Said when init-agents' hook may be
			// in it (its record entry, or the file read through the link
			// holds the command), and its record entry (and the caller's
			// claim) kept, so a run after it is fixed finishes.
			if _, recorded := p.record.Created[f.path]; recorded || holdsHook(root, f.path) {
				p.left = append(p.left, Change{Path: f.path, What: LeftHook, Note: err.Error() + "; take entire stream's hook out of it by hand, or replace the link with a plain file or folder of this checkout, then run --remove again"})
			}
			continue
		}
		made, recorded := p.record.Created[f.path]
		if !install && recorded {
			delete(p.record.Created, f.path)
			p.recordWrite = true
		}
		e, err := withHook(data, data != nil, f, install, made)
		if err != nil {
			if !install && !bytes.Contains(data, []byte(checkEditPrefix)) {
				continue // not readable, and nothing of init-agents' in it
			}
			return p, p.named(err)
		}
		if e.next == nil && !e.del {
			continue
		}
		p.writes = append(p.writes, hookWrite{f, e, data != nil})
		if install && len(e.created) > 0 {
			p.record.Created[f.path] = union(p.record.Created[f.path], e.created)
			p.recordWrite = true
		}
	}
	// On remove the record changes when an entry went, or goes when
	// nothing is left in it.
	p.recordWrite = p.recordWrite || (!install && p.recordExists && len(p.record.Created) == 0)
	return p, nil
}

// named puts the folder in an error about one of its files, when it isn't
// the repository.
func (p hooksPlan) named(err error) error {
	if p.where == "" {
		return err
	}
	return fmt.Errorf("in %s (the folder whose %s Codex reads in this worktree): %w", p.where, CodexHooksFile, err)
}

// name is how a change names a file of the folder.
func (p hooksPlan) name(rel string) string {
	if p.where == "" {
		return rel
	}
	return filepath.Join(p.where, filepath.FromSlash(rel))
}

// apply writes the plan, appending what changed (and what it left) to
// changes.
func (p hooksPlan) apply(root *os.Root, changes []Change) ([]Change, error) {
	for _, c := range p.left {
		c.Path = p.name(c.Path)
		changes = append(changes, c)
	}
	for _, w := range p.writes {
		c, err := w.write(root, p.guard)
		if err != nil {
			return changes, p.named(err)
		}
		c.Path = p.name(c.Path)
		if p.where != "" {
			c.Note = strings.TrimSpace(c.Note + "\n" + elsewhereNote(p.where))
		}
		changes = append(changes, c)
	}
	if p.recordWrite {
		if err := ask(p.guard, root, HookRecordFile); err != nil {
			return changes, err
		}
		c, err := p.record.write(root)
		if err != nil {
			return changes, p.named(err)
		}
		c.Path = p.name(c.Path)
		changes = append(changes, c)
	}
	return changes, nil
}

// elsewhereNote says what a change to the file Codex reads in a linked
// worktree means.
func elsewhereNote(where string) string {
	return "This is the file Codex reads in this worktree: its hooks come from " + where +
		", not from this worktree. If " + where + " is a checkout that tracks the file, this is an uncommitted change there."
}

func union(a, b []string) []string {
	out := slices.Clone(a)
	for _, x := range b {
		if !slices.Contains(out, x) {
			out = append(out, x)
		}
	}
	return out
}

func (w hookWrite) write(root *os.Root, guard func(file string) error) (Change, error) {
	var c Change
	switch {
	case w.edit.del:
		if err := removeFileChecked(root, w.h.path, guard); err != nil {
			return Change{}, err
		}
		c = Change{Path: w.h.path + " (it held only the hook)", What: deleted}
	default:
		if err := writeFileChecked(root, w.h.path, w.edit.next, guard); err != nil {
			return Change{}, err
		}
		c = Change{Path: w.h.path, What: "removed the hook from"}
		if !w.existed || bytes.Contains(w.edit.next, []byte(checkEditPrefix)) {
			c.What = made(w.existed)
		}
	}
	if len(w.edit.shifted) > 0 && w.h.agent == Codex {
		// Codex trusts a hook by its place in its event's list: the user's
		// groups after one of init-agents' that went moved up a place.
		c.Note = "Codex will ask you to review these hooks again in /hooks (they moved up a place, and Codex trusts hooks by place): " + strings.Join(w.edit.shifted, "; ")
	}
	return c, nil
}

// plan works out every file's new content before anything is written.
func plan(targets []target, install bool) ([]fileWrite, error) {
	var writes []fileWrite
	for i := range targets {
		t := &targets[i]
		if t.alias != "" && !t.imports {
			continue
		}
		var next string
		del := false
		var err error
		if install && !t.imports {
			next, err = withBlock(t.data, t.exists)
		} else {
			var alone bool
			next, alone, err = withoutBlock(t.data)
			// Remove deletes a file that was the block alone (one Install
			// created), unless a link to it would be left dangling.
			del = alone && !install && !aliased(targets, t.name)
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", t.name, err)
		}
		if len(next) > maxInstructionBytes {
			return nil, fmt.Errorf("%s would grow past %d bytes with the block; shorten it, then run again", t.name, maxInstructionBytes)
		}
		if next == t.data && (t.exists || !install || t.imports) && !del {
			continue
		}
		writes = append(writes, fileWrite{t, next, del})
	}
	return writes, nil
}

// readTargets reads AGENTS.md and CLAUDE.md. A link is followed only to
// the other instruction file (CLAUDE.md -> AGENTS.md, a common setup): any
// other link, inside the repository or out of it, is refused, so nothing
// is written through a link into .git or out of the checkout.
func readTargets(root *os.Root, opts Options) ([]target, error) {
	targets := make([]target, len(instructionFiles))
	infos := make([]fs.FileInfo, len(instructionFiles))
	for i, name := range instructionFiles {
		t := &targets[i]
		t.name, t.mode = name, 0o644
		info, err := root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", name, err)
		}
		var dest string
		switch {
		case info.Mode()&fs.ModeSymlink != 0:
			if dest, err = root.Readlink(name); err != nil {
				return nil, fmt.Errorf("read link %s: %w", name, err)
			}
		case !info.Mode().IsRegular():
			return nil, fmt.Errorf("%s is not a regular file", name)
		}
		if dest == "" {
			data, err := localfs.Read(root, name, maxInstructionBytes)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", name, err)
			}
			if opts.GitLinks[name] { // a link git checked out as a file
				dest = strings.TrimSpace(string(data))
			} else {
				t.data, t.exists, t.mode, infos[i] = string(data), true, info.Mode().Perm(), info
				continue
			}
		}
		other := otherInstructionFile(name)
		if path.Clean(strings.ReplaceAll(dest, `\`, "/")) != other {
			if opts.GitLinks[name] && (len(dest) > 200 || strings.ContainsAny(dest, "\n\r")) {
				// git records a link, but the file holds other text: the
				// user replaced the link with a file and hasn't committed it.
				return nil, fmt.Errorf("%s is a link in git's index but a changed file here; commit or undo the change, then run again", name)
			}
			return nil, fmt.Errorf("%s is a link to %q: refusing to write through it (only a link to %s is followed)", name, dest, other)
		}
		t.alias = other
	}
	// The other file must be real for a link to it to count.
	for i := range targets {
		if a := targets[i].alias; a != "" {
			if j := indexOf(a); targets[j].alias != "" || !targets[j].exists {
				return nil, fmt.Errorf("%s links to %s, which is not a regular file", targets[i].name, a)
			}
		}
	}
	if err := checkHardLinks(root, targets, infos); err != nil {
		return nil, err
	}
	// A CLAUDE.md that imports AGENTS.md reads its block from there.
	if c := &targets[indexOf("CLAUDE.md")]; c.exists && c.alias == "" && importsAgents(c.data) {
		c.alias, c.imports = "AGENTS.md", true
	}
	return targets, nil
}

// checkHardLinks treats AGENTS.md and CLAUDE.md as one file when they are
// hard links of each other, and refuses a file hard-linked to anything
// else: rewriting it would either break that link or change a file outside
// the pair.
func checkHardLinks(root *os.Root, targets []target, infos []fs.FileInfo) error {
	pair := infos[0] != nil && infos[1] != nil && os.SameFile(infos[0], infos[1])
	for i, info := range infos {
		if info == nil {
			continue
		}
		want := uint64(1)
		if pair {
			want = 2
		}
		if n, ok := linkCount(root, targets[i].name, info); ok && n > want {
			return fmt.Errorf("%s has %d hard links (to files besides AGENTS.md and CLAUDE.md): refusing to rewrite it", targets[i].name, n)
		}
	}
	if pair {
		targets[0].inPlace = true
		targets[1].alias = targets[0].name
	}
	return nil
}

// importsAgents reports whether a CLAUDE.md imports AGENTS.md: a line @AGENTS.md
// of its own, outside code blocks.
func importsAgents(s string) bool {
	lines := splitLines(s)
	var code []bool // parsed only when an import line turns up
	for i, l := range lines {
		if t := strings.TrimSpace(l.text); t != "@AGENTS.md" && t != "@./AGENTS.md" {
			continue
		}
		if code == nil {
			if tooDeep(lines) {
				return false // findBlock refuses the file
			}
			code = codeLines(s, lines)
		}
		if !code[i] {
			return true
		}
	}
	return false
}

// aliased reports whether another instruction file is name under another
// name (a link to it, or a hard link).
func aliased(targets []target, name string) bool {
	for _, t := range targets {
		if t.alias == name && !t.imports {
			return true
		}
	}
	return false
}

func indexOf(name string) int {
	for i, n := range instructionFiles {
		if n == name {
			return i
		}
	}
	return -1
}

func otherInstructionFile(name string) string {
	if name == instructionFiles[0] {
		return instructionFiles[1]
	}
	return instructionFiles[0]
}

func writeTarget(root *os.Root, w fileWrite, targets []target) (Change, error) {
	t := w.t
	names := t.name
	for _, o := range targets {
		if o.alias == t.name && !o.imports {
			names = fmt.Sprintf("%s (and %s, the same file)", names, o.name)
		}
	}
	switch {
	case w.del:
		if err := root.Remove(t.name); err != nil {
			return Change{}, fmt.Errorf("delete %s: %w", t.name, err)
		}
		return Change{Path: names + " (it held only the block)", What: deleted}, nil
	case t.inPlace:
		if err := writeInPlace(root, t.name, w.data); err != nil {
			return Change{}, err
		}
	default:
		if err := localfs.WriteAtomic(root, t.name, []byte(w.data), t.mode); err != nil {
			return Change{}, err //nolint:wrapcheck // localfs names the file
		}
	}
	switch {
	case !t.exists || strings.Contains(w.data, beginMarker) || len(w.data) > len(t.data):
		return Change{Path: names, What: made(t.exists)}, nil
	default:
		return Change{Path: names, What: "removed the block from"}, nil
	}
}

// writeInPlace rewrites a hard-linked file without replacing it: the whole
// content first, then the length, then a sync.
func writeInPlace(root *os.Root, name, data string) error {
	f, err := root.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	_, err = f.WriteAt([]byte(data), 0)
	if err == nil {
		err = f.Truncate(int64(len(data)))
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

// readGuide reads GuideFile: its folder and the file must be real (no
// links).
func readGuide(root *os.Root, dir, name string) (string, bool, error) {
	info, err := root.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("inspect %s: %w", dir, err)
	}
	if !info.IsDir() {
		return "", false, fmt.Errorf("%s is not a real folder (a link or a file): refusing to write into it", dir)
	}
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return "", false, err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	info, err = sub.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("inspect %s: %w", GuideFile, err)
	}
	if !info.Mode().IsRegular() {
		return "", false, fmt.Errorf("%s is not a regular file: refusing to replace it", GuideFile)
	}
	data, err := localfs.Read(sub, name, maxInstructionBytes)
	if err != nil {
		return "", false, err //nolint:wrapcheck // localfs names the file
	}
	return string(data), true, nil
}

func writeGuide(root *os.Root, dir, name string) error {
	if err := root.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	return localfs.WriteAtomic(sub, name, []byte(Guide), 0o644) //nolint:wrapcheck // localfs names the file
}

func removeGuide(root *os.Root, dir, name string) error {
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	if err := sub.Remove(name); err != nil {
		return fmt.Errorf("delete %s: %w", GuideFile, err)
	}
	return nil
}
