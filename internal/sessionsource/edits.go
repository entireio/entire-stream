package sessionsource

import (
	"bytes"
	"cmp"
	"encoding/json"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/entireio/cli/transcript"
	"golang.org/x/text/unicode/norm"

	"github.com/entireio/entire-stream/internal/livestream"
)

// kindEdited is the event that names the files a line's tool results
// completed successful edits of.
const kindEdited = "files.edited"

// EditNaming is what the agent layer knows about its edit tools: which
// tools edit a file and where their input names it, and the directories a
// path is resolved against. sessionsource finds the edits itself,
// generically: a tool_use block of one of the tools, whose result has
// status success.
type EditNaming struct {
	// Tools maps an edit tool's name to the input fields holding the path
	// it edits (Claude: "Write" → ["file_path"]).
	Tools map[string][]string
	// ToolPaths maps an edit tool whose input doesn't name its paths in
	// top-level string fields to a function returning them, read from its
	// input (Codex's FileChange: each change's path and move path). It must
	// be a pure function of the input. A tool in both maps counts both.
	ToolPaths map[string]func(input json.RawMessage) []string
	// Root is the checkout root as the agent sees it; RootResolved is it
	// with symbolic links resolved ("" or equal when it has none).
	Root, RootResolved string
	// WorkDir is the agent's resolved working folder, which a relative
	// path is joined to; empty means relative paths count nothing.
	//
	// It is resolved because the folder as given differs between a launch
	// (maybe through a link) and a resume or attach (the transcript's
	// cwd): the same transcript then gives the same events, whichever way
	// it was found.
	WorkDir string
	// Rebase, when set, maps the root-relative, slash-separated path of an
	// edit to the path sent, or drops it (false): an agent's checkouts
	// nested in the root (Claude's .claude/worktrees/<name>/) are re-rooted
	// so their edits meet the same files' elsewhere. It must be a pure
	// function of the path, and a change to it must bump Format, as the
	// events depend on it. Its result is checked like any path.
	Rebase func(rel string) (string, bool)
}

// Bounds of the edit state, which is per stream and rebuilt from line 1 by
// ResetTo.
const (
	// maxEditCalls caps the edit tool calls remembered by ID, pending or
	// completed. The oldest is forgotten first: a result follows its call
	// closely.
	maxEditCalls = 4096
	// maxEditedPaths caps the paths of one files.edited event; a line with
	// more gives several events.
	maxEditedPaths = 100
	// maxPathBytes is the longest path sent, as entire-api keeps them.
	maxPathBytes = 1024
	// editedLayout is how an edit's time is sent: RFC 3339, UTC, with
	// milliseconds.
	editedLayout = "2006-01-02T15:04:05.000Z07:00"
)

// editedPath is one path of a files.edited body.
type editedPath struct {
	Path string `json:"path"`
	At   string `json:"at"`
}

// editedBody is files.edited's body.
type editedBody struct {
	Paths []editedPath `json:"paths"`
}

// editCall is what is remembered of one edit tool call.
type editCall struct {
	paths []string // relative to the root, slash-separated
	at    string   // its message's time (editedLayout)
	done  bool     // its result was seen: a restatement counts nothing
}

// edits finds successful edits in a stream's records. Its state is a pure
// function of the records fed since line 1, so the events it produces are
// too.
type edits struct {
	naming *EditNaming
	base   string // WorkDir relative to the root ("." at the root); "" outside it
	calls  map[string]*editCall
	order  []string
	// last is the last tool_use block of the message lastMsg, which a
	// result without a ToolUseID targets.
	lastMsg, last string
}

func newEdits(naming *EditNaming) *edits {
	if naming == nil || len(naming.Tools) == 0 && len(naming.ToolPaths) == 0 {
		return nil
	}
	e := &edits{naming: naming, calls: map[string]*editCall{}}
	// Against the resolved root first, then the root as the agent sees it.
	for _, root := range []string{cmp.Or(naming.RootResolved, naming.Root), naming.Root} {
		if rel, ok := under(root, naming.WorkDir); ok {
			e.base = rel
			break
		}
	}
	return e
}

// under is abs relative to root, slash-separated, when it is root or inside
// it.
func under(root, abs string) (string, bool) {
	if root == "" || abs == "" || !filepath.IsAbs(abs) {
		return "", false
	}
	rel, err := filepath.Rel(root, filepath.Clean(abs))
	if err != nil || !filepath.IsLocal(rel) {
		return "", false
	}
	return filepath.ToSlash(rel), true
}

// feed returns the paths records complete successful edits of, in record
// order, each once with its latest time.
func (p *edits) feed(records []transcript.Record) []editedPath {
	if p == nil {
		return nil
	}
	var out []editedPath
	for _, r := range records {
		// Only these ops carry tool calls or their results.
		//exhaustive:ignore
		switch r.Op {
		case transcript.OpMessage, transcript.OpAppend:
			out = p.content(out, r)
		case transcript.OpResult:
			// A result without a ToolUseID targets the last tool_use block
			// of its message (the CLI's records.go), and only while that
			// message is the last one with a tool_use: an older message's
			// last block is not remembered, and guessing could count an
			// edit that did not happen.
			id := r.ToolUseID
			if id == "" && r.ID == p.lastMsg {
				id = p.last
			}
			out = p.result(out, id, r.Result)
		}
	}
	return dedupe(out)
}

// content notes the edit tool_use blocks of a message or append record,
// with the record's time; a result inlined in a block completes it.
func (p *edits) content(out []editedPath, r transcript.Record) []editedPath {
	// A restated message replaces its content: its last tool_use block is
	// whatever the new content's is, and none if it has none. A call it no
	// longer shows stays noted by ID, so a result naming it still counts.
	if r.Op == transcript.OpMessage && r.ID == p.lastMsg {
		p.last = ""
	}
	var blocks []json.RawMessage
	if !bytes.Contains(r.Content, toolUseMarker) || json.Unmarshal(r.Content, &blocks) != nil {
		return out
	}
	for _, raw := range blocks {
		var b toolUseBlock
		if json.Unmarshal(raw, &b) != nil || b.Type != transcript.ContentTypeToolUse || b.ID == "" {
			continue
		}
		p.lastMsg, p.last = r.ID, b.ID
		p.note(b.ID, b.Name, b.Input, r.TS)
		if b.Result != nil && b.Result.Status != "" {
			out = p.result(out, b.ID, &transcript.ToolResult{Status: b.Result.Status})
		}
	}
	return out
}

// note remembers edit tool call id, the first time it is seen, when it is
// one of the edit tools (Tools or ToolPaths), names a path in the root and
// its message has a time.
func (p *edits) note(id, tool string, input, ts json.RawMessage) {
	fields, named := p.naming.Tools[tool]
	paths, listed := p.naming.ToolPaths[tool]
	if !named && !listed || p.calls[id] != nil {
		return
	}
	at, ok := editTime(ts)
	if !ok {
		return
	}
	var vs []string
	var in map[string]json.RawMessage
	if named && json.Unmarshal(input, &in) == nil {
		for _, f := range fields {
			var v string
			if json.Unmarshal(in[f], &v) == nil {
				vs = append(vs, v)
			}
		}
	}
	if listed {
		vs = append(vs, paths(input)...)
	}
	c := &editCall{at: at}
	for _, v := range vs {
		if rel, ok := p.editPath(v); ok {
			c.paths = append(c.paths, rel)
		}
	}
	if len(c.paths) == 0 {
		return
	}
	if len(p.order) >= maxEditCalls {
		delete(p.calls, p.order[0])
		p.order = p.order[1:]
	}
	p.calls[id] = c
	p.order = append(p.order, id)
}

// result completes edit call id: its paths count when res succeeded.
func (p *edits) result(out []editedPath, id string, res *transcript.ToolResult) []editedPath {
	c := p.calls[id]
	if c == nil || c.done || res == nil {
		return out
	}
	c.done = true
	if res.Status != transcript.ToolStatusSuccess {
		return out
	}
	for _, path := range c.paths {
		out = append(out, editedPath{Path: path, At: c.at})
	}
	return out
}

// editPath is v, a path the agent named, as files.edited sends it:
// relative to the root (relPath), re-rooted by the agent (Rebase), in NFC,
// so that a decomposed spelling of a name meets the composed one, and one
// entire-api keeps (validPath).
func (p *edits) editPath(v string) (string, bool) {
	rel, ok := p.relPath(v)
	if ok && p.naming.Rebase != nil {
		rel, ok = p.naming.Rebase(rel)
	}
	if !ok {
		return "", false
	}
	return EditedPath(rel)
}

// EditedPath is rel, a path relative to the checkout root and
// slash-separated, as files.edited sends it: in NFC, so a decomposed
// spelling of a name meets the composed one; and whether entire-api keeps
// it (validPath). A caller asking the server about paths spells them so.
func EditedPath(rel string) (string, bool) {
	rel = norm.NFC.String(rel)
	return rel, validPath(rel)
}

// relPath is v, a path the agent named, relative to the root and
// slash-separated: a relative v is joined to the working directory, and
// the result must be inside the root (not the root itself). v is in the
// OS's form: on Windows, a drive letter or UNC share and either separator
// (the drive and folder names match the root's in any case, as Windows
// does); the result is slash-separated all the same.
func (p *edits) relPath(v string) (string, bool) {
	if v == "" {
		return "", false
	}
	if !filepath.IsAbs(v) {
		// Not relative to the working folder either: on Windows, a path
		// rooted on the current drive (\a.go) or relative to a drive's
		// own folder (C:a.go).
		if p.base == "" || filepath.VolumeName(v) != "" || os.IsPathSeparator(v[0]) {
			return "", false
		}
		rel := path.Join(p.base, filepath.ToSlash(v))
		if rel == "." || !filepath.IsLocal(filepath.FromSlash(rel)) {
			return "", false
		}
		return rel, true
	}
	// An absolute path counts only under a form of the root. One spelled
	// through a link outside the checkout (the launch folder as given) is
	// not sent: that spelling is not the same at launch and on a resume,
	// and trying it would make the events depend on how the session was
	// found.
	if rel, ok := p.underRoot(filepath.Clean(v)); ok && rel != "." {
		return rel, true
	}
	return "", false
}

// underRoot is abs relative to the root as the agent sees it, else to its
// resolved form, slash-separated.
func (p *edits) underRoot(abs string) (string, bool) {
	for _, root := range []string{p.naming.Root, p.naming.RootResolved} {
		if rel, ok := under(root, abs); ok {
			return rel, true
		}
	}
	return "", false
}

// validPath reports whether rel is a path entire-api keeps, by the same
// rule as its ValidPath: relative, slash-separated and clean (no empty, "."
// or ".." segment, no segment starting or ending with a space), valid UTF-8
// of at most maxPathBytes, without misleading characters. A path it would
// drop is never sent.
func validPath(rel string) bool {
	if rel == "" || len(rel) > maxPathBytes || !utf8.ValidString(rel) {
		return false
	}
	if strings.ContainsFunc(rel, MisleadingRune) {
		return false
	}
	for seg := range strings.SplitSeq(rel, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, " ") || strings.HasSuffix(seg, " ") {
			return false
		}
	}
	return true
}

// MisleadingRune reports the characters entire-api refuses in a path, as
// they hide or rearrange what a reader sees (streamcmd drops them from every
// server value it shows): control characters, format
// characters (bidi controls, zero-width ones, the soft hyphen, the byte
// order mark, tag characters), line and paragraph separators, space
// separators other than U+0020, and variation selectors.
func MisleadingRune(r rune) bool {
	return unicode.IsControl(r) ||
		unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) ||
		(r != ' ' && unicode.Is(unicode.Zs, r)) ||
		unicode.Is(unicode.Variation_Selector, r)
}

// editTime is a record's time in editedLayout, when it is an RFC 3339
// string.
func editTime(ts json.RawMessage) (string, bool) {
	var s string
	if len(ts) == 0 || json.Unmarshal(ts, &s) != nil {
		return "", false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return "", false
	}
	return t.UTC().Format(editedLayout), true
}

// dedupe keeps each path once, where it first appears, with its latest
// time (the layout sorts as text).
func dedupe(paths []editedPath) []editedPath {
	if len(paths) < 2 {
		return paths
	}
	at := map[string]int{}
	out := paths[:0:0]
	for _, e := range paths {
		if i, ok := at[e.Path]; ok {
			out[i].At = max(out[i].At, e.At)
			continue
		}
		at[e.Path] = len(out)
		out = append(out, e)
	}
	return out
}

// editedEvents returns the files.edited events of paths, at most
// maxEditedPaths each, at their line's ts; nil without paths.
func editedEvents(paths []editedPath, ts time.Time) []livestream.Event {
	var events []livestream.Event
	for len(paths) > 0 {
		n := min(len(paths), maxEditedPaths)
		// Plain strings: the encoding never fails.
		body := mustMarshal(editedBody{Paths: paths[:n]}, nil)
		events = append(events, livestream.Event{Kind: kindEdited, TS: ts, Body: body})
		paths = paths[n:]
	}
	return events
}
