package agentrun

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// EditChecksDir holds what entire stream check-edit remembers: a file per
// warning given (an edit it paused), and per note that the check couldn't
// run, so each is given once per agent session.
const EditChecksDir = StateDir + "/edit-checks"

// The edit checks' memory is bounded: at most maxEditChecks files, none
// older than maxEditCheckAge (pruned when one is added).
const (
	maxEditChecks   = 1000
	maxEditCheckAge = 30 * 24 * time.Hour
)

// EditCheck is an edit an agent is about to make (or, EditRan, has
// made), as its hook tells check-edit.
type EditCheck struct {
	Agent     string // the agent's name (a label: what it remembers is per agent)
	SessionID string // the agent's session; "" when its hook doesn't say
	Cwd       string // the agent's working folder, in the checkout
	Paths     []string
	Stage     EditStage
	// CallID is the tool call's ID (a question is remembered per call).
	CallID string
	// Parents are the sessions of the agents that started this one: their
	// families are its own.
	Parents []string
}

// EditStage is when CheckEdit runs, which decides what it remembers.
type EditStage int

const (
	// EditPauseOnce is before an edit of an agent that can only deny: the
	// pause is remembered as it is given, so the next try
	// goes through.
	EditPauseOnce EditStage = iota
	// EditAsk is before an edit the user is asked about (an agent that
	// asks the user): only that it was asked is remembered, so the user is
	// asked again until an edit of the file has run (EditRan): a No, or the
	// same edit through another tool, is asked about again.
	EditAsk
	// EditRan is after an edit ran (the agent's hook after a tool: the user
	// let it go ahead): of its files, those the user was asked about with the
	// sessions on them now are remembered, and nothing is paused. A file
	// the user wasn't asked about (the check failed open, or another session
	// came between the question and the edit) isn't.
	EditRan
)

// EditSession is a live session on a file being edited, and whether the
// caller's account owns it (the user's own other session).
type EditSession struct {
	livestream.LiveSession

	You bool
}

// EditOverlap is a file being edited (relative to the checkout root) and
// the live sessions, not the agent's own, that edited it.
type EditOverlap struct {
	File     string
	Sessions []EditSession
}

// CheckEdit is the check before an agent's edit: the files of c.Paths in
// the checkout of c.Cwd that other live sessions edited (list --live
// --touching, in this process), each with the session families on it the
// edit isn't let through for yet, per file and family in this agent
// session (EditChecksDir). By c.Stage: EditPauseOnce pauses once per
// family and file (recorded with O_EXCL) and lets every later call
// through, recording the go-ahead;
// EditAsk asks until the go-ahead, remembering the question per tool
// call; EditRan, after an edit ran, records the go-ahead for what that
// call was asked about. A new family on the file pauses about itself.
//
// The paths follow list --touching's rules: a file outside the checkout,
// or one entire-api doesn't keep, isn't checked, and each file is asked
// about as spelled and with links resolved (agents record the paths they
// edit as they spell them). The agent's own session is left out (own):
// the sessions SelfEnv marks self, and the one under c.SessionID with its
// subagents' child streams (when the caller's account is known, only the
// caller's). The user's other
// sessions (you, not self) are kept: they are named as the user's own.
//
// An error is a check that couldn't run (no checkout, no login, the
// server, the memory not written): the caller lets the edit go ahead.
func CheckEdit(ctx context.Context, o Options, c EditCheck) ([]EditOverlap, error) {
	if c.Cwd == "" {
		return nil, errors.New("the hook gave no working folder")
	}
	project, err := ResolveCheckout(ctx, c.Cwd)
	if err != nil {
		return nil, err
	}
	type file struct {
		key       string   // its spelling with links resolved
		spellings []string // as files.edited sends them
	}
	var files []file
	var asked []string
	for _, p := range c.Paths {
		sp := editSpellings(project.Repo, p)
		if len(sp) == 0 {
			continue // outside the checkout, or a path Entire doesn't keep
		}
		files = append(files, file{sp[len(sp)-1], sp})
		for _, s := range sp {
			if !slices.Contains(asked, s) {
				asked = append(asked, s)
			}
		}
	}
	if len(files) == 0 {
		return nil, nil
	}
	creds := newCredentials(o, project.Repo)
	client := livestream.NewClient(livestream.Config{Credentials: creds})
	defer client.Close()
	var sessions []livestream.LiveSession
	for chunk := range slices.Chunk(asked, livestream.MaxTouching) {
		got, err := client.LiveSessions(ctx, chunk)
		if err != nil {
			return nil, fmt.Errorf("list live sessions: %s", strip(err.Error()))
		}
		sessions = append(sessions, got...)
	}
	m := marks{self: ownSessions(ctx, project, sessions, os.Getenv(SelfEnv), o.Self), family: o.Family}
	if id, ok, err := creds.AccountID(ctx); err == nil && ok {
		m.account = id
	}
	// Each file's families (familyKey), in o.Sessions' order.
	var overlaps []EditOverlap
	var families [][]string
	for _, f := range files {
		o := EditOverlap{File: f.key}
		var fams []string
		for _, s := range sessions {
			if m.own(s, c.SessionID, c.Parents...) || !slices.ContainsFunc(s.Touching, func(p string) bool { return slices.Contains(f.spellings, p) }) {
				continue
			}
			m.addFamily(&o, &fams, EditSession{s, m.you(s)})
		}
		if len(o.Sessions) > 0 {
			overlaps = append(overlaps, o)
			families = append(families, fams)
		}
	}
	if len(overlaps) == 0 {
		return nil, nil
	}
	dir, err := openEditChecks(ctx, project)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	defer pruneEditChecks(dir)
	return decideEditCheck(dir, c, overlaps, families)
}

// own reports whether s is the agent's own session, as CheckEdit leaves
// it out: one self marks, or one of the family (Options.Family) of the
// hook's session or of an agent that started this one, when the caller's
// account is known only the caller's.
func (m marks) own(s livestream.LiveSession, sessionID string, parents ...string) bool {
	if m.isSelf(s) {
		return true
	}
	mine := m.sameFamily(s.SessionID, sessionID) || slices.ContainsFunc(parents, func(p string) bool { return m.sameFamily(s.SessionID, p) })
	return mine && (m.account == "" || m.you(s))
}

// familyKey is the family live session s belongs to, by its root session
// and owner: a session and its subagents' streams are one, named once in a
// pause and remembered once (another of a teammate's subagents on a file
// doesn't pause again what the user let go ahead for that teammate).
func (m marks) familyKey(s livestream.LiveSession) string {
	account := ""
	if s.Owner != nil {
		account = s.Owner.Identity.AccountID
	}
	return m.root(s.SessionID) + "\x00" + account
}

// addFamily adds s to ov, one entry per family (keys holds those added):
// the family's root session's entry when it is listed, else its first
// other member's.
func (m marks) addFamily(ov *EditOverlap, keys *[]string, s EditSession) {
	k := m.familyKey(s.LiveSession)
	i := slices.Index(*keys, k)
	switch {
	case i < 0:
		*keys = append(*keys, k)
		ov.Sessions = append(ov.Sessions, s)
	case s.SessionID == m.root(s.SessionID):
		ov.Sessions[i] = s // the root's own entry names the family
	}
}

// sameFamily reports whether live session id is in session's family
// (session's own, one of its subagents', or, for a subagent's session, its
// parent's or a sibling's).
func (m marks) sameFamily(id, session string) bool {
	return session != "" && m.root(id) == m.root(session)
}

// decideEditCheck is CheckEdit's answer from what dir remembers about
// overlaps (each file's families in families), remembering what this
// call adds.
func decideEditCheck(dir *os.Root, c EditCheck, overlaps []EditOverlap, families [][]string) ([]EditOverlap, error) {
	// What is remembered, per file and family on it (editCheckKey): a
	// pause given (paused), a question asked (asked), and the edit's going
	// ahead after one (through: a retry let through, an edit that ran).
	// Families not yet paused about pause (an agent that asks: not yet
	// let through), so one leaving the file doesn't pause again about the
	// others.
	key := func(kind string, i, j int) string { return editCheckKey(kind, c, overlaps[i].File, families[i][j]) }
	// askedOf is the question asked by this tool call (the edit that runs
	// after it, its PostToolUse, is the one the user allowed).
	askedOf := func(i, j int) string {
		if c.CallID == "" {
			return key(askedCheck, i, j)
		}
		return key(askedCheck+"\x00"+c.CallID, i, j)
	}
	pending := func(skip func(i, j int) bool) []EditOverlap {
		var out []EditOverlap
		for i, ov := range overlaps {
			kept := EditOverlap{File: ov.File}
			for j, s := range ov.Sessions {
				if !skip(i, j) {
					kept.Sessions = append(kept.Sessions, s)
				}
			}
			if len(kept.Sessions) > 0 {
				out = append(out, kept)
			}
		}
		return out
	}
	each := func(f func(i, j int) error) error {
		for i := range overlaps {
			for j := range overlaps[i].Sessions {
				if err := f(i, j); err != nil {
					return err
				}
			}
		}
		return nil
	}
	through := func(i, j int) bool { return remembered(dir, key(throughCheck, i, j)) }
	switch c.Stage {
	case EditAsk:
		fresh := pending(through)
		_ = each(func(i, j int) error { //nolint:errcheck // not remembered: asked again after the edit
			if !through(i, j) {
				_ = remember(dir, askedOf(i, j)) //nolint:errcheck // as above
			}
			return nil
		})
		return fresh, nil
	case EditRan:
		// The go-ahead: an edit ran after its own call asked (not one
		// whose question was answered No and that failed open later): the
		// user said yes to it.
		return nil, each(func(i, j int) error {
			if remembered(dir, askedOf(i, j)) {
				return remember(dir, key(throughCheck, i, j))
			}
			return nil
		})
	case EditPauseOnce:
	}
	// Pause once: a family not paused about yet on the file pauses, its
	// pause recorded with O_CREATE|O_EXCL; any later call about it goes
	// through, however soon, and is recorded as the go-ahead. Never a
	// second pause about the same family and file. Calls sent before the
	// model saw the pause (parallel, or the next of one message) go through
	// too: the accepted price of never blocking. A call racing the one that
	// records the pause finds it made and goes through.
	paused := map[[2]int]bool{}
	err := each(func(i, j int) error {
		if remembered(dir, key(pausedCheck, i, j)) {
			return nil
		}
		made, err := pauseRecord(dir, key(pausedCheck, i, j))
		if made {
			paused[[2]int{i, j}] = true
		}
		return err
	})
	if err != nil {
		// Not shown (the check fails open): the pauses this call recorded
		// go, so those families pause at the next call.
		for p := range paused {
			_ = dir.Remove(key(pausedCheck, p[0], p[1])) //nolint:errcheck // best effort
		}
		return nil, err
	}
	if len(paused) > 0 {
		return pending(func(i, j int) bool { return !paused[[2]int{i, j}] }), nil
	}
	_ = each(func(i, j int) error { return remember(dir, key(throughCheck, i, j)) }) //nolint:errcheck // best effort: the pause is remembered either way
	return nil, nil
}

// pauseRecord is rememberNew for a pause (a variable for tests).
var pauseRecord = rememberNew

// rememberNew adds name to the edit checks' folder dir (O_CREATE|O_EXCL),
// reporting whether this call made it: one that finds it there didn't.
func rememberNew(dir *os.Root, name string) (bool, error) {
	f, err := dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("remember the edit check: %w", err)
	}
	if err := f.Close(); err != nil {
		return false, fmt.Errorf("remember the edit check: %w", err)
	}
	return true, nil
}

// The kinds of what CheckEdit remembers per file and family.
const (
	pausedCheck  = "paused"
	askedCheck   = "asked"
	throughCheck = "through"
)

// editCheckKey is the file in EditChecksDir that remembers kind, for the
// agent session of c, file and the family on it.
func editCheckKey(kind string, c EditCheck, file, family string) string {
	return editCheckName(kind, c.Agent, c.SessionID, file, family)
}

// FirstNote reports whether check-edit should tell the user that the check
// couldn't run, in the checkout of cwd: the first time for this agent
// session (remembered in EditChecksDir). Without a checkout, or when it
// can't remember, it says no: a note at every edit would be worse than
// none.
func FirstNote(ctx context.Context, agent, sessionID, cwd string) bool {
	if cwd == "" {
		return false
	}
	project, err := ResolveCheckout(ctx, cwd)
	if err != nil {
		return false
	}
	dir, err := openEditChecks(ctx, project)
	if err != nil {
		return false
	}
	defer dir.Close()
	k := editCheckName("noted", agent, sessionID)
	if remembered(dir, k) || remember(dir, k) != nil {
		return false
	}
	pruneEditChecks(dir)
	return true
}

// editSpellings is how path p (absolute) is asked about: relative to the
// checkout root repo as spelled, then with links resolved, each once, each
// one entire-api keeps; none outside the checkout.
func editSpellings(repo, p string) []string {
	var out []string
	resolved := Resolved(p)
	if resolved == p { // missing: resolve its nearest folder
		resolved = filepath.Join(Resolved(filepath.Dir(p)), filepath.Base(p))
	}
	for _, s := range []string{p, resolved} {
		rel, ok := checkoutPath(repo, "", s)
		if !ok {
			continue
		}
		if rel, ok = sessionsource.EditedPath(rel); ok && !slices.Contains(out, rel) {
			out = append(out, rel)
		}
	}
	return out
}

// editCheckName is the file in EditChecksDir that remembers parts: a hash,
// so no agent's value names a file.
func editCheckName(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}

// openEditChecks opens EditChecksDir, kept out of git (ExcludeState),
// creating its folders (0700) and refusing links on the way.
func openEditChecks(ctx context.Context, project *Checkout) (*os.Root, error) {
	if err := project.ExcludeState(ctx); err != nil {
		return nil, err
	}
	return openStateDir(project.Repo, EditChecksDir)
}

// remembered reports whether name is in the edit checks' folder dir, a
// regular file. One found is touched: pruning drops the least recently
// used, so a go-ahead still in use outlives newer ones in a busy checkout.
func remembered(dir *os.Root, name string) bool {
	info, err := dir.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	now := time.Now()
	_ = dir.Chtimes(name, now, now) //nolint:errcheck // best effort: pruned sooner
	return true
}

// remember adds name to the edit checks' folder dir: an empty file, 0600,
// created where nothing is (never through a link).
func remember(dir *os.Root, name string) error {
	f, err := dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) && remembered(dir, name) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("remember the edit check: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("remember the edit check: %w", err)
	}
	return nil
}

// pruneEditChecks removes from the edit checks' folder dir what wasn't
// used (made or found: remembered touches it) for maxEditCheckAge, then the
// least recently used beyond maxEditChecks. It is best effort.
func pruneEditChecks(dir *os.Root) {
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil || len(entries) == 0 {
		return
	}
	type entry struct {
		name     string
		modified time.Time
	}
	var kept []entry
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if time.Since(info.ModTime()) > maxEditCheckAge {
			_ = dir.Remove(e.Name()) //nolint:errcheck // best effort
			continue
		}
		kept = append(kept, entry{e.Name(), info.ModTime()})
	}
	if len(kept) <= maxEditChecks {
		return
	}
	slices.SortFunc(kept, func(a, b entry) int { return b.modified.Compare(a.modified) })
	for _, e := range kept[maxEditChecks:] {
		_ = dir.Remove(e.name) //nolint:errcheck // best effort
	}
}
