package agentrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// ListLiveOptions are `entire stream list --live`'s flags.
type ListLiveOptions struct {
	Options // --context

	Touching, JSON bool
}

// ListLive is `entire stream list --live [--touching [paths...]]
// [--json]`: the repo's live sessions in Entire, from entire-api's list
// route, optionally only those that edited paths (relative to this folder,
// or with none, the files changed in the working tree). It writes nothing
// in the checkout. Every server value the table shows is stripped of what
// could change how it reads; --json prints the items as the server sent
// them.
func ListLive(ctx context.Context, o ListLiveOptions, paths []string, out, errout io.Writer) error {
	if len(paths) > 0 && !o.Touching {
		return fmt.Errorf("unexpected arguments %q (paths go with --touching)", paths)
	}
	project, err := ResolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	var touching []string
	if o.Touching {
		if touching, err = touchingPaths(ctx, project.Repo, paths, errout); err != nil {
			return err
		}
		if len(touching) == 0 {
			fmt.Fprintln(errout, "no files changed in the working tree; name the paths after --touching")
			if o.JSON {
				return writeListErr(writeLiveJSON(out, nil, marks{}, nil))
			}
			return nil
		}
	}
	creds := newCredentials(o.Options, project.Repo)
	client := livestream.NewClient(livestream.Config{Credentials: creds})
	defer client.Close()
	sessions, err := client.LiveSessions(ctx, touching)
	if err != nil {
		return fmt.Errorf("list live sessions: %s", strip(err.Error()))
	}
	m := marks{self: selfSessions(ctx, project, sessions, os.Getenv(SelfEnv))}
	if id, ok, err := creds.AccountID(ctx); err == nil && ok {
		m.account = id
	}
	hosts, err := Hosts()
	if err != nil {
		fmt.Fprintf(errout, "this machine's console sessions: %v\n", err)
	}
	if o.JSON {
		return writeListErr(writeLiveJSON(out, sessions, m, hosts))
	}
	if len(sessions) == 0 {
		_, err := fmt.Fprintln(out, "no live sessions")
		return writeListErr(errors.Join(err, writeHosts(out, hosts)))
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	header := []string{"SESSION", "AGENT", "OWNER", "LAST EVENT"}
	if o.Touching {
		header = append(header, "TOUCHING")
	}
	header = append(header, "TASK")
	fmt.Fprintln(w, strings.Join(header, "\t"))
	for _, s := range sessions {
		last := "-"
		if !s.LastEventAt.IsZero() {
			last = ago(time.Since(s.LastEventAt))
		}
		owner := ownerName(s.Owner)
		if m.you(s) {
			owner += " (you)"
		}
		row := []string{column(s.SessionID), column(s.Agent), owner, last}
		if o.Touching {
			cleaned := make([]string, len(s.Touching))
			for i, p := range s.Touching {
				cleaned[i] = column(p)
			}
			row = append(row, strings.Join(cleaned, ", "))
		}
		t := task(s.FirstPrompt)
		if m.isSelf(s) {
			t = "(this session) " + t
		}
		row = append(row, t)
		fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	return writeListErr(errors.Join(w.Flush(), writeHosts(out, hosts)))
}

// writeHosts lists the console sessions running on this machine (their
// hosts), attached or not, with how to reattach; nothing when none runs.
func writeHosts(out io.Writer, hosts []HostEntry) error {
	if len(hosts) == 0 {
		return nil
	}
	fmt.Fprint(out, "\nRunning on this machine:\n")
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SESSION\tAGENT\tCHECKOUT\tTERMINALS\tREATTACH")
	for _, e := range hosts {
		n := "detached"
		if e.Terminals > 0 {
			n = strconv.Itoa(e.Terminals)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\tentire stream %s\n", column(e.Session), column(e.Agent), column(e.Checkout), n, column(e.Ref()))
	}
	return w.Flush() //nolint:wrapcheck // writeListErr says what failed
}

// listedHost is a host in list --live --json: its entry without the
// socket's path.
type listedHost struct {
	Session   string    `json:"session"`
	Agent     string    `json:"agent"`
	Program   string    `json:"program"`
	Checkout  string    `json:"checkout"`
	PID       int       `json:"pid"`
	Machine   string    `json:"machine"`
	Started   time.Time `json:"started"`
	Terminals int       `json:"terminals"`
	Reattach  string    `json:"reattach"`
}

// marks is what list --live adds to the server's sessions: which are the
// caller's own session (self, by ID) and the caller's account, whose
// sessions are "you".
type marks struct {
	self    map[string]bool
	account string
}

// isSelf reports whether s is the caller's own session: its ID is one a run
// in this checkout streams, and, when the caller's account is known, the
// caller owns it. The owner check matters because the server gives a session
// ID to whoever opens it first: a teammate who opened a session under the ID
// a local run resumes would otherwise be marked self, and the guide tells
// agents to leave self out.
func (m marks) isSelf(s livestream.LiveSession) bool {
	return m.self[s.SessionID] && (m.account == "" || m.you(s))
}

// you reports whether s is owned by the caller's account.
func (m marks) you(s livestream.LiveSession) bool {
	return m.account != "" && s.Owner != nil && s.Owner.Identity.AccountID == m.account
}

// writeLiveJSON prints sessions as the server sent them, {"sessions":[…]},
// each with "self": true when it is the caller's own session and "you":
// true when the caller's account owns it (keys of those names the server
// sent are dropped), with every character that could change how a terminal shows it
// (sessionsource.MisleadingRune: bidi overrides, zero-width ones, line
// separators, controls JSON leaves raw) and invalid UTF-8 escaped as
// \uXXXX: the same JSON, which shows as it is.
func writeLiveJSON(out io.Writer, sessions []livestream.LiveSession, m marks, hosts []HostEntry) error {
	raw := make([]json.RawMessage, len(sessions))
	for i, s := range sessions {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(s.Raw, &fields); err != nil {
			return err //nolint:wrapcheck // writeErr says what failed
		}
		delete(fields, "self")
		delete(fields, "you")
		if m.isSelf(s) {
			fields["self"] = json.RawMessage("true")
		}
		if m.you(s) {
			fields["you"] = json.RawMessage("true")
		}
		b, err := json.Marshal(fields)
		if err != nil {
			return err //nolint:wrapcheck // as above
		}
		raw[i] = b
	}
	doc := map[string]any{"sessions": raw}
	if len(hosts) > 0 {
		listed := make([]listedHost, 0, len(hosts))
		for _, e := range hosts {
			listed = append(listed, listedHost{Session: e.Session, Agent: e.Agent, Program: e.Program, Checkout: e.Checkout, PID: e.PID,
				Machine: e.Machine, Started: e.Started, Terminals: e.Terminals, Reattach: "entire stream " + e.Ref()})
		}
		doc["hosts"] = listed
	}
	data, err := json.Marshal(doc)
	if err != nil {
		return err //nolint:wrapcheck // writeErr says what failed
	}
	var b bytes.Buffer
	for len(data) > 0 {
		r, n := utf8.DecodeRune(data)
		switch {
		case r == utf8.RuneError && n == 1:
			b.WriteString(`\ufffd`)
		case sessionsource.MisleadingRune(r):
			// Only inside strings: JSON's own whitespace is ASCII.
			if r1, r2 := utf16.EncodeRune(r); r1 != utf8.RuneError {
				fmt.Fprintf(&b, `\u%04x\u%04x`, r1, r2)
			} else {
				fmt.Fprintf(&b, `\u%04x`, r)
			}
		default:
			b.Write(data[:n])
		}
		data = data[n:]
	}
	b.WriteByte('\n')
	_, err = out.Write(b.Bytes())
	return err //nolint:wrapcheck // writeErr says what failed
}

// column is server value s as a table column: cleaned, and "-" when that
// leaves nothing.
func column(s string) string {
	if s = strings.TrimSpace(clean(s)); s != "" {
		return s
	}
	return "-"
}

// maxTaskRunes cuts the TASK column, the session's first prompt, in runes.
const maxTaskRunes = 60

// task is a session's first prompt as the TASK column: on one line (its
// whitespace runs, newlines included, made single spaces), stripped, and
// cut to maxTaskRunes with "…"; "-" when there is none.
func task(prompt string) string {
	s := strip(strings.Join(strings.Fields(prompt), " "))
	if s == "" {
		return "-"
	}
	if r := []rune(s); len(r) > maxTaskRunes {
		return strings.TrimSpace(string(r[:maxTaskRunes-1])) + "…"
	}
	return s
}

// maxShownValue cuts each server value the list shows, in bytes.
const maxShownValue = 120

// clean is s stripped and cut to maxShownValue bytes on a rune boundary.
func clean(s string) string {
	s = strip(s)
	if len(s) <= maxShownValue {
		return s
	}
	n := maxShownValue
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// strip drops from s what could change how a line reads where it is shown
// (the terminal) or hide part of it: the characters entire-api refuses in a
// path (sessionsource.MisleadingRune) and invalid UTF-8.
func strip(s string) string {
	return strings.Map(func(r rune) rune {
		if sessionsource.MisleadingRune(r) || r == utf8.RuneError {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
}

// ownerName is a live session's owner as the list shows it: the login,
// else the label.
func ownerName(o *livestream.LiveOwner) string {
	switch {
	case o == nil:
		return "-"
	case o.Login != nil && *o.Login != "":
		return column(*o.Login)
	}
	return column(o.Label)
}

// ago is d, rounded down, as "5m ago".
func ago(d time.Duration) string {
	switch d = max(d, 0); {
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	}
	return fmt.Sprintf("%dh ago", int(d.Hours()))
}

// touchingPaths is the paths to ask about, as files.edited sends them
// (relative to the checkout root, slash-separated, NFC: the server compares
// them exactly), each once: the paths given (relative to this folder, or
// absolute), each inside the checkout and one entire-api keeps, else an
// error; or with none, the files changed in the working tree, those
// entire-api wouldn't keep left out. At most livestream.MaxTouching: more
// changed files are cut, which is said on errout; more paths given are
// refused.
func touchingPaths(ctx context.Context, repo string, given []string, errout io.Writer) ([]string, error) {
	var out []string
	if len(given) == 0 {
		changed, err := changedPaths(ctx, repo)
		if err != nil {
			return nil, err
		}
		for _, p := range changed {
			rel, ok := sessionsource.EditedPath(p)
			switch {
			case !ok:
				fmt.Fprintf(errout, "leaving out %q: not a path Entire keeps\n", strip(p))
			case !slices.Contains(out, rel):
				out = append(out, rel)
			}
		}
		if len(out) > livestream.MaxTouching {
			fmt.Fprintf(errout, "%d files changed; asking about the first %d\n", len(out), livestream.MaxTouching)
			out = out[:livestream.MaxTouching]
		}
		return out, nil
	}
	if len(given) > livestream.MaxTouching {
		return nil, fmt.Errorf("%d paths given; at most %d", len(given), livestream.MaxTouching)
	}
	wd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("the current folder: %w", err)
	}
	for _, p := range given {
		rel, ok := checkoutPath(repo, wd, p)
		if !ok {
			return nil, fmt.Errorf("%q is not a file in the checkout %s", p, repo)
		}
		abs := p
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(wd, p)
		}
		if info, err := os.Stat(abs); err == nil && info.IsDir() {
			fmt.Fprintf(errout, "%q is a folder: only the paths of files match, not what is in it\n", strip(p))
		}
		if rel, ok = sessionsource.EditedPath(rel); !ok {
			return nil, fmt.Errorf("%q is not a path Entire keeps", strip(p))
		}
		if !slices.Contains(out, rel) {
			out = append(out, rel)
		}
	}
	return out, nil
}

// checkoutPath is p (relative to wd, or absolute) relative to checkout
// root repo, slash-separated; false outside it or at its root. p's folder
// is tried as given and resolved, against the root as given and resolved
// (the file itself need not exist: another session may have removed it).
func checkoutPath(repo, wd, p string) (string, bool) {
	if !filepath.IsAbs(p) {
		p = filepath.Join(wd, p)
	}
	p = filepath.Clean(p)
	for _, base := range []string{p, filepath.Join(Resolved(filepath.Dir(p)), filepath.Base(p))} {
		for _, root := range []string{repo, Resolved(repo)} {
			if rel, err := filepath.Rel(root, base); err == nil && rel != "." && filepath.IsLocal(rel) {
				return filepath.ToSlash(rel), true
			}
		}
	}
	return "", false
}

// gitStatusWait bounds the git status of list --live --touching: a large
// working tree takes a while (a variable for tests).
var gitStatusWait = 30 * time.Second

// changedPaths is the files changed in repo's working tree (git status:
// modified, added, deleted, renamed to, untracked), relative to its root
// and slash-separated, as git spells them. git status runs without its
// optional locks: it never takes the index lock (another session's git
// commit would fail on it) nor refreshes the index.
func changedPaths(ctx context.Context, repo string) ([]string, error) {
	data, err := gitCmdWithin(ctx, gitStatusWait, repo, "--no-optional-locks", "status", "--porcelain=v1", "-z", "--untracked-files=all")
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("git status gave no answer within %v; name the paths after --touching", gitStatusWait)
	}
	if err != nil {
		return nil, fmt.Errorf("the working tree's changes: %w", err)
	}
	var paths []string
	fields := bytes.Split(bytes.TrimSuffix(data, []byte{0}), []byte{0})
	for i := 0; i < len(fields); i++ {
		f := fields[i]
		if len(f) < 4 {
			continue
		}
		paths = append(paths, string(f[3:]))
		if bytes.ContainsAny(f[:2], "RC") {
			i++ // the path it was renamed or copied from
		}
	}
	return paths, nil
}

// writeListErr is err, a failed write of the list, said so.
func writeListErr(err error) error {
	if err != nil {
		return fmt.Errorf("write the list: %w", err)
	}
	return nil
}
