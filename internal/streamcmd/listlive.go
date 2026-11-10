package streamcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
	"github.com/entireio/entire-stream/internal/sessionsource"
)

// runListLive is `entire stream list --live [--touching [paths...]]
// [--json]`: the repo's live sessions in Entire, from entire-api's list
// route, optionally only those that edited paths (relative to this folder,
// or with none, the files changed in the working tree). It writes nothing
// in the checkout. Every server value the table shows is stripped of what
// could change how it reads; --json prints the items as the server sent
// them.
func runListLive(ctx context.Context, o listOptions, paths []string, out, errout io.Writer) error {
	if len(paths) > 0 && !o.touching {
		return fmt.Errorf("unexpected arguments %q (paths go with --touching)", paths)
	}
	for _, p := range paths {
		if strings.HasPrefix(p, "-") {
			return fmt.Errorf("%q after the paths: flags go before them (a path starting with - is written ./%s)", p, p)
		}
	}
	project, err := resolveCheckout(ctx, ".")
	if err != nil {
		return fmt.Errorf("resolve checkout: %w", err)
	}
	var touching []string
	if o.touching {
		if touching, err = touchingPaths(ctx, project.Repo, paths, errout); err != nil {
			return err
		}
		if len(touching) == 0 {
			_, err := fmt.Fprintln(out, "no files changed in the working tree; name the paths after --touching")
			return writeErr(err)
		}
	}
	client := livestream.NewClient(livestream.Config{Credentials: newCredentials(o.streamOptions, project.Repo)})
	defer client.Close()
	sessions, err := client.LiveSessions(ctx, touching)
	if err != nil {
		return fmt.Errorf("list live sessions: %s", strip(err.Error()))
	}
	if o.json {
		raw := make([]json.RawMessage, len(sessions))
		for i, s := range sessions {
			raw[i] = s.Raw
		}
		return writeErr(json.NewEncoder(out).Encode(map[string]any{"sessions": raw}))
	}
	if len(sessions) == 0 {
		_, err := fmt.Fprintln(out, "no live sessions")
		return writeErr(err)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, s := range sessions {
		row := []string{column(s.SessionID), column(s.Agent), ownerName(s.Owner), ago(time.Since(s.LastEventAt))}
		if o.touching {
			cleaned := make([]string, len(s.Touching))
			for i, p := range s.Touching {
				cleaned[i] = column(p)
			}
			row = append(row, strings.Join(cleaned, ", "))
		}
		fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	return writeErr(w.Flush())
}

// column is server value s as a table column: cleaned, and "-" when that
// leaves nothing.
func column(s string) string {
	if s = strings.TrimSpace(clean(s)); s != "" {
		return s
	}
	return "-"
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
	for _, base := range []string{p, filepath.Join(resolved(filepath.Dir(p)), filepath.Base(p))} {
		for _, root := range []string{repo, resolved(repo)} {
			if rel, err := filepath.Rel(root, base); err == nil && rel != "." && filepath.IsLocal(rel) {
				return filepath.ToSlash(rel), true
			}
		}
	}
	return "", false
}

// changedPaths is the files changed in repo's working tree (git status:
// modified, added, deleted, renamed to, untracked), relative to its root
// and slash-separated, as git spells them.
func changedPaths(ctx context.Context, repo string) ([]string, error) {
	data, err := gitCmd(ctx, repo, "status", "--porcelain=v1", "-z", "--untracked-files=all")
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
