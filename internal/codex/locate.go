package codex

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"
)

// inCheckout reports whether dir (absolute) is the checkout root or inside
// it, comparing paths with links resolved where they exist.
func inCheckout(repo, dir string) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	for _, root := range []string{filepath.Clean(repo), resolve(repo)} {
		for _, p := range []string{filepath.Clean(dir), resolve(dir)} {
			if rel, err := filepath.Rel(root, p); err == nil && filepath.IsLocal(rel) {
				return true
			}
		}
	}
	return false
}

// connectDaemon finds the daemon (starting it if start) and connects.
func connectDaemon(ctx context.Context, cfg Config, start bool) (*conn, string, error) {
	socket, err := daemonSocket(ctx, cfg.bin(), start)
	if err != nil {
		return nil, "", err
	}
	c, err := dial(ctx, socket)
	if err != nil {
		return nil, "", err
	}
	return c, socket, nil
}

// Expect is the new session about to be launched in dir (the checkout root
// or a folder inside it): it starts the daemon if needed, connects (the
// connection queues notifications from now on, for Follow's discovery) and
// notes the threads already loaded. The ID is "" until Follow finds the
// thread. The caller closes the session if it never follows it.
func Expect(ctx context.Context, cfg Config, dir string) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if !inCheckout(cfg.Repo, dir) {
		return Session{}, fmt.Errorf("codex: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	launched := time.Now()
	c, socket, err := connectDaemon(ctx, cfg, true)
	if err != nil {
		return Session{}, fmt.Errorf("codex: %w", err)
	}
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	ids, err := loadedThreads(rctx, c)
	cancel()
	if err != nil {
		c.close()
		return Session{}, fmt.Errorf("codex: %w", err)
	}
	snapshot := make(map[string]bool, len(ids))
	for _, id := range ids {
		snapshot[id] = true
	}
	return Session{Dir: filepath.Clean(dir), socket: socket, conn: c, snapshot: snapshot, launchedAt: launched}, nil
}

// Locate is thread id, which must have run in the checkout. It starts the
// daemon if start (resume) and doesn't check the thread is loaded (attach
// asks Loaded). Its Dir is the thread's cwd.
func Locate(ctx context.Context, cfg Config, id string, start bool) (Session, error) {
	if err := checkConfig(cfg); err != nil {
		return Session{}, err
	}
	if err := checkID(id); err != nil {
		return Session{}, fmt.Errorf("codex: %w", err)
	}
	c, socket, err := connectDaemon(ctx, cfg, start)
	if err != nil {
		return Session{}, fmt.Errorf("codex: %w", err)
	}
	defer c.close()
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	th, err := readThread(rctx, c, id)
	cancel()
	if err != nil {
		if daemonError(err, "thread not loaded") {
			return Session{}, fmt.Errorf("codex: %w: Codex's daemon has no session %s (a wrong ID, another CODEX_HOME, or a session not saved yet)", ErrUnknownSession, id)
		}
		return Session{}, fmt.Errorf("codex: %w", err)
	}
	if !inCheckout(cfg.Repo, th.CWD) {
		return Session{}, fmt.Errorf("codex: %w: session %s ran in %q, outside %q", ErrOutsideCheckout, id, th.CWD, cfg.Repo)
	}
	return Session{ID: id, Dir: filepath.Clean(th.CWD), CWD: th.CWD, Model: th.Model, socket: socket}, nil
}

// Loaded reports whether s's thread is loaded on the daemon (attach can
// follow only a loaded thread). It never starts the daemon.
func Loaded(ctx context.Context, s Session) (bool, error) {
	if s.socket == "" || s.ID == "" {
		return false, errors.New("codex: Loaded needs a located session")
	}
	c, err := dial(ctx, s.socket)
	if err != nil {
		return false, fmt.Errorf("codex: %w", err)
	}
	defer c.close()
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	ids, err := loadedThreads(rctx, c)
	if err != nil {
		return false, fmt.Errorf("codex: %w", err)
	}
	return slices.Contains(ids, s.ID), nil
}

// List is the checkout's threads, newest first: thread/list's non-subagent
// threads of every folder, page after page, kept when their cwd is in the
// checkout, until 200 of them or 20 pages (4,000 threads; reported). It
// never starts the daemon: ErrDaemonNotRunning.
func List(ctx context.Context, cfg Config) ([]Listed, error) {
	return list(ctx, cfg, "", rootSourceKinds, false)
}

// Latest is the newest interactive thread whose cwd is dir, links resolved
// (as codex resume --last picks). ErrUnknownSession when there is none. It
// starts the daemon if needed.
func Latest(ctx context.Context, cfg Config, dir string) (Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return Listed{}, err
	}
	if !inCheckout(cfg.Repo, dir) {
		return Listed{}, fmt.Errorf("codex: %w: %q is not inside %q", ErrOutsideCheckout, dir, cfg.Repo)
	}
	all, err := list(ctx, cfg, filepath.Clean(dir), interactiveSourceKinds, true)
	if err != nil {
		return Listed{}, err
	}
	if len(all) == 0 {
		return Listed{}, fmt.Errorf("codex: %w: no Codex session in %s", ErrUnknownSession, dir)
	}
	return all[0], nil
}

// list is thread/list of kinds (for cwd, its links resolved or not, or
// every folder for ""), keeping the checkout's non-ephemeral threads,
// newest first. Listed threads have threadSource null: it isn't filtered
// on.
func list(ctx context.Context, cfg Config, cwd string, kinds []string, start bool) ([]Listed, error) {
	if err := checkConfig(cfg); err != nil {
		return nil, err
	}
	c, _, err := connectDaemon(ctx, cfg, start)
	if err != nil {
		return nil, fmt.Errorf("codex: %w", err)
	}
	defer c.close()
	var cwds []string
	if cwd != "" {
		cwds = []string{cwd}
		if r := resolve(cwd); r != cwd {
			cwds = append(cwds, r)
		}
	}
	var out []Listed
	cursor := ""
	for page := 0; ; page++ {
		if page == maxListPages {
			cfg.report(fmt.Sprintf("Codex: listed the newest %d threads of every folder only; older sessions of this checkout aren't shown", maxListPages*listLimit))
			break
		}
		rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		threads, next, err := listThreads(rctx, c, cwds, kinds, cursor)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("codex: %w", err)
		}
		for _, th := range threads {
			if th.Ephemeral || !inCheckout(cfg.Repo, th.CWD) || (cwd != "" && resolve(th.CWD) != resolve(cwd)) {
				continue
			}
			out = append(out, Listed{ID: th.ID, Dir: th.CWD, Updated: time.Unix(th.UpdatedAt, 0), Name: th.Name})
		}
		if next == "" || len(out) >= listLimit {
			break
		}
		cursor = next
	}
	slices.SortStableFunc(out, func(a, b Listed) int { return b.Updated.Compare(a.Updated) })
	return out, nil
}

// maxListPages bounds the thread/list pages list reads (listLimit threads
// each): it stops at listLimit of the checkout's threads or this many pages.
const maxListPages = 20
