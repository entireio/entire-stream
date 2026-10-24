// Command codex-capture records what Codex's app-server daemon sends while
// the user runs one short real Codex session beside it, keeps the session's
// history and rollout file, and writes an analysis (report.md) answering the
// four questions the Codex stream design depends on: does the daemon tell a
// non-subscribed client about a TUI's thread, do item IDs agree between live,
// history and rollout, how do the two encodings of an item differ, and when
// is a new thread readable. It is a developer tool, not shipped.
//
//	go run ./tools/codex-capture -out ~/codex-capture
//
// It keeps two connections to the daemon: an observer that never subscribes
// or polls, and a subscriber that polls thread/loaded/list and subscribes
// each new thread once it is readable and loaded. Ctrl-C collects each
// thread's history and rollout and writes the report.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	pollEvery    = 500 * time.Millisecond
	readyTimeout = 10 * time.Minute
	callTimeout  = 10 * time.Second
	maxToolErrs  = 1000
)

func main() {
	out := flag.String("out", "", "folder for the capture (required; outside this git checkout, empty or not yet existing)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, *out)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "codex-capture:", err)
		os.Exit(1)
	}
}

// capturer is one run's state: the recorded files, the connections and the
// threads noticed.
type capturer struct {
	out       string
	obs, sub  *codexConn
	startedAt time.Time

	mu       sync.Mutex
	msgs     *os.File
	events   *os.File
	writeErr error
	toolErrs []string
	lastErr  string
	// lastThreadErr is the last error line printed per thread.
	lastThreadErr map[string]string
	preloaded     map[string]bool
	threads       map[string]*threadState
	order         []string
	stopped       bool
	closing       bool // the tool is closing the connections itself
	wg            sync.WaitGroup
}

type threadState struct {
	valid      bool
	subscribed bool
}

func run(ctx context.Context, out string) error {
	out, err := checkOut(ctx, out)
	if err != nil {
		return err
	}
	c := &capturer{out: out, preloaded: map[string]bool{}, threads: map[string]*threadState{}, lastThreadErr: map[string]string{}, startedAt: time.Now()}
	if c.msgs, err = createFile(filepath.Join(out, "messages.jsonl")); err != nil {
		return err
	}
	if c.events, err = createFile(filepath.Join(out, "threads.jsonl")); err != nil {
		return err
	}
	info, err := codexDaemon(ctx)
	if err != nil {
		return err
	}
	header := fmt.Sprintf("Codex CLI %s, app-server %s, socket %s", info.CLIVersion, info.AppServerVersion, info.SocketPath)
	fmt.Fprintln(os.Stdout, header)
	if c.obs, err = c.connect(ctx, info.SocketPath, connObserver); err != nil {
		return err
	}
	if c.sub, err = c.connect(ctx, info.SocketPath, connSubscriber); err != nil {
		c.obs.close()
		return err
	}
	if err := c.snapshot(ctx); err != nil {
		c.obs.close()
		c.sub.close()
		return err
	}
	fmt.Fprintln(os.Stdout, "Ready. In another terminal, in a scratch folder, start `codex`. Send a short first prompt "+
		"(e.g. `hi`), wait until this window says `subscribed`, then send the real prompt. Exit Codex, then press Ctrl-C here.")
	c.noticeLoop(ctx)

	// A second Ctrl-C now kills the tool instead of waiting for collection.
	signal.Reset(os.Interrupt, syscall.SIGTERM)
	fmt.Fprintln(os.Stdout, "collecting history and rollout (up to a minute; Ctrl-C again to abort)")
	c.mu.Lock()
	c.stopped = true // no new followers after this
	c.mu.Unlock()
	c.wg.Wait()
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
	defer cancel()
	c.collect(cctx)
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	c.obs.close()
	c.sub.close()
	return c.finish(header)
}

// checkOut validates -out and creates it (0700).
func checkOut(ctx context.Context, out string) (string, error) {
	if out == "" {
		return "", errors.New("-out DIR is required")
	}
	abs, err := filepath.Abs(out)
	if err != nil {
		return "", fmt.Errorf("-out: %w", err)
	}
	if top, err := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel").Output(); err == nil {
		root := resolve(strings.TrimSpace(string(top)))
		if rel, err := filepath.Rel(root, resolve(abs)); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("-out %s is inside the git checkout %s: the capture holds your prompts and paths", abs, root)
		}
	}
	entries, err := os.ReadDir(abs)
	switch {
	case err == nil && len(entries) > 0:
		return "", fmt.Errorf("-out %s is not empty", abs)
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return "", fmt.Errorf("-out: %w", err)
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return "", fmt.Errorf("-out: %w", err)
	}
	return abs, nil
}

// resolve follows symlinks in the longest existing prefix of p (so a path
// under /tmp compares equal to one under /private/tmp).
func resolve(p string) string {
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r
	}
	parent := filepath.Dir(p)
	if parent == p {
		return p
	}
	return filepath.Join(resolve(parent), filepath.Base(p))
}

func createFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // a file in the folder the user named
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", path, err)
	}
	return f, nil
}

// connect dials and initializes one connection; every message it receives is
// recorded, and thread/started notifications are noticed.
func (c *capturer) connect(ctx context.Context, sock, name string) (*codexConn, error) {
	conn, err := dialCodex(ctx, sock, func(raw []byte, m rpcMsg) { c.onMessage(ctx, name, raw, m) })
	if err != nil {
		return nil, err
	}
	go func() {
		<-conn.done
		c.mu.Lock()
		closing := c.closing
		c.mu.Unlock()
		if !closing {
			c.toolError(fmt.Sprintf("%s connection ended: %v", name, conn.err))
		}
	}()
	if err := conn.initialize(ctx); err != nil {
		conn.close()
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return conn, nil
}

func (c *capturer) onMessage(ctx context.Context, conn string, raw []byte, m rpcMsg) {
	var msg bytes.Buffer
	if json.Compact(&msg, raw) != nil {
		msg.Reset()
		msg.Write(encodeJSON(string(raw))) // unreachable: the read loop passes only decodable JSON
	}
	c.write(c.msgs, fmt.Sprintf(`{"at":%d,"conn":%q,"seq":%d,"msg":%s}`+"\n", time.Now().UnixMilli(), conn, m.seq, msg.String()))
	if m.Method == methodStarted {
		var p struct {
			Thread struct {
				ID string `json:"id"`
			} `json:"thread"`
		}
		decodeLenient(m.Params, &p)
		if p.Thread.ID != "" {
			c.notice(ctx, p.Thread.ID, "started-notification")
		}
	}
}

func (c *capturer) write(f *os.File, line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := f.WriteString(line); err != nil && c.writeErr == nil {
		c.writeErr = err
		fmt.Fprintln(os.Stderr, "codex-capture: write:", err)
	}
}

// event records one thread event and prints it.
func (c *capturer) event(thread, ev string, detail any) {
	e := map[string]any{"at": time.Now().UnixMilli(), "thread": thread, "event": ev}
	if detail != nil {
		e["detail"] = detail
	}
	c.write(c.events, string(encodeJSON(e))+"\n")
	line := fmt.Sprintf("thread %s: %s", thread, ev)
	if s, ok := detail.(string); ok {
		line += ": " + s
	}
	if ev == evSubscribing {
		// Printed once per thread; retries record it but stay quiet.
		c.mu.Lock()
		_, again := c.lastThreadErr[thread+"/"+ev]
		c.lastThreadErr[thread+"/"+ev] = line
		c.mu.Unlock()
		if again {
			return
		}
	}
	if ev == evReadError || ev == evSubscribeError {
		// Retries repeat every 500 ms: print an error only when it changes,
		// so `subscribed` stays visible.
		c.mu.Lock()
		repeat := c.lastThreadErr[thread] == line
		c.lastThreadErr[thread] = line
		c.mu.Unlock()
		if repeat {
			return
		}
	}
	fmt.Fprintln(os.Stdout, line)
}

// toolError prints and keeps an error that belongs to no thread; repeats of
// the last one are counted but not printed again.
func (c *capturer) toolError(msg string) {
	c.mu.Lock()
	repeat := msg == c.lastErr
	c.lastErr = msg
	if len(c.toolErrs) < maxToolErrs {
		c.toolErrs = append(c.toolErrs, fmt.Sprintf("+%d ms: %s", time.Since(c.startedAt).Milliseconds(), msg))
	}
	c.mu.Unlock()
	if !repeat {
		fmt.Fprintln(os.Stderr, "codex-capture:", msg)
	}
}

// snapshot records the threads loaded before the capture, which it ignores.
func (c *capturer) snapshot(ctx context.Context) error {
	ids, err := loadedList(ctx, c.sub)
	if err != nil {
		return fmt.Errorf("the loaded-thread snapshot: %w", err)
	}
	c.mu.Lock()
	for _, id := range ids {
		c.preloaded[id] = true
	}
	c.mu.Unlock()
	if len(ids) > 0 {
		fmt.Fprintf(os.Stdout, "Ignoring %d thread(s) already loaded.\n", len(ids))
	}
	return nil
}

// loadedList is every page of thread/loaded/list.
func loadedList(ctx context.Context, conn *codexConn) ([]string, error) {
	var ids []string
	var cursor *string
	for range 1000 {
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		res, err := conn.call(cctx, "thread/loaded/list", map[string]any{"cursor": cursor})
		cancel()
		if err != nil {
			return nil, err
		}
		var r struct {
			Data       []string `json:"data"`
			NextCursor *string  `json:"nextCursor"`
		}
		decodeLenient(res, &r)
		ids = append(ids, r.Data...)
		if r.NextCursor == nil || *r.NextCursor == "" || (cursor != nil && *cursor == *r.NextCursor) {
			return ids, nil
		}
		cursor = r.NextCursor
	}
	return ids, nil
}

// noticeLoop polls thread/loaded/list on the subscriber until ctx ends.
func (c *capturer) noticeLoop(ctx context.Context) {
	t := time.NewTicker(pollEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ids, err := loadedList(ctx, c.sub)
		if err != nil {
			if ctx.Err() == nil {
				c.toolError("thread/loaded/list: " + err.Error())
			}
			continue
		}
		for _, id := range ids {
			c.notice(ctx, id, evLoadedList)
		}
	}
}

// notice records a thread the first time it is seen and starts following it.
func (c *capturer) notice(ctx context.Context, id, how string) {
	c.mu.Lock()
	if c.preloaded[id] || c.threads[id] != nil {
		c.mu.Unlock()
		return
	}
	st := &threadState{valid: validThreadID.MatchString(id)}
	c.threads[id] = st
	c.order = append(c.order, id)
	follow := st.valid && !c.stopped
	if follow {
		c.wg.Add(1)
	}
	c.mu.Unlock()
	c.event(id, how, nil)
	if !st.valid {
		c.toolError(fmt.Sprintf("thread ID %q is not a UUID: not followed or collected", id))
		return
	}
	if follow {
		go func() {
			defer c.wg.Done()
			c.followReadiness(ctx, id, st)
		}()
	}
}

// followReadiness reads the thread until it is readable, then subscribes it
// once it is loaded.
func (c *capturer) followReadiness(ctx context.Context, id string, st *threadState) {
	deadline := time.Now().Add(readyTimeout)
	for {
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		res, err := c.sub.call(cctx, "thread/read", map[string]any{fieldThreadID: id, "includeTurns": false})
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			var r struct {
				Thread json.RawMessage `json:"thread"`
			}
			decodeLenient(res, &r)
			c.event(id, evReadable, r.Thread)
			break
		}
		c.event(id, evReadError, err.Error())
		if time.Now().After(deadline) {
			c.toolError(fmt.Sprintf("thread %s: not readable after %s, giving up", id, readyTimeout))
			return
		}
		if !sleep(ctx, pollEvery) {
			return
		}
	}
	c.subscribe(ctx, id, st)
}

// subscribe sends thread/resume while the thread is loaded, retrying.
func (c *capturer) subscribe(ctx context.Context, id string, st *threadState) {
	waiting := false
	for {
		ids, err := loadedList(ctx, c.sub)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			c.toolError("thread/loaded/list: " + err.Error())
		case !slices.Contains(ids, id):
			if !waiting {
				fmt.Fprintf(os.Stdout, "thread %s: not loaded; waiting to subscribe\n", id)
				waiting = true
			}
		default:
			c.event(id, evSubscribing, nil)
			cctx, cancel := context.WithTimeout(ctx, callTimeout)
			_, err := c.sub.call(cctx, "thread/resume", map[string]any{fieldThreadID: id, "excludeTurns": true})
			cancel()
			if err == nil {
				c.mu.Lock()
				st.subscribed = true
				c.mu.Unlock()
				c.event(id, evSubscribed, nil)
				return
			}
			c.event(id, evSubscribeError, err.Error())
		}
		if !sleep(ctx, pollEvery) {
			return
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// collect saves each thread's history and rollout and unsubscribes it.
func (c *capturer) collect(ctx context.Context) {
	c.mu.Lock()
	ids := slices.Clone(c.order)
	c.mu.Unlock()
	for _, id := range ids {
		c.mu.Lock()
		st := *c.threads[id]
		c.mu.Unlock()
		if !st.valid {
			continue
		}
		if err := c.saveHistory(ctx, id); err != nil {
			c.toolError(fmt.Sprintf("thread %s: history: %v", id, err))
		}
		if err := c.saveRollout(ctx, id); err != nil {
			c.toolError(fmt.Sprintf("thread %s: rollout: %v", id, err))
		}
		if st.subscribed {
			cctx, cancel := context.WithTimeout(ctx, callTimeout)
			if _, err := c.sub.call(cctx, "thread/unsubscribe", map[string]any{fieldThreadID: id}); err != nil {
				c.toolError(fmt.Sprintf("thread %s: unsubscribe: %v", id, err))
			}
			cancel()
		}
	}
}

// saveHistory pages thread/turns/list (full items, oldest first) into
// history-<id>.json; the pages read before an error are still saved.
func (c *capturer) saveHistory(ctx context.Context, id string) error {
	var pages []json.RawMessage
	var cursor *string
	var callErr error
	for range 10000 {
		cctx, cancel := context.WithTimeout(ctx, callTimeout)
		res, err := c.sub.call(cctx, "thread/turns/list", map[string]any{
			fieldThreadID: id, "itemsView": "full", "sortDirection": "asc", "limit": 10, "cursor": cursor,
		})
		cancel()
		if err != nil {
			callErr = err
			break
		}
		pages = append(pages, res)
		var r struct {
			NextCursor *string `json:"nextCursor"`
		}
		decodeLenient(res, &r)
		if r.NextCursor == nil || *r.NextCursor == "" || (cursor != nil && *cursor == *r.NextCursor) {
			break
		}
		cursor = r.NextCursor
	}
	if len(pages) > 0 {
		b, err := json.Marshal(map[string]any{"pages": pages})
		if err != nil {
			return fmt.Errorf("encode: %w", err)
		}
		if err := writeFile(filepath.Join(c.out, "history-"+id+".json"), b); err != nil {
			return err
		}
	}
	return callErr
}

// saveRollout copies the thread's rollout file to rollout-<id>.jsonl: the
// path thread/read reports, else the file found under $CODEX_HOME/sessions.
func (c *capturer) saveRollout(ctx context.Context, id string) error {
	cctx, cancel := context.WithTimeout(ctx, callTimeout)
	th, _, err := readThread(cctx, c.sub, id)
	cancel()
	if err != nil {
		c.toolError(fmt.Sprintf("thread %s: thread/read: %v", id, err))
	}
	src := th.Path
	if src == "" {
		if src, err = findRollout(id); err != nil {
			return err
		}
	}
	in, err := os.Open(src) //nolint:gosec // the rollout path the daemon reported or the UUID-named session file
	if err != nil {
		return fmt.Errorf("open %s: %w", src, err)
	}
	defer in.Close()
	out, err := createFile(filepath.Join(c.out, "rollout-"+id+".jsonl"))
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close() //nolint:gosec // the copy error is the one reported
		return fmt.Errorf("copy %s: %w", src, err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("copy %s: %w", src, err)
	}
	fmt.Fprintf(os.Stdout, "thread %s: rollout copied from %s\n", id, src)
	return nil
}

// findRollout is $CODEX_HOME/sessions/*/*/*/rollout-*-<id>.jsonl.
func findRollout(id string) (string, error) {
	home := os.Getenv("CODEX_HOME")
	if home == "" {
		h, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("no path from thread/read and no home folder: %w", err)
		}
		home = filepath.Join(h, ".codex")
	}
	matches, err := filepath.Glob(filepath.Join(home, "sessions", "*", "*", "*", "rollout-*-"+id+".jsonl"))
	if err != nil {
		return "", fmt.Errorf("glob: %w", err)
	}
	if len(matches) == 0 {
		return "", fmt.Errorf("no path from thread/read and no rollout-*-%s.jsonl under %s/sessions", id, home)
	}
	return matches[0], nil
}

func writeFile(path string, data []byte) error {
	f, err := createFile(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close() //nolint:gosec // the write error is the one reported
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// finish closes the recordings, analyzes them and writes report.md.
func (c *capturer) finish(header string) error {
	c.mu.Lock()
	for _, f := range []*os.File{c.msgs, c.events} {
		if err := f.Close(); err != nil && c.writeErr == nil {
			c.writeErr = err
		}
	}
	errs := slices.Clone(c.toolErrs)
	writeErr := c.writeErr
	c.mu.Unlock()
	rep, err := analyze(c.out)
	if err != nil {
		rep = "# Codex capture report\n\nThe analysis failed: " + err.Error() + "\n"
	}
	var b strings.Builder
	b.WriteString(rep)
	fmt.Fprintf(&b, "\n## Capture\n\n- %s\n", header)
	if writeErr != nil {
		fmt.Fprintf(&b, "- writing the recordings failed: %v (they are incomplete)\n", writeErr)
	}
	if len(errs) > 0 {
		b.WriteString("\n## Tool errors\n\n")
		for _, e := range errs {
			fmt.Fprintf(&b, "- %s\n", e)
		}
	}
	report := b.String()
	fmt.Fprint(os.Stdout, "\n"+report)
	if err := writeFile(filepath.Join(c.out, "report.md"), []byte(report)); err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "\nWrote %s\n", filepath.Join(c.out, "report.md"))
	return nil
}
