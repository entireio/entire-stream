package agentrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// ConsoleDir holds a console session's state: <id>.json.
const ConsoleDir = StateDir + "/console"

// consoleState is what a console host keeps across restarts.
type consoleState struct {
	LastSeq int64  `json:"lastSeq"`       // the last web prompt written to the agent
	PID     int    `json:"pid,omitempty"` // the host's
	Machine string `json:"machine,omitempty"`
	Running bool   `json:"running"`          // false once the host ended cleanly
	NoWeb   bool   `json:"noWeb,omitempty"`  // run with --no-web: a resume keeps it
	Socket  string `json:"socket,omitempty"` // PR 2: where its terminals connect
}

func readConsoleState(repo, id string) (consoleState, error) {
	var st consoleState
	dir, err := openStateDir(repo, ConsoleDir)
	if err != nil {
		return st, err
	}
	defer dir.Close()
	data, err := dir.ReadFile(id + ".json")
	if errors.Is(err, fs.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, fmt.Errorf("read the console state: %w", err)
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return st, fmt.Errorf("read the console state: %w", err)
	}
	return st, nil
}

// consoleStateMu serializes the console state's read-modify-writes: the
// deliverer saves seqs while the host's loop saves the running flag.
var consoleStateMu sync.Mutex

// updateConsoleState changes id's state with change and saves it.
func updateConsoleState(repo, id string, change func(*consoleState)) error {
	consoleStateMu.Lock()
	defer consoleStateMu.Unlock()
	st, err := readConsoleState(repo, id)
	if err != nil {
		return err
	}
	change(&st)
	return writeConsoleState(repo, id, st)
}

// writeConsoleState replaces id's state durably: written, synced, renamed.
func writeConsoleState(repo, id string, st consoleState) error {
	dir, err := openStateDir(repo, ConsoleDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("encode the console state: %w", err)
	}
	tmp := id + ".json.tmp"
	f, err := dir.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write the console state: %w", err)
	}
	_, werr := f.Write(data)
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return fmt.Errorf("write the console state: %w", err)
	}
	if err := dir.Rename(tmp, id+".json"); err != nil {
		return fmt.Errorf("write the console state: %w", err)
	}
	return nil
}

// acker is the ack call (a *livestream.Client).
type acker interface {
	Ack(ctx context.Context, id string, seq int64) error
}

type ackFunc func(ctx context.Context, id string, seq int64) error

func (f ackFunc) Ack(ctx context.Context, id string, seq int64) error { return f(ctx, id, seq) }

// deliverer delivers web prompts exactly once, in arrival order: ack,
// save, write. Its methods run on one goroutine.
type deliverer struct {
	repo, id string
	api      acker
	write    func(seq int64, text string) // hands the prompt to the host's loop, which writes it at once
	report   func(string)
	last     int64          // the saved seq
	seen     map[int64]bool // seqs handled by this process
	retry    time.Duration
	loaded   bool
}

func newDeliverer(repo, id string, api acker, write func(int64, string), report func(string)) *deliverer {
	return &deliverer{repo: repo, id: id, api: api, write: write, report: report, seen: map[int64]bool{}, retry: time.Second}
}

func (d *deliverer) deliver(ctx context.Context, p livestream.ConsoleCommand) {
	if !d.loaded {
		st, err := readConsoleState(d.repo, d.id)
		if err != nil {
			d.report(fmt.Sprintf("console: %v; prompts already written may be written again", err))
		}
		d.last, d.loaded = st.LastSeq, true
	}
	if p.Seq <= d.last || d.seen[p.Seq] {
		return // written before (a snapshot after a reconnect or a restart)
	}
	d.seen[p.Seq] = true
	for wait := d.retry; ; wait = min(wait*2, 30*time.Second) {
		err := d.api.Ack(ctx, d.id, p.Seq)
		if err == nil {
			break
		}
		if errors.Is(err, livestream.ErrUndelivered) {
			d.report(fmt.Sprintf("console: web prompt %d came too late (the page offers Resend); dropped", p.Seq))
			return
		}
		if re, ok := errors.AsType[*livestream.ReadError](err); ok && re.StatusCode >= 400 && re.StatusCode < 500 && re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests {
			d.report(fmt.Sprintf("console: web prompt %d refused (%v); dropped", p.Seq, err))
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
	if err := updateConsoleState(d.repo, d.id, func(st *consoleState) { st.LastSeq = p.Seq }); err != nil {
		// Unsaved, the prompt could be written twice after a crash: don't
		// write it (the page shows it sent; the transcript shows it never
		// arrived, as for a crash).
		d.report(fmt.Sprintf("console: web prompt %d not written: %v", p.Seq, err))
		return
	}
	d.last = p.Seq
	d.write(p.Seq, p.Text)
}

// SavedNoWeb is whether console session id of checkout repo ran with
// --no-web: resuming it keeps the web view-only.
func SavedNoWeb(repo, id string) bool {
	st, err := readConsoleState(repo, id)
	return err == nil && st.NoWeb
}

// IsConsoleSession is whether session id ran in the console in checkout
// repo (its console state exists): resuming it runs the console again.
func IsConsoleSession(repo, id string) bool {
	info, err := os.Lstat(filepath.Join(repo, filepath.FromSlash(ConsoleDir), id+".json"))
	return err == nil && info.Mode().IsRegular()
}
