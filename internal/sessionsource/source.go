package sessionsource

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"runtime/debug"
	"sync"
	"time"

	"github.com/entireio/cli/redact"
	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// Format names the event rules of this package. It is part of a stream's
// saved format, so any change to which events are produced from a transcript,
// or to their bodies (event kinds, the session.open fields, caps, markers),
// must bump it: a stream with a different format restarts from seq 1.
//
// sessionsource/2 adds subagent.spawned events after the records event of a
// line whose tool result names a launched subagent; streams of format
// sessionsource/1 restart once. sessionsource/3 skips lines over maxLine
// (64 MiB), which earlier formats streamed: a stream that had sent one would
// otherwise resume with its later events renumbered. sessionsource/4 adds a
// config event naming the model whenever a line's records report a new one,
// and replaces an oversized record's images before its content.
// sessionsource/5 redacts each line before the adapter reads it (see
// source.redact): a stream that sent unredacted events restarts redacted
// rather than resuming with redacted events after raw ones.
//
// sessionsource/6 adds files.edited events after a line's records,
// subagent.spawned and config events, naming the files its tool results
// completed successful edits of (Transcript.Edits).
//
// sessionsource/7 windows a history over the budget (livestream.Windower,
// window.go): a new stream may carry only the latest lines, after a notice,
// and its records for messages before the window bring them back whole. A
// build without windows must not resume a windowed stream as a whole one.
const Format = "sessionsource/7"

// maxCleanLines bounds the clean lines a source remembers (source.redact):
// about 8 MiB of digests and map entries.
const maxCleanLines = 1 << 17

// cliModule is the module of the CLI's transcript library, whose adapters
// decide the records: its version is part of the stream format.
const cliModule = "github.com/entireio/cli"

// streamFormat is what the source's Format returns: Format plus the CLI
// library this binary was built with, e.g. "sessionsource/6 cli@v0.11.6", or
// with a replace "sessionsource/6 cli@v0.11.6=>../cli" (a different local
// checkout of the library then starts new streams too). It is "cli@unknown"
// without build information.
var streamFormat = sync.OnceValue(func() string {
	info, _ := debug.ReadBuildInfo()
	return formatWith(info)
})

// formatWith is the stream format for the CLI library found in info (nil
// when there is no build information).
func formatWith(info *debug.BuildInfo) string {
	version := "unknown"
	if info != nil {
		for _, dep := range info.Deps {
			if dep.Path != cliModule {
				continue
			}
			version = dep.Version
			if r := dep.Replace; r != nil {
				version += "=>" + r.Path
				if r.Version != "" {
					version += "@" + r.Version
				}
			}
			break
		}
	}
	return Format + " cli@" + version
}

// ErrTranscriptShrunk reports that the transcript no longer holds events the
// stream already has: it was truncated or replaced. It matches
// livestream.ErrSourceChanged, so the stream starts again from seq 1.
var ErrTranscriptShrunk = fmt.Errorf("sessionsource: transcript shrank or was replaced: %w", livestream.ErrSourceChanged)

// ErrTranscriptGone reports that the transcript is no longer at its path
// (deleted, or moved away) and no file came back there within the wait: the
// stream stops, as nothing more can be read. It does not match
// livestream.ErrSourceChanged: there is nothing to start a new stream from.
var ErrTranscriptGone = errors.New("sessionsource: the transcript was deleted or moved away, so its stream stops")

// errStopped reports a reset after the session stopped.
var errStopped = errors.New("sessionsource: session stopped")

// Event kinds.
const (
	kindOpen    = "session.open"
	kindRecords = "records"
	kindConfig  = "config"
	kindClose   = "session.close"
)

// closeBody is session.close's body: the agent ended the session.
var closeBody = json.RawMessage(`{"reason":"ended"}`)

// readChunk is how much of the transcript one read takes.
const readChunk = 64 << 10

// maxLine is the longest transcript line streamed, in bytes before its
// newline. A longer line is skipped without being buffered, and the adapter
// gets an empty line in its place, so line-derived keys after it stay those
// of transcript.Convert on the transcript with that line empty. It bounds the
// buffer to about maxLine plus one read.
const maxLine = 64 << 20

// source is the livestream.Source of one transcript. Next and ResetTo run on
// the client's side and share the reader state under mu; Changed and Ended
// come from the agent layer and only touch the end state under endMu, so they
// never wait for a read.
type source struct {
	t        Transcript
	openBody json.RawMessage
	ready    chan struct{}
	now      func() time.Time

	endMu sync.Mutex
	ended bool

	// quit is closed (abort) when the session stops or its Start is
	// cancelled: ResetTo's wait for a transcript it can't open gives up.
	quit     chan struct{}
	quitOnce sync.Once

	mu sync.Mutex
	f  *os.File // the transcript; nil before it is opened, and between reads where it is parked
	// held is the file read, while f is closed between reads (park); nil
	// before the transcript is opened.
	held os.FileInfo
	// idle is set when reading stopped at the end of f, kept open: the next
	// read checks it is still the transcript first (wake).
	idle       bool
	openFailed time.Time // when Next first failed to open the transcript, if it still does
	adapter    Adapter
	off        int64  // bytes read from f
	buf        []byte // bytes read from f; buf[start:] is not consumed yet
	start      int
	next       int64              // seq of the next event produced
	spawns     *spawns            // nil without Transcript.Subagents
	edits      *edits             // nil without Transcript.Edits
	pending    []livestream.Event // events of the line last read not produced yet
	// pendingStart is where the line of pending starts: while any is left,
	// the events produced cover the input up to it, not the line.
	pendingStart int64
	model        string // the model last sent in a config event
	closed       bool   // session.close produced: nothing follows
	stopped      bool   // the session stopped: nothing is read any more
	lines        int64  // complete lines read, skipped ones included
	// skipping is set while the line being read is over maxLine: its bytes
	// are dropped as they are read, until its newline.
	skipping bool
	reported int64 // the last skipped line reported, so a reset reports none again
	// clean holds the digests of lines redaction left unchanged (see redact),
	// at most cleanMax of them.
	clean    map[[sha256.Size]byte]struct{}
	cleanMax int

	// With Transcript.RewritesInPlace only (see rewrite.go):
	tail    []byte    // the last tailSize bytes read from f
	mark    []byte    // the last tailSize bytes consumed before markEnd
	markEnd int64     // a line boundary: the offset of buf[0] after compact
	sum     hash.Hash // digest of the kind and body of every event produced
	rewrite *rewrite  // a rewrite to replay before reading on, or nil
	// replayTimer signals the next replay try (nextReplaying); nil before
	// one. close stops it.
	replayTimer *time.Timer

	// bytesRead counts the bytes read from the transcript (reads and the
	// tail checks' preads), for the tests' work budgets.
	bytesRead int64

	// The window (window.go): winFrom is the transcript line it starts at
	// (numbered from 1, as s.lines counts them), 0 for none (Window,
	// SetWindow); win is its reading state, nil without one. lineSeq,
	// lineNo, lineTurn and lineMsg describe the last line that gave events,
	// for Window's choice.
	winFrom, winBudget int64
	win                *window
	lineSeq, lineNo    int64
	lineTurn, lineMsg  bool

	maxLine int           // maxLine; tests lower it
	wait    time.Duration // rewriteWait; tests change it
	report  func(string)  // Options.Report, or nil
}

var (
	_ livestream.Source     = (*source)(nil)
	_ livestream.Positioner = (*source)(nil)
	_ livestream.Windower   = (*source)(nil)
)

// openFields is session.open's body.
type openFields struct {
	Agent           string `json:"agent"`
	CLIVersion      string `json:"cliVersion"`
	StreamVersion   string `json:"streamVersion,omitempty"`
	CWD             string `json:"cwd"`
	ParentSessionID string `json:"parentSessionId,omitempty"`
}

func newSource(t Transcript, opts Options) (*source, error) {
	if t.SessionID == "" {
		return nil, errors.New("sessionsource: transcript without a session ID")
	}
	if t.Open == nil || t.NewAdapter == nil {
		return nil, fmt.Errorf("sessionsource: transcript of session %s needs Open and NewAdapter", t.SessionID)
	}
	fields := openFields{Agent: t.Agent, CLIVersion: opts.CLIVersion, StreamVersion: opts.StreamVersion, CWD: t.CWD, ParentSessionID: t.ParentSessionID}
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("sessionsource: encoding session.open: %w", err)
	}
	return &source{
		t:        t,
		openBody: body,
		ready:    make(chan struct{}, 1),
		quit:     make(chan struct{}),
		now:      time.Now,
		next:     1,
		maxLine:  maxLine,
		wait:     rewriteWait,
		sum:      sha256.New(),
		report:   opts.Report,
		clean:    map[[sha256.Size]byte]struct{}{},
		cleanMax: maxCleanLines,
	}, nil
}

// Changed signals Ready: the transcript may have grown.
func (s *source) Changed() { s.signal() }

// Ended makes session.close the last event, once every complete line has
// been produced.
func (s *source) Ended() {
	s.endMu.Lock()
	s.ended = true
	s.endMu.Unlock()
	s.signal()
}

func (s *source) signal() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

func (s *source) endState() bool {
	s.endMu.Lock()
	defer s.endMu.Unlock()
	return s.ended
}

// Ready implements livestream.Source.
func (s *source) Ready() <-chan struct{} { return s.ready }

// Format implements livestream.Source: the event rules and the CLI library
// version (see streamFormat), plus "+<tag>" for a Transcript.FormatTag.
func (s *source) Format() string {
	if s.t.FormatTag == "" {
		return streamFormat()
	}
	return streamFormat() + "+" + s.t.FormatTag
}

// Position implements livestream.Positioner: the transcript's bytes read
// to the end of the last whole line consumed, the events produced so far
// covering them (a line that produced none included). A line not yet
// whole is not counted, nor one with events still pending.
func (s *source) Position() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) > 0 {
		return s.pendingStart
	}
	return s.consumed()
}

// consumed is Position, with s.mu held: the bytes read less those in the
// buffer not consumed yet.
func (s *source) consumed() int64 {
	return s.off - int64(len(s.buf)-s.start)
}

// Next implements livestream.Source. A transcript the agent rewrites in
// place is read by nextReplaying instead (rewrite.go).
func (s *source) Next() (livestream.Event, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var e livestream.Event
	var ok bool
	var err error
	if s.t.RewritesInPlace {
		e, ok, err = s.nextReplaying()
	} else {
		e, ok, err = s.produce(true)
	}
	return e, ok, s.retryOpen(err)
}

// retryOpen is Next's error err, except that a transcript Next could not
// open (openError) is tried again openRetry later, until it has failed for
// s.wait: an agent replacing it may have raced the open.
func (s *source) retryOpen(err error) error {
	var oe *openError
	if !errors.As(err, &oe) {
		s.openFailed = time.Time{}
		return err
	}
	if s.openFailed.IsZero() {
		s.openFailed = time.Now()
	}
	if time.Since(s.openFailed) >= s.wait {
		return s.gone(err)
	}
	time.AfterFunc(openRetry, s.signal)
	return nil
}

// gone is err, an open that failed for the whole wait, as ErrTranscriptGone
// when the transcript is not at its path.
func (s *source) gone(err error) error {
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return fmt.Errorf("%w: session %s: %w", ErrTranscriptGone, s.t.SessionID, err)
}

// ResetTo implements livestream.Source: it rereads the transcript from line
// 1 with a fresh adapter and discards events up to seq. It returns
// ErrTranscriptShrunk when the transcript has fewer than seq-1 events.
func (s *source) ResetTo(seq int64) error {
	if seq < 1 {
		return fmt.Errorf("sessionsource: reset to seq %d, want 1 or more", seq)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.rewind(); err != nil {
		return err
	}
	for s.next < seq {
		_, ok, err := s.step(false)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: it has %d events, the stream needs %d", ErrTranscriptShrunk, s.next-1, seq-1)
		}
	}
	return nil
}

// abort makes a ResetTo waiting to open the transcript (openWaiting) give
// up, and every later one not wait: the session is stopping. It takes
// no lock, so it reaches a ResetTo that holds s.mu.
func (s *source) abort() { s.quitOnce.Do(func() { close(s.quit) }) }

// aborted reports whether abort ran.
func (s *source) aborted() bool {
	select {
	case <-s.quit:
		return true
	default:
		return false
	}
}

// close releases the open transcript and what reading it holds (the read
// buffer, events pending, a window's kept records, up to maxKept): the
// source produces nothing after it, and a stopped session's source may stay
// referenced. Position stays what it was.
func (s *source) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeFile()
	s.stopped = true
	if s.replayTimer != nil {
		s.replayTimer.Stop()
		s.replayTimer = nil
	}
	if len(s.pending) > 0 {
		s.off = s.pendingStart
	} else {
		s.off = s.consumed()
	}
	s.buf, s.start = nil, 0
	s.pending, s.win, s.adapter, s.spawns, s.edits = nil, nil, nil, nil, nil
	s.tail, s.mark = nil, nil
	s.clean = map[[sha256.Size]byte]struct{}{}
}

// openWaiting is openFile for ResetTo, which has to return with the
// transcript read up to seq, not later: an open that fails (openError: an
// agent's rename may have raced it) is tried again openRetry later, until
// it has failed for s.wait, as Next's retryOpen does. It waits without s.mu
// (held when called, and on return), so close isn't held up, and gives up
// at once when the session stops (abort, close).
func (s *source) openWaiting() error {
	deadline := time.Now().Add(s.wait)
	for {
		err := s.openFile()
		var oe *openError
		if !errors.As(err, &oe) {
			return err
		}
		if !time.Now().Before(deadline) {
			return s.gone(err)
		}
		if s.aborted() || s.stopped {
			return fmt.Errorf("%w while waiting to open the transcript: %w", errStopped, err)
		}
		s.mu.Unlock()
		retry := time.NewTimer(openRetry)
		select {
		case <-retry.C:
		case <-s.quit:
			retry.Stop()
		}
		s.mu.Lock()
	}
}

func (s *source) openFile() error {
	f, err := s.t.Open()
	if err != nil {
		return &openError{fmt.Errorf("sessionsource: opening transcript of session %s: %w", s.t.SessionID, err)}
	}
	s.f, s.held, s.idle, s.off, s.buf, s.start, s.adapter = f, nil, false, 0, s.buf[:0], 0, s.t.NewAdapter()
	s.lines, s.skipping = 0, false
	s.spawns, s.edits, s.pending, s.model = newSpawns(s.t.Subagents), newEdits(s.t.Edits), nil, ""
	s.tail, s.mark, s.markEnd = s.tail[:0], s.mark[:0], 0
	s.win = nil
	if s.winFrom > 0 {
		s.win = newWindow(keptLimit(s.winBudget))
	}
	return nil
}

func (s *source) closeFile() {
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
	s.held, s.idle = nil, false
}

// atEnd is reached once everything in the transcript is read. It reports
// ErrTranscriptShrunk when the file is shorter than what was read of it; a
// transcript rewritten in place is checked by checkTail instead
// (rewrite.go), errRewritten when what was read is no longer in place.
// Then it parks the transcript where that is needed (parks), or keeps it
// open for the next read, which checks it first (wake).
func (s *source) atEnd() error {
	if s.t.RewritesInPlace {
		if err := s.checkTail(); err != nil {
			return err
		}
	}
	info, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	if !s.t.RewritesInPlace && info.Size() < s.off {
		return fmt.Errorf("%w: %d bytes, %d already read", ErrTranscriptShrunk, info.Size(), s.off)
	}
	if s.parks() {
		s.park(info)
		return nil
	}
	s.idle = true
	return nil
}

// park closes the transcript, keeping where reading stopped (info is the
// file read): an agent replaces its transcript atomically (a rename over
// it: Droid's header rewrite, Cursor's, Node's write-file-atomic), and
// Windows refuses that while another process has the file open, whatever
// it shares. So there the file is open only while reading, and nothing
// else opens its path meanwhile; resume reopens it, checking it is the
// same file.
func (s *source) park(info os.FileInfo) {
	_ = s.f.Close()
	s.f, s.held, s.idle = nil, info, false
}

// wake checks, before reading on, that the transcript kept open at its end
// (atEnd) is still the one to read: the file at its path (samePath), still
// holding what was read (checkResumed: a transcript rewritten in place
// checks that at each read, checkRead). An error leaves it idle, to be
// checked again at the next read.
func (s *source) wake() error {
	if err := s.samePath(); err != nil {
		return err
	}
	if !s.t.RewritesInPlace {
		info, err := s.f.Stat()
		if err != nil {
			return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
		}
		if err := s.checkResumed(info); err != nil {
			return err
		}
	}
	s.idle = false
	return nil
}

// openError is a failure to open the transcript at its path: maybe an
// agent's rename racing the open, which Next retries for a while.
type openError struct{ err error }

func (e *openError) Error() string { return e.err.Error() }
func (e *openError) Unwrap() error { return e.err }

// openRetry is how soon Next tries again a transcript it could not open.
const openRetry = 50 * time.Millisecond

// resume reopens the parked transcript where reading stopped. A different
// file at its path is a replaced transcript (truncated or replaced while
// streaming): what the agent wrote to the file read before replacing it is
// in the new one.
func (s *source) resume() error {
	f, err := s.t.Open()
	if err != nil {
		return &openError{fmt.Errorf("sessionsource: reopening transcript of session %s: %w", s.t.SessionID, err)}
	}
	info, err := f.Stat()
	switch {
	case err != nil:
		err = fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	case !os.SameFile(s.held, info):
		err = s.changedf("a different file is at its path now")
	default:
		s.f = f
		if err = s.checkResumed(info); err == nil {
			if _, err = f.Seek(s.off, io.SeekStart); err != nil {
				err = fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
			}
		}
	}
	if err != nil {
		_ = f.Close()
		s.f = nil
		return err
	}
	s.held = nil
	return nil
}

// checkResumed checks that the reopened transcript, the same file as far as
// os.SameFile can tell, still holds what was read: no shorter than s.off,
// with the last bytes read in place (checkTail). Closed between reads, a
// transcript truncated and rewritten, or deleted and recreated where the
// filesystem reuses its inode, passes os.SameFile.
func (s *source) checkResumed(info os.FileInfo) error {
	if info.Size() < s.off {
		return s.changedf("%d bytes, %d already read", info.Size(), s.off)
	}
	if err := s.checkTail(); err != nil {
		if errors.Is(err, errRewritten) && !s.t.RewritesInPlace {
			return fmt.Errorf("%w: the bytes before offset %d changed", ErrTranscriptShrunk, s.off)
		}
		return err
	}
	return nil
}

// changedf is the error for a reopened transcript that no longer holds what
// was read, described by format and args: errRewritten for one the agent
// rewrites in place (its events are replayed, rewrite.go), else
// ErrTranscriptShrunk (a new stream).
func (s *source) changedf(format string, args ...any) error {
	kind := ErrTranscriptShrunk
	if s.t.RewritesInPlace {
		kind = errRewritten
	}
	return fmt.Errorf("%w: %s", kind, fmt.Sprintf(format, args...))
}

// produce returns the event numbered s.next, if the transcript has it yet.
// Without build, it only advances past the event: ResetTo skips encoding the
// records events it discards. A line gives its records event, then a
// subagent.spawned event per launch in its records, then a config event when
// its records report a new model, then files.edited events for its
// successful edits (pending until produced).
func (s *source) produce(build bool) (livestream.Event, bool, error) {
	if s.closed || s.stopped {
		return livestream.Event{}, false, nil
	}
	if s.next == 1 {
		s.next++
		return livestream.Event{Kind: kindOpen, TS: s.now(), Body: s.openBody}, true, nil
	}
	if len(s.pending) > 0 {
		e := s.pending[0]
		s.pending = s.pending[1:]
		s.next++
		return e, true, nil // its Pos set with its line, below
	}
	switch {
	case s.f == nil:
		open := s.openFile
		if s.held != nil {
			open = s.resume
		}
		if err := open(); err != nil {
			return livestream.Event{}, false, err
		}
	case s.idle:
		if err := s.wake(); err != nil {
			return livestream.Event{}, false, err
		}
	}
	// Read the end state before reading: lines written before Ended was
	// called are then always read before session.close is produced.
	ended := s.endState()
	for {
		start := s.consumed()
		line, ok, err := s.line()
		if err != nil {
			return livestream.Event{}, false, err
		}
		if !ok {
			break
		}
		line, err = s.redact(line)
		if err != nil {
			return livestream.Event{}, false, fmt.Errorf("sessionsource: session %s: transcript line %d: %w", s.t.SessionID, s.lines, err)
		}
		records := s.adapter.Feed(line)
		if len(records) == 0 {
			continue
		}
		if s.win != nil && s.lines < s.winFrom {
			// Before the window: no events, but the state later lines
			// need (what the window brings back, the model, the calls).
			s.win.keep(records)
			s.modelConfig(records)
			s.spawns.feed(records)
			s.edits.feed(records)
			continue
		}
		s.noteLine(records)
		e, ok, err := s.lineEvents(start, records, build)
		if err != nil || ok {
			return e, ok, err
		}
	}
	if !ended {
		return livestream.Event{}, false, nil
	}
	s.next++
	s.closed = true
	return livestream.Event{Kind: kindClose, TS: s.now(), Body: closeBody, Pos: s.consumed()}, true, nil
}

// lineEvents produces the events of the line at start whose records the
// adapter returned: the window's start first, when it is the window's
// first line (the notice, the model), then, in a window, records events
// sending again the messages before it that its records update, then its
// records event (the window's rewrite of them), a subagent.spawned event per launch in them,
// a config event when they report a new model, and files.edited events for
// their successful edits. It returns the first and keeps the others
// pending; ok is false when the line gives none. Without build, the
// records event it returns first has no body: ResetTo skips encoding the
// events it discards.
func (s *source) lineEvents(start int64, records []transcript.Record, build bool) (livestream.Event, bool, error) {
	model := s.model
	config := s.modelConfig(records)
	spawned := s.spawns.feed(records)
	edited := s.edits.feed(records)
	sent := records
	var events []livestream.Event
	if s.win != nil {
		if !s.win.noticed {
			events = s.win.start(model)
		}
		var resend [][]byte
		resend, sent = s.win.rewrite(records)
		events = append(events, resendEvents(resend)...)
	}
	at := -1 // the records event's index
	if len(sent) > 0 {
		at = len(events)
		events = append(events, livestream.Event{Kind: kindRecords})
	}
	events = append(events, spawnEvents(spawned, time.Time{})...)
	if config != nil {
		events = append(events, livestream.Event{Kind: kindConfig, Body: config})
	}
	events = append(events, editedEvents(edited, time.Time{})...)
	if len(events) == 0 {
		return livestream.Event{}, false, nil
	}
	var ts time.Time
	if build || len(events) > 1 {
		ts = s.eventTime(records)
	}
	// Only the line's last event covers the line (its end); the ones
	// before it cover the lines before (its start), so that an ack that
	// stops inside the line doesn't count it as sent.
	for i := range events {
		events[i].TS, events[i].Pos = ts, start
	}
	events[len(events)-1].Pos = s.consumed()
	if at > 0 || (at == 0 && build) {
		body, err := encodeRecords(sent)
		if err != nil {
			return livestream.Event{}, false, fmt.Errorf("sessionsource: session %s: %w", s.t.SessionID, err)
		}
		events[at].Body = body
	}
	s.next++
	s.pending, s.pendingStart = events[1:], start
	return events[0], true, nil
}

// redact returns line with the secrets the CLI's checkpoint redaction finds
// (redact.JSONLBytes with its built-in rules) replaced by its placeholder,
// so nothing the adapter reads, and nothing sent, holds them. A line is
// redacted alone, as checkpoints redact a transcript line by line, so the
// stream's records fold to transcript.Convert of the redacted transcript. An
// error (the scanner degraded, a replacement that did not land) stops the
// stream: the line is never sent unredacted.
//
// Redaction depends only on the line, so a line found clean is remembered
// by its digest: rereading the transcript (ResetTo, a rewrite's replay)
// redacts again only the lines that had secrets. At most cleanMax lines are
// remembered, so memory stays bounded however long the transcript: lines
// past that are redacted again on a reread, which costs time, not
// correctness.
func (s *source) redact(line []byte) ([]byte, error) {
	sum := sha256.Sum256(line)
	if _, ok := s.clean[sum]; ok {
		return line, nil
	}
	r, err := redact.JSONLBytes(line)
	if err != nil {
		return nil, fmt.Errorf("not sent, redaction failed: %w", err)
	}
	out := r.Bytes()
	if bytes.Equal(out, line) && len(s.clean) < s.cleanMax {
		s.clean[sum] = struct{}{}
	}
	return out, nil
}

// modelConfig is the body of the config event that records call for, or
// nil: when the last per-call usage snapshot among them that names a model
// (the CLI's adapters put the model there) names one other than the last one
// sent. It records that model as sent.
func (s *source) modelConfig(records []transcript.Record) json.RawMessage {
	m := ""
	for _, r := range records {
		if r.Usage != nil && r.Usage.Model != "" {
			m = r.Usage.Model
		}
	}
	if m == "" || m == s.model {
		return nil
	}
	s.model = m
	return configBody(m)
}

// configBody is the body of a config event naming model.
func configBody(model string) json.RawMessage {
	return mustMarshal(map[string]map[string]string{"models": {"currentModelId": model}}, nil)
}

// line returns the next complete line, reading more of the transcript as
// needed. ok is false when the transcript has no complete line yet; the
// bytes of an incomplete line stay buffered and are never returned. A line
// over s.maxLine is returned as an empty line ("\n") once its newline is
// read, and its bytes are dropped as they are read. The line is valid until
// the next call.
func (s *source) line() ([]byte, bool, error) {
	for {
		i := bytes.IndexByte(s.buf[s.start:], '\n')
		switch {
		case i >= 0 && (s.skipping || i > s.maxLine):
			s.start += i + 1
			return s.skipped(), true, nil
		case i >= 0:
			line := s.buf[s.start : s.start+i+1]
			s.start += i + 1
			s.lines++
			return line, true, nil
		case s.skipping || len(s.buf)-s.start > s.maxLine:
			if !s.skipping && s.t.RewritesInPlace {
				s.markBoundary() // the boundary before the line skipped
			}
			s.skipping = true
			s.start = len(s.buf)
		}
		s.compact()
		n, err := s.f.Read(s.buf[len(s.buf):cap(s.buf)])
		s.bytesRead += int64(n)
		switch {
		case n > 0 && s.t.RewritesInPlace:
			if err := s.checkRead(n); err != nil {
				return nil, false, err
			}
		case n > 0:
			// The last bytes read, for wake and resume (checkResumed).
			s.tail = keepLast(s.tail, s.buf[len(s.buf):len(s.buf)+n])
		}
		s.buf = s.buf[:len(s.buf)+n]
		s.off += int64(n)
		if n > 0 {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, false, fmt.Errorf("sessionsource: reading transcript of session %s: %w", s.t.SessionID, err)
		}
		return nil, false, s.atEnd()
	}
}

// skipped ends the over-long line being read: it reports it the first time
// and returns the empty line the adapter gets in its place.
func (s *source) skipped() []byte {
	s.skipping = false
	s.lines++
	if s.lines > s.reported {
		s.reported = s.lines
		if s.report != nil {
			s.report(fmt.Sprintf("session %s: transcript line %d is over %s; not streamed (the checkpoint keeps it)",
				s.t.SessionID, s.lines, sizeText(s.maxLine)))
		}
	}
	return []byte("\n")
}

// sizeText is n bytes in MiB when it is a whole number of them.
func sizeText(n int) string {
	if n >= 1<<20 && n%(1<<20) == 0 {
		return fmt.Sprintf("%d MiB", n>>20)
	}
	return fmt.Sprintf("%d bytes", n)
}

// compact moves the incomplete line to the start of the buffer and makes
// room for one more read. A buffer grown for a long line is dropped once
// that line is consumed, so memory stays in the size of the longest
// incomplete line, which line keeps within s.maxLine: the buffer grows to at
// most s.maxLine plus one read.
func (s *source) compact() {
	// While a line over maxLine is skipped, buf[:start] is part of it, not
	// a line: the last boundary stays.
	if s.t.RewritesInPlace && !s.skipping {
		s.markBoundary()
	}
	rest := s.buf[s.start:]
	if cap(s.buf) > 4*readChunk && len(rest) < readChunk {
		s.buf = nil
	}
	if cap(s.buf)-len(rest) < readChunk {
		grown := make([]byte, len(rest), min(len(rest)+max(readChunk, len(rest)), max(s.maxLine, len(rest))+readChunk))
		copy(grown, rest)
		s.buf, s.start = grown, 0
		return
	}
	s.buf = s.buf[:copy(s.buf, rest)]
	s.start = 0
}

// eventTime is the timestamp of the first record that has an RFC 3339 one,
// else the read time.
func (s *source) eventTime(records []transcript.Record) time.Time {
	for _, r := range records {
		if len(r.TS) == 0 {
			continue
		}
		var ts string
		if json.Unmarshal(r.TS, &ts) != nil {
			break
		}
		if t, err := time.Parse(time.RFC3339, ts); err == nil {
			return t
		}
		break
	}
	return s.now()
}
