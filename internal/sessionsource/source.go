package sessionsource

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"runtime/debug"
	"sync"
	"time"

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
const Format = "sessionsource/4"

// cliModule is the module of the CLI's transcript library, whose adapters
// decide the records: its version is part of the stream format.
const cliModule = "github.com/entireio/cli"

// streamFormat is what the source's Format returns: Format plus the CLI
// library this binary was built with, e.g. "sessionsource/4 cli@v0.11.6", or
// with a replace "sessionsource/4 cli@v0.11.6=>../cli" (a different local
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

// errRewritten reports that bytes already read changed: the agent rewrote the
// transcript (in place or by a rename). Next replays it from line 1 and
// carries on when the events it already produced are unchanged; ResetTo,
// which has nothing to compare, returns it as ErrTranscriptShrunk.
var errRewritten = fmt.Errorf("%w: rewritten", ErrTranscriptShrunk)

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

// tailSize is how many bytes of each of two windows of what was read are
// kept to tell a rewrite from an append: the last bytes read, and the last
// bytes before the last line boundary consumed. An append leaves both in
// place; a rewrite is seen when it changes or moves the bytes of either, as
// any change to an earlier line's length does unless another change before
// them makes up for it. The second window ends in a newline, which a shift
// shorter than it can only preserve over lines repeating with that period,
// while a partial line (spaces, base64) can repeat with any period. Checking
// them costs two small preads per read, however long the transcript.
const tailSize = 1 << 10

// rewriteWait bounds how long a rewritten transcript may have fewer events
// than were produced (the agent truncated it and is still writing it) before
// it counts as shrunk.
const rewriteWait = 2 * time.Second

// maxReplays bounds the replays of one Next call; a transcript rewritten
// again each time is tried again at the next wake.
const maxReplays = 3

// rewrite is a detected rewrite whose replay is not done yet.
type rewrite struct {
	seq int64     // the next event to produce
	sum []byte    // the digest of the events before seq
	at  time.Time // when it was detected
}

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

	mu      sync.Mutex
	f       *os.File
	adapter Adapter
	off     int64  // bytes read from f
	buf     []byte // bytes read from f; buf[start:] is not consumed yet
	start   int
	next    int64              // seq of the next event produced
	spawns  *spawns            // nil without Transcript.Subagents
	pending []livestream.Event // events of the line last read not produced yet
	model   string             // the model last sent in a config event
	closed  bool               // session.close produced: nothing follows
	stopped bool               // the session stopped: nothing is read any more
	lines   int64              // complete lines read, skipped ones included
	// skipping is set while the line being read is over maxLine: its bytes
	// are dropped as they are read, until its newline.
	skipping bool
	reported int64     // the last skipped line reported, so a reset reports none again
	tail     []byte    // the last tailSize bytes read from f
	mark     []byte    // the last tailSize bytes consumed before markEnd
	markEnd  int64     // a line boundary: the offset of buf[0] after compact
	sum      hash.Hash // digest of the kind and body of every event produced
	rewrite  *rewrite  // a rewrite to replay before reading on, or nil

	maxLine int           // maxLine; tests lower it
	wait    time.Duration // rewriteWait; tests change it
	report  func(string)  // Options.Report, or nil
}

var _ livestream.Source = (*source)(nil)

// openFields is session.open's body.
type openFields struct {
	Agent           string `json:"agent"`
	CLIVersion      string `json:"cliVersion"`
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
	fields := openFields{Agent: t.Agent, CLIVersion: opts.CLIVersion, CWD: t.CWD, ParentSessionID: t.ParentSessionID}
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("sessionsource: encoding session.open: %w", err)
	}
	return &source{
		t:        t,
		openBody: body,
		ready:    make(chan struct{}, 1),
		now:      time.Now,
		next:     1,
		maxLine:  maxLine,
		wait:     rewriteWait,
		sum:      sha256.New(),
		report:   opts.Report,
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
// version (see streamFormat).
func (s *source) Format() string { return streamFormat() }

// Next implements livestream.Source. When the transcript was rewritten, it
// replays it from line 1 and carries on if the events up to here are the same
// (see replay).
func (s *source) Next() (livestream.Event, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range maxReplays {
		if s.rewrite != nil {
			if done, err := s.replay(); !done {
				return livestream.Event{}, false, err
			}
		}
		e, ok, err := s.produce()
		if !errors.Is(err, errRewritten) {
			return e, ok, err
		}
		s.rewrite = &rewrite{seq: s.next, sum: s.sum.Sum(nil), at: time.Now()}
		time.AfterFunc(s.wait, s.signal) // replay again then, changes or not
	}
	s.signal()
	return livestream.Event{}, false, nil
}

// replay rereads the rewritten transcript from line 1, as ResetTo does, up to
// the next event to produce. done is true when the events before it are the
// same as those produced (their digests are equal): reading carries on, and
// the rewrite is invisible to the stream. Different events are
// ErrTranscriptShrunk (compaction, rewind). Fewer events may be a rewrite
// caught half written: done is false with no error, to try again at the next
// wake, until s.wait has passed since the rewrite was found.
func (s *source) replay() (done bool, err error) {
	if s.stopped {
		return false, nil
	}
	r := s.rewrite
	s.closeFile()
	s.next, s.closed = 1, false
	if err := s.openFile(); err != nil {
		return false, err
	}
	for s.next < r.seq {
		_, ok, err := s.produce()
		if err != nil && !errors.Is(err, errRewritten) {
			return false, err
		}
		if err == nil && ok && !s.closed {
			continue
		}
		// Fewer events, or session.close (Ended) before r.seq: maybe half
		// written. Each try rereads the whole file, at most for s.wait, and
		// only for agents that rewrite their transcript.
		if time.Since(r.at) < s.wait {
			return false, nil
		}
		s.rewrite = nil
		return false, fmt.Errorf("%w: rewritten with %d events, the stream has %d", ErrTranscriptShrunk, s.next-1, r.seq-1)
	}
	s.rewrite = nil
	if !bytes.Equal(s.sum.Sum(nil), r.sum) {
		return false, fmt.Errorf("%w: rewritten with other events before seq %d", ErrTranscriptShrunk, r.seq)
	}
	return true, nil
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
	if s.stopped {
		return errStopped
	}
	s.closeFile()
	s.next, s.closed, s.rewrite = 1, false, nil
	if err := s.openFile(); err != nil {
		return err
	}
	for s.next < seq {
		_, ok, err := s.produce()
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: it has %d events, the stream needs %d", ErrTranscriptShrunk, s.next-1, seq-1)
		}
	}
	return nil
}

// close releases the open transcript; the source produces nothing after it.
func (s *source) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeFile()
	s.stopped = true
}

func (s *source) openFile() error {
	f, err := s.t.Open()
	if err != nil {
		return fmt.Errorf("sessionsource: opening transcript of session %s: %w", s.t.SessionID, err)
	}
	s.f, s.off, s.buf, s.start, s.adapter = f, 0, s.buf[:0], 0, s.t.NewAdapter()
	s.lines, s.skipping = 0, false
	s.spawns, s.pending, s.model = newSpawns(s.t.Subagents), nil, ""
	s.tail, s.mark, s.markEnd = s.tail[:0], s.mark[:0], 0
	return nil
}

func (s *source) closeFile() {
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
}

// produce returns the event numbered s.next, if the transcript has it yet,
// and adds it to the digest s.sum. Its kind and body are enough: an event's
// ts is the read time or comes from a record in its line's records body.
func (s *source) produce() (livestream.Event, bool, error) {
	if s.next == 1 {
		s.sum.Reset()
	}
	e, ok, err := s.event()
	if ok {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(e.Body)))
		s.sum.Write([]byte(e.Kind))
		s.sum.Write(n[:])
		s.sum.Write(e.Body)
	}
	return e, ok, err
}

// event returns the event numbered s.next, if the transcript has it yet. A
// line gives its records event, then a subagent.spawned event per launch in
// its records, then a config event when its records report a new model
// (pending until produced).
func (s *source) event() (livestream.Event, bool, error) {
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
		return e, true, nil
	}
	if s.f == nil {
		if err := s.openFile(); err != nil {
			return livestream.Event{}, false, err
		}
	}
	// Read the end state before reading: lines written before Ended was
	// called are then always read before session.close is produced.
	ended := s.endState()
	for {
		line, ok, err := s.line()
		if err != nil {
			return livestream.Event{}, false, err
		}
		if !ok {
			break
		}
		records := s.adapter.Feed(line)
		if len(records) == 0 {
			continue
		}
		config := s.modelConfig(records)
		spawned := s.spawns.feed(records)
		s.next++
		ts := s.eventTime(records)
		s.pending = spawnEvents(spawned, ts)
		if config != nil {
			s.pending = append(s.pending, livestream.Event{Kind: kindConfig, TS: ts, Body: config})
		}
		body, err := encodeRecords(records)
		if err != nil {
			return livestream.Event{}, false, fmt.Errorf("sessionsource: session %s: %w", s.t.SessionID, err)
		}
		return livestream.Event{Kind: kindRecords, TS: ts, Body: body}, true, nil
	}
	if !ended {
		return livestream.Event{}, false, nil
	}
	s.next++
	s.closed = true
	return livestream.Event{Kind: kindClose, TS: s.now(), Body: closeBody}, true, nil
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
	body, err := json.Marshal(map[string]map[string]string{"models": {"currentModelId": m}})
	if err != nil {
		return nil // a string map always encodes
	}
	return body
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
			s.skipping = true
			s.start = len(s.buf)
		}
		s.compact()
		n, err := s.f.Read(s.buf[len(s.buf):cap(s.buf)])
		read := s.buf[len(s.buf) : len(s.buf)+n]
		s.buf = s.buf[:len(s.buf)+n]
		if n > 0 {
			// Checked after the read, so a rewrite before it is seen.
			if err := s.checkTail(); err != nil {
				return nil, false, err
			}
			s.off += int64(n)
			s.tail = keepLast(s.tail, read)
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, false, fmt.Errorf("sessionsource: reading transcript of session %s: %w", s.t.SessionID, err)
		}
		return nil, false, s.checkSame()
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
	s.mark = keepLast(s.mark, s.buf[:s.start])
	s.markEnd = s.off - int64(len(s.buf)-s.start)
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

// keepLast returns the last tailSize bytes of kept followed by b, in kept.
func keepLast(kept, b []byte) []byte {
	kept = append(kept, b[max(0, len(b)-tailSize):]...)
	if over := len(kept) - tailSize; over > 0 {
		kept = kept[:copy(kept, kept[over:])]
	}
	return kept
}

// checkTail reports errRewritten when the last bytes read before s.off, or
// those before the line boundary s.markEnd, are no longer in the file.
func (s *source) checkTail() error {
	for _, w := range []struct {
		want []byte
		end  int64
	}{{s.tail, s.off}, {s.mark, s.markEnd}} {
		var b [tailSize]byte
		got := b[:len(w.want)]
		n, err := s.f.ReadAt(got, w.end-int64(len(got)))
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("sessionsource: reading transcript of session %s: %w", s.t.SessionID, err)
		}
		if n < len(got) || !bytes.Equal(got, w.want) {
			return fmt.Errorf("%w: the bytes before offset %d changed", errRewritten, w.end)
		}
	}
	return nil
}

// checkSame reports errRewritten when the transcript at its path is no
// longer the file being read, is shorter than what was read of it, or no
// longer ends what was read with the same bytes.
func (s *source) checkSame() error {
	held, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	// A shorter file fails it too.
	if err := s.checkTail(); err != nil {
		return err
	}
	cur, err := s.t.Open()
	if err != nil {
		return fmt.Errorf("sessionsource: reopening transcript of session %s: %w", s.t.SessionID, err)
	}
	defer func() { _ = cur.Close() }()
	info, err := cur.Stat()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	if !os.SameFile(held, info) {
		return fmt.Errorf("%w: a different file is at its path now", errRewritten)
	}
	return nil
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
