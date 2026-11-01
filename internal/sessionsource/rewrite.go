package sessionsource

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// This file is the reading of a transcript the agent rewrites in place
// (Transcript.RewritesInPlace): Droid rewrites its header line, Cursor drops
// a trailing turn_ended line, either on compaction. A change to what was read
// is replayed from line 1 and verified against a digest of the events
// produced, instead of starting a new stream.

// errRewritten reports that bytes already read changed: the agent rewrote the
// transcript (in place or by a rename). Next replays it from line 1 and
// carries on when the events it already produced are unchanged; ResetTo,
// which has nothing to compare, returns it as ErrTranscriptShrunk.
var errRewritten = fmt.Errorf("%w: rewritten", ErrTranscriptShrunk)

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
	seq   int64       // the next event to produce
	sum   []byte      // the digest of the events before seq
	at    time.Time   // when it was detected
	tried os.FileInfo // the file a try found half written, or nil
}

// step is produce for ResetTo: a transcript rewritten in place also needs
// the digest of the events skipped, so they are built.
func (s *source) step(build bool) (livestream.Event, bool, error) {
	if s.t.RewritesInPlace {
		return s.summed()
	}
	return s.produce(build)
}

// summed returns produce's event and adds it to the digest s.sum. Its kind
// and body are enough: an event's ts is the read time or comes from a record
// in its line's records body.
func (s *source) summed() (livestream.Event, bool, error) {
	if s.next == 1 {
		s.sum.Reset()
	}
	e, ok, err := s.produce(true)
	if ok {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(len(e.Body)))
		s.sum.Write([]byte(e.Kind))
		s.sum.Write(n[:])
		s.sum.Write(e.Body)
	}
	return e, ok, err
}

// nextReplaying is Next for a transcript rewritten in place. When the
// transcript was rewritten, it replays it from line 1 and carries on if the
// events up to here are the same (see replay).
func (s *source) nextReplaying() (livestream.Event, bool, error) {
	for range maxReplays {
		if s.rewrite != nil {
			if done, err := s.replay(); !done {
				return livestream.Event{}, false, err
			}
		}
		e, ok, err := s.summed()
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
// wake, until s.wait has passed since the rewrite was found. A wake that
// finds the file as that try left it (same file, size and modification time)
// doesn't reread it: the agent's own writes wake the source often.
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
	fi, err := s.f.Stat()
	if err != nil {
		return false, fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
	waiting := time.Since(r.at) < s.wait
	if waiting && r.tried != nil && os.SameFile(r.tried, fi) &&
		fi.Size() == r.tried.Size() && fi.ModTime().Equal(r.tried.ModTime()) {
		return false, nil
	}
	for s.next < r.seq {
		_, ok, err := s.summed()
		if err != nil && !errors.Is(err, errRewritten) {
			return false, err
		}
		if err == nil && ok && !s.closed {
			continue
		}
		// Fewer events, or session.close (Ended) before r.seq: maybe half
		// written. Each try rereads the whole file, at most for s.wait.
		if waiting {
			r.tried = fi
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

// checkRead checks, after a read of n bytes into the buffer and before they
// count, that the bytes read before are still in place (so a rewrite before
// the read is seen), and keeps the last of the new ones.
func (s *source) checkRead(n int) error {
	if err := s.checkTail(); err != nil {
		return err
	}
	s.tail = keepLast(s.tail, s.buf[len(s.buf):len(s.buf)+n])
	return nil
}

// markBoundary keeps the bytes consumed before the line boundary compact
// moves the buffer's start to.
func (s *source) markBoundary() {
	s.mark = keepLast(s.mark, s.buf[:s.start])
	s.markEnd = s.off - int64(len(s.buf)-s.start)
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

// checkRewritten is checkSame for a transcript rewritten in place: it
// reports errRewritten when the transcript at its path is no longer the file
// being read, or no longer has what was read in place (a shorter file
// included).
func (s *source) checkRewritten() error {
	held, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("sessionsource: transcript of session %s: %w", s.t.SessionID, err)
	}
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
