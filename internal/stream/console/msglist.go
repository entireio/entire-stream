package console

import (
	"slices"
	"sync"
)

// keepEntries is how many entries the message list keeps.
const keepEntries = 5000

// msgList is the one ordered, numbered list of everything the terminals
// show (lines, permissions opened and resolved, the status), keeping the
// most recent entries plus the current state: the status and the open
// permissions. The host's loop adds to it and never waits on a terminal;
// each terminal's writer reads it from its own bookmark at its own pace, so
// a slow terminal lags and is never dropped. A terminal that attaches
// fresh, or whose bookmark fell off the kept entries, gets the state first,
// then the kept entries. Attaching never goes through the loop: the list
// counts its readers. A closed list is the session's end: readers get what
// is left, then its last message.
type msgList struct {
	mu      sync.Mutex
	keep    int
	entries []wireMsg // entries[i] is number first+i
	first   int64     // the number of entries[0]; numbers start at 1
	next    int64     // the next entry's number
	status  *StatusView
	open    []openPerm    // the open permissions, oldest first
	changed chan struct{} // closed on each add (and on close), then replaced
	closed  bool
	last    wireMsg // the closed list's last message (ended)
	readers int
}

// openPerm is an open permission and its entry's number.
type openPerm struct {
	n int64
	v PermissionView
}

func newMsgList(keep int) *msgList {
	return &msgList{keep: keep, first: 1, next: 1, changed: make(chan struct{})}
}

// add appends m; a status like the last is not added again.
func (l *msgList) add(m wireMsg) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	switch {
	case m.Type == msgStatus && m.Status != nil:
		if l.status != nil && *l.status == *m.Status {
			return
		}
		s := *m.Status
		l.status = &s
	case m.Type == msgPermission && m.Permission != nil:
		id := m.Permission.RequestID
		l.open = slices.DeleteFunc(l.open, func(p openPerm) bool { return p.v.RequestID == id })
		if m.Permission.Outcome == "" {
			l.open = append(l.open, openPerm{n: l.next, v: *m.Permission})
		}
	}
	l.entries = append(l.entries, m)
	l.next++
	if drop := len(l.entries) - l.keep; drop > 0 {
		l.entries = slices.Delete(l.entries, 0, drop)
		l.first += int64(drop)
	}
	l.wake()
}

func (l *msgList) wake() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// close ends the list with last: readers get what is left, then last.
func (l *msgList) close(last wireMsg) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.closed, l.last = true, last
		l.wake()
	}
}

// attach counts a new reader; false once the list closed (the session
// ended: the terminal gets ended at once). It returns the readers now.
func (l *msgList) attach() (int, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return l.readers, false
	}
	l.readers++
	return l.readers, true
}

// detach uncounts a reader and returns the readers left.
func (l *msgList) detach() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.readers--
	return l.readers
}

// ended reports whether the list closed: the session ended.
func (l *msgList) ended() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// lastMsg is the closed list's last message.
func (l *msgList) lastMsg() wireMsg {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

// fresh is a terminal's bookmark before its first read.
const fresh = -1

// read is what a terminal whose bookmark is mark (fresh: none yet) shows
// next, and its new bookmark. It waits for an entry after mark; ok is
// false once the list closed with nothing left after mark, or done closed.
func (l *msgList) read(mark int64, done <-chan struct{}) (out []wireMsg, next int64, ok bool) {
	for {
		select {
		case <-done:
			return nil, mark, false
		default:
		}
		l.mu.Lock()
		switch {
		case mark == fresh || mark < l.first-1: // fresh, or fell off the kept entries
			out = append(out, l.state())
			for _, m := range l.entries {
				if m.Type != msgStatus { // the state has the latest
					out = append(out, m)
				}
			}
			out[0].Replayed = len(out) - 1
			mark = l.next - 1
			l.mu.Unlock()
			return out, mark, true
		case mark < l.next-1:
			out = slices.Clone(l.entries[mark+1-l.first:])
			mark = l.next - 1
			l.mu.Unlock()
			return out, mark, true
		case l.closed:
			l.mu.Unlock()
			return nil, mark, false
		}
		changed := l.changed
		l.mu.Unlock()
		select {
		case <-changed:
		case <-done:
			return nil, mark, false
		}
	}
}

// state is the current state as a terminal starting at the kept entries
// needs it: the status, and the permissions opened before them that are
// still open. Called with l.mu held.
func (l *msgList) state() wireMsg {
	st := wireMsg{Type: msgState, Status: l.status}
	for _, p := range l.open {
		if p.n < l.first {
			v := p.v
			st.Lines = append(st.Lines, wireMsg{Type: msgPermission, Permission: &v})
		}
	}
	return st
}
