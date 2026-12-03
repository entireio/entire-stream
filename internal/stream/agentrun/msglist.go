package agentrun

import (
	"slices"
	"sync"
)

// keepEntries is how many entries the message list keeps.
const keepEntries = 5000

// msgList is the one ordered, numbered list of everything the terminals
// show (lines, permissions opened and resolved, turns, status), keeping
// the most recent entries plus the current state: the status and the open
// permissions. The host's loop adds to it and never waits on a terminal;
// each terminal's writer reads it from its own bookmark at its own pace.
// A terminal that attaches fresh, or whose bookmark fell off the kept
// entries, gets the state first, then the kept entries.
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
	close(l.changed)
	l.changed = make(chan struct{})
}

// close ends the list: readers get what is left, then end.
func (l *msgList) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.closed = true
		close(l.changed)
	}
}

// read is what a terminal whose bookmark is mark (0: none yet) shows
// next, and its new bookmark. It waits for an entry after mark; ok is
// false once the list closed with nothing left after mark, or done
// closed.
func (l *msgList) read(mark int64, done <-chan struct{}) (out []wireMsg, next int64, ok bool) {
	for {
		select {
		case <-done: // the terminal went (or ends with a last message of its own)
			return nil, mark, false
		default:
		}
		l.mu.Lock()
		switch {
		case mark == 0 || mark < l.first-1: // fresh, or fell off the kept entries
			out = append(out, l.state())
			for _, m := range l.entries {
				if m.Type != msgStatus { // the state has the latest
					out = append(out, m)
				}
			}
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
