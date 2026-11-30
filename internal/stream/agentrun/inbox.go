package agentrun

import "errors"

// InboxEnv, set to 1, turns on the experimental inbox: text that arrives for
// the session is typed into the agent's terminal, as soon as it arrives, as
// if the user typed it and pressed Enter. The agent then runs on a
// pseudo-terminal that entire stream sits in front of (agentTTY), and the
// user's keys and the agent's screen pass through it.
//
// The source of the text is openInbox: for now a Unix socket in Entire's
// per-user cache folder named after the streamed session (<session ID>.sock;
// the PID until a session has started), one message per line, heard only
// from this user's processes (echo 'run the tests' | nc -U
// ~/.cache/entire/stream/inbox/<session ID>.sock). A downstream channel
// from entire-api replaces it (follow-up 114); Launch and agentTTY stay.
const InboxEnv = "ENTIRE_STREAM_INBOX"

// errInboxOff is openInbox's answer when InboxEnv is not set.
var errInboxOff = errors.New("the inbox is off")

// errNotTerminal is startInTTY's when there is no terminal to stand in front
// of (or no pseudo-terminal on this platform); cmd was not started.
var errNotTerminal = errors.New("not a terminal")

// sessionStarted notes id as the session the run streams now (the newest
// one started), for the inbox that follows it (onSession).
func (s *Status) sessionStarted(id string) {
	s.mu.Lock()
	s.session = id
	fn := s.onSessionFn
	s.mu.Unlock()
	if fn != nil {
		fn(id)
	}
}
