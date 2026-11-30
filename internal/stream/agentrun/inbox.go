package agentrun

import "errors"

// InboxEnv, set to 1, turns on the experimental inbox (StartStreaming opens
// an inbox.Socket, listening at <session ID>.sock once the session streams): text that arrives for the session is typed into the
// agent's terminal, as soon as it arrives, as if the user typed it and
// pressed Enter.
const InboxEnv = "ENTIRE_STREAM_INBOX"

// Inbox is where text for the agent comes from. Launch runs the agent on a
// pseudo-terminal in front of the user's (agentTTY), types each message
// into it, and closes the inbox when the agent exits, or at once when it
// can't type into it; Close may be called more than once. Launch knows no
// source: inbox.Socket is one, a downstream channel from entire-api the
// next.
type Inbox interface {
	Messages() <-chan string
	Close() error
}

// errNotTerminal is startInTTY's when there is no terminal to stand in front
// of (or no pseudo-terminal on this platform); cmd was not started.
var errNotTerminal = errors.New("not a terminal")
