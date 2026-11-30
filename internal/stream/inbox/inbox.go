// Package inbox is where text for a streamed agent comes from, as
// agentrun.Inbox takes it: each message is typed into the agent's terminal.
// Socket is the one source for now: a Unix socket a user's local process
// writes lines to. A downstream channel from entire-api is the next.
package inbox
