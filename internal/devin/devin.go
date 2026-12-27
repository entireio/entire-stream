// Package devin finds a Devin CLI session, follows it as it changes, and
// says when it changed or ended. It hands a transcript, with its own
// adapter, to sessionsource. It owns only where Devin keeps its sessions
// and when they change: it knows nothing about the stream protocol, event
// shapes or HTTP, and it never writes to Devin's files or settings.
//
// Devin keeps its sessions in a SQLite database and has no command that
// prints one while it runs, so this package reads the database itself, read
// only. A session's messages are a forest of rows: Devin stores the
// conversation again under new row IDs when a session is resumed or its
// system messages change, so only the chain that ends at the session's
// newest message is the conversation (conversation.go), and only a
// message's own ID is stable. Each message is written, redacted, as a
// snapshot line (snapshot.go), which the adapter turns into a record.
//
// What it reads was recorded from Devin CLI 3000.18.13
// (testdata/*.json, with Devin's own prompts replaced). A compacted session
// was not: how one is followed comes from the CLI's own query for copying a
// session.
package devin

// AgentName is session.open's agent name for Devin sessions.
const AgentName = "Devin"
