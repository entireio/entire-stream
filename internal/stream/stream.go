// Package stream implements `entire session stream`: it observes an existing
// Claude Code or Codex session and forwards its new native records to an ACP
// debug server, which parses and renders them.
package stream

// Version is the plugin version reported to the daemon and the server.
const Version = "0.1.0-poc"
