package acpdebug

import "encoding/json"

// ACP roles: who, in protocol terms, said a message. The HTTP caller is not
// always that party: a client that mirrors its agent (acp-chat, entire
// stream) posts the agent's words with its own credential.
const (
	roleAgent  = "agent"
	roleClient = "client"
)

// agentMethods are the requests and notifications ACP defines from agent to
// client.
var agentMethods = map[string]bool{
	"session/update": true, "session/request_permission": true,
	"elicitation/create": true, "elicitation/complete": true,
	"fs/read_text_file": true, "fs/write_text_file": true,
	"terminal/create": true, "terminal/output": true, "terminal/release": true,
	"terminal/wait_for_exit": true, "terminal/kill": true,
}

// bothWays are methods either side may send.
var bothWays = map[string]bool{"$/cancel_request": true, "mcp/message": true}

// senderRole returns the ACP party that said m: the agent for its
// session/update content, its requests and its prompt results (a result
// with a stopReason); a client for everything else, including a person's
// own message echoed as user_message_chunk and a mirroring client's
// _meta.entire annotations. Error responses answer either side: "".
func senderRole(m message) string {
	switch {
	case m.Method == "session/update":
		_, u, ok := parseUpdate(m.Params)
		if ok && (u.Kind == "user_message_chunk" || u.Kind == "user_message" ||
			u.Kind == "session_info_update" && len(u.Meta["entire"]) > 0) {
			return roleClient
		}
		return roleAgent
	case agentMethods[m.Method], m.Method == "_entire/agent_message":
		return roleAgent
	case bothWays[m.Method]:
		return ""
	case m.Method != "":
		return roleClient
	case len(m.Error) > 0:
		return ""
	}
	var r struct {
		StopReason *string `json:"stopReason"`
	}
	if json.Unmarshal(m.Result, &r) == nil && r.StopReason != nil {
		return roleAgent
	}
	return roleClient
}
