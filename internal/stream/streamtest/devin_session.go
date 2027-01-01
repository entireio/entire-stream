package streamtest

import (
	"crypto/sha256"
	"fmt"
	"time"
)

// DevinNode is a stored message of a session, and the one it follows.
type DevinNode struct {
	ID      int64
	Parent  *int64 // nil: the first
	Message string // as Devin stores it, in JSON
}

// DevinSession is a made-up session in Devin's form, and its newest message:
// a turn that writes a file and prints it, sent at first. Once resumed it has
// a second turn, sent at second, that edits the file, and the first turn is
// stored again under new rows, as Devin does.
func DevinSession(resumed bool, first, second time.Time) (nodes []DevinNode, head int64) {
	add := func(message string) {
		n := DevinNode{ID: int64(len(nodes) + 1), Message: message}
		if head != 0 {
			parent := head
			n.Parent = &parent
		}
		nodes, head = append(nodes, n), n.ID
	}
	turn := func() {
		head = 0
		at := first.UTC().Format(time.RFC3339Nano)
		add(`{"message_id":"` + devinUUID("system") + `","role":"system","content":"SYSTEM-PROMPT"}`)
		add(devinPrompt("prompt 1", "FIRST-PROMPT", at))
		add(devinCall("write", `{"file_path":"/repo/hello.txt","content":"hello"}`, at))
		add(devinResult("write", "File created successfully at: /repo/hello.txt", at))
		add(devinCall("exec", `{"command":"cat hello.txt"}`, at))
		add(devinResult("exec", `Output from command in shell 1:\nhello\n\nExit code: 0`, at))
		add(devinReply("reply 1", "FIRST-REPLY", at))
	}
	turn()
	if resumed {
		turn()
		at := second.UTC().Format(time.RFC3339Nano)
		add(devinPrompt("prompt 2", "SECOND-PROMPT", at))
		add(devinCall("edit", `{"file_path":"/repo/hello.txt","old_string":"hello","new_string":"bye"}`, at))
		add(devinResult("edit", "The file /repo/hello.txt has been updated.", at))
		add(devinReply("reply 2", "SECOND-REPLY", at))
	}
	return nodes, head
}

// devinUUID is an ID of the form Devin gives, always the same for a name.
func devinUUID(name string) string {
	h := sha256.Sum256([]byte(name))
	return fmt.Sprintf("%x-%x-%x-%x-%x", h[:4], h[4:6], h[6:8], h[8:10], h[10:16])
}

func devinPrompt(name, text, at string) string {
	return `{"message_id":"` + devinUUID(name) + `","role":"user","content":"` + text + `","metadata":{"is_user_input":true,"created_at":"` + at + `"}}`
}

func devinCall(tool, input, at string) string {
	return `{"message_id":"` + devinUUID("call "+tool) + `","role":"assistant","content":"","thinking":{"thinking":"THINKING","signature":""},` +
		`"tool_calls":[{"id":"call-` + devinUUID(tool) + `","name":"` + tool + `","arguments":` + input + `}],"metadata":` + devinUsage(at) + `}`
}

func devinResult(tool, output, at string) string {
	return `{"message_id":"` + devinUUID("result "+tool) + `","role":"tool","content":"` + output + `","tool_call_id":"call-` + devinUUID(tool) +
		`","metadata":{"created_at":"` + at + `","extensions":{"chisel/tool_result_meta":{"success":true}}}}`
}

func devinReply(name, text, at string) string {
	return `{"message_id":"` + devinUUID(name) + `","role":"assistant","content":"` + text + `","metadata":` + devinUsage(at) + `}`
}

func devinUsage(at string) string {
	return `{"created_at":"` + at + `","generation_model":"test-model","metrics":{"input_tokens":10,"output_tokens":2,"cache_read_tokens":30,"cache_creation_tokens":null}}`
}
