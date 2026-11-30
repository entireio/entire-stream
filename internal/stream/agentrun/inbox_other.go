//go:build !darwin && !linux

package agentrun

import (
	"context"
	"errors"
	"os"
)

// openInbox: the inbox is Unix only for now (a named pipe, and agentTTY's
// pseudo-terminal; Windows would need ConPTY).
func openInbox(context.Context, *Status) (<-chan string, error) {
	if os.Getenv(InboxEnv) != "1" {
		return nil, errInboxOff
	}
	return nil, errors.New("not supported on this platform")
}
