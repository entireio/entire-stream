//go:build !darwin && !linux

package inbox

import "errors"

// Socket is Unix only (macOS and Linux) for now.
type Socket struct{}

// Open: not on this platform.
func Open(func(string)) (*Socket, error) {
	return nil, errors.New("the inbox socket is not supported on this platform")
}

func (*Socket) Messages() <-chan string { return nil }
func (*Socket) Path() string            { return "" }
func (*Socket) SetSession(string)       {}
func (*Socket) Close() error            { return nil }
