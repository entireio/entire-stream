package console

import "time"

// clock is the host's time: the heartbeat, the retries, the offline and
// login notices and the end's bounds wait on it. Tests step a fake one.
type clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
