package console

import "time"

// clock is the host's time: the heartbeat, the retries, the offline and
// login notices and the end's bounds wait on it. Tests step a fake one.
type clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}
