package entireapi

import "time"

// SetTimeout shortens r's bound on each run of entire, for TestTimeout.
func SetTimeout(r *Resolver, d time.Duration) { r.timeout = d }
