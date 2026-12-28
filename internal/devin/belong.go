package devin

import "time"

// Which messages belong here
//
// Devin carries one session from one repository to another, and its database
// doesn't say where a message was written: only where the session ran last,
// which changes with it. A stream can't be taken back, so a message is left
// out unless this run shows that it was written here. A turn, the user's
// message and what follows it up to the next one, belongs here when the user
// sent it while the devin this run started was running, and the session's
// folder was in this checkout at every look (follower.read). A message in the
// session's log belongs too, as an earlier run wrote it: what Devin changed in
// it since (a tool's result) may come from elsewhere. The rest, anything said
// before the launch or after devin exited, may be another repository's.
//
// entire-agent-devin (external-agents), which saves checkpoints, follows the
// same rule and gets its proof from the repository's hooks. Entire stream has
// none, so it can't attach to a session it didn't start.

// belonging are the messages of shown that belong here, without the hidden
// ones, and how many don't.
// logged tells the messages in the session's log; exited is when devin
// exited, zero while it runs.
func belonging(shown []snapshot, logged func(id string) bool, launched, exited time.Time) (ours []snapshot, others int) {
	here := false // the turn
	for _, s := range shown {
		if s.Role == roleUser {
			sent, err := time.Parse(time.RFC3339Nano, s.TS)
			here = err == nil && !sent.Before(launched) && (exited.IsZero() || !sent.After(exited))
		}
		switch {
		case s.hidden:
		case here || logged(s.ID):
			s.earlier = !here
			ours = append(ours, s)
		default:
			others++
		}
	}
	return ours, others
}
