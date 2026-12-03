package agentrun

import (
	"context"
	"slices"

	"github.com/entireio/entire-stream/internal/livestream"
)

func (h *host) permissionAsked(p Permission) {
	summary, truncated, redacted := Summarize(p.Summary)
	v := &PermissionView{RequestID: p.RequestID, Tool: p.Tool, Summary: summary, Subagent: p.Subagent, Web: h.web}
	h.perms[p.RequestID] = v
	h.permOrder = append(h.permOrder, p.RequestID)
	if p.SubagentID != "" {
		h.permSub[p.RequestID] = p.SubagentID
	}
	h.msgs.add(wireMsg{Type: msgPermission, Permission: v})
	open := livestream.PermissionOpen{Tool: p.Tool, Summary: summary, SummaryTruncated: truncated, SummaryRedacted: redacted}
	if p.SubagentID != "" {
		open.Subagent = &livestream.Subagent{ID: p.SubagentID, Description: p.Subagent}
	}
	id, req := h.id, p.RequestID
	h.calls.add("open permission", func(ctx context.Context) error {
		st, err := h.client().OpenPermission(ctx, id, req, open)
		if err == nil && st.WebProposal != nil { // proposed before the open reached us (a retried open)
			h.post(evWeb{id, livestream.ConsoleCommand{Kind: "permission.answer", RequestID: req, Decision: st.WebProposal.Decision, Reason: st.WebProposal.Reason}})
		}
		return err //nolint:wrapcheck // the queue reports it
	})
}

// resolve applies the first answer to request id; later ones are ignored.
func (h *host) resolve(id string, allow bool, reason, via string) {
	v := h.perms[id]
	if v == nil {
		return // answered or expired already: the first answer won
	}
	h.toAgent.push(agentOp{kind: opAnswer, answer: Answer{RequestID: id, Allow: allow, Reason: reason}})
	decision, outcome := "deny", "Denied"
	if allow {
		decision, outcome = decisionAllow, "Allowed"
	}
	where := map[string]string{viaTerminal: " in terminal", viaWeb: " on web"}[via]
	h.closePermission(id, outcome+where, "", livestream.PermissionResolve{Decision: decision, Via: via, Reason: reason})
}

// expirePermissions expires the open requests but those keep keeps.
func (h *host) expirePermissions(why string, keep func(id string) bool) {
	for _, id := range slices.Clone(h.permOrder) {
		if keep != nil && keep(id) {
			continue
		}
		h.closePermission(id, "Expired: the turn ended before an answer", h.cfg.Agent+" will ask again if it still needs it", livestream.PermissionResolve{Expired: why})
	}
}

func (h *host) closePermission(id, outcome, fix string, res livestream.PermissionResolve) {
	v := h.perms[id]
	delete(h.perms, id)
	delete(h.permSub, id)
	h.permOrder = slices.DeleteFunc(h.permOrder, func(x string) bool { return x == id })
	closed := *v
	closed.Outcome, closed.Fix = outcome, fix
	h.msgs.add(wireMsg{Type: msgPermission, Permission: &closed})
	sid := h.id
	h.calls.add("resolve permission", func(ctx context.Context) error {
		_, err := h.client().ResolvePermission(ctx, sid, id, res) // a later resolve changes nothing server-side either
		return err                                                //nolint:wrapcheck // the queue reports it
	})
}

// backgroundAsks is whether request id is a running background subagent's:
// it waits for an answer past its turn's end.
func (h *host) backgroundAsks(id string) bool {
	sub := h.permSub[id]
	return sub != "" && slices.ContainsFunc(h.running, func(s RunningSubagent) bool { return s.ID == sub && s.Background })
}
