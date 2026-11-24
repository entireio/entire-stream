package codex

import (
	"context"
	"errors"
	"path/filepath"
)

// FollowRollout follows the saved rollout r, from LocateRollout, as a
// resume does, with no end signal: until ctx ends.
func FollowRollout(ctx context.Context, cfg Config, r Rollout, sessions Starter) error {
	if err := checkConfig(cfg); err != nil {
		return err
	}
	if !filepath.IsAbs(r.Path) || r.ID == "" {
		return errors.New("codex: FollowRollout needs a rollout from LocateRollout")
	}
	return follow(ctx, cfg, Session{ID: r.ID, Dir: r.CWD, rollout: r}, sessions, nil)
}
