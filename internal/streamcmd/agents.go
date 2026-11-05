package streamcmd

import (
	"cmp"
	"context"

	"github.com/entireio/entire-stream/internal/claude"
	"github.com/entireio/entire-stream/internal/droid"
	"github.com/entireio/entire-stream/internal/pi"
)

// agent is one agent entire stream runs, attaches to and lists. Everything
// about the agent itself is in its package; this is the wiring.
type agent struct {
	name    string // in messages: "Claude"
	program string // the subcommand, the program run from PATH and the ref prefix: "claude"
	usage   string
	about   string
	// notStreaming starts the agent's reports that its session's file was
	// refused ("" when they aren't to be dropped once it streams).
	notStreaming string
	open         func(repo string, report func(string)) (sessions, error)
}

// sessions is what streamcmd asks of an agent's package, for one checkout.
type sessions struct {
	launch func(dir string, args []string) (*plan, error)
	attach func(id string) (*plan, error)
	list   func() ([]listed, error)
}

// plan is one session to stream: launched (args, env, dir) or attached.
type plan struct {
	id     string // the session's ID; "" until the agent writes it (a new Pi or Droid session)
	label  string // names it in messages
	dir    string // where the agent runs, or where an attached session ran
	args   []string
	env    []string
	note   string       // a status line about the choice, or ""
	before func() error // just before the agent starts, or nil
	follow func(ctx context.Context, s *linkStarter, end <-chan struct{}) error
}

var agents = []agent{
	{
		name: "Claude", program: "claude", usage: claudeUsage, about: claudeAbout,
		open: func(repo string, report func(string)) (sessions, error) {
			home, err := claude.Home()
			if err != nil {
				return sessions{}, err //nolint:wrapcheck // it names the home
			}
			cfg := claude.Config{Repo: repo, ClaudeHome: home, Report: report}
			follow := func(s claude.Session) func(context.Context, *linkStarter, <-chan struct{}) error {
				return func(ctx context.Context, st *linkStarter, end <-chan struct{}) error {
					return claude.Follow(ctx, cfg, s, st, end)
				}
			}
			return sessions{
				launch: func(dir string, args []string) (*plan, error) {
					l, err := claude.PrepareLaunch(cfg, dir, args)
					if err != nil {
						return nil, err //nolint:wrapcheck // its message says what to do
					}
					return &plan{id: l.Session.ID, label: l.Session.ID, dir: l.Dir, args: l.Args, note: l.Note, follow: follow(l.Session)}, nil
				},
				attach: func(id string) (*plan, error) {
					s, err := claude.Locate(cfg, id)
					if err != nil {
						return nil, err //nolint:wrapcheck // the caller names the session
					}
					return &plan{id: s.ID, label: s.ID, dir: s.Dir, follow: follow(s)}, nil
				},
				list: func() ([]listed, error) {
					l, err := claude.List(cfg)
					rows := make([]listed, 0, len(l))
					for _, s := range l {
						rows = append(rows, listed{id: s.ID, dir: s.Dir, modified: s.Modified, size: s.Size})
					}
					return rows, err //nolint:wrapcheck // the caller names the agent
				},
			}, nil
		},
	},
	{
		name: "Pi", program: "pi", usage: piUsage, about: piAbout, notStreaming: pi.NotStreaming,
		open: func(repo string, report func(string)) (sessions, error) {
			home, err := pi.Home()
			if err != nil {
				return sessions{}, err //nolint:wrapcheck // it names the home
			}
			cfg := pi.Config{Repo: repo, PiHome: home, Report: report}
			follow := func(s pi.Session) func(context.Context, *linkStarter, <-chan struct{}) error {
				return func(ctx context.Context, st *linkStarter, end <-chan struct{}) error {
					return pi.Follow(ctx, cfg, s, st, end)
				}
			}
			return sessions{
				launch: func(dir string, args []string) (*plan, error) {
					l, err := pi.PrepareLaunch(cfg, dir, args)
					if err != nil {
						return nil, err //nolint:wrapcheck // its message says what to do
					}
					label := cmp.Or(l.Session.ID, l.Session.File) // a new file has no ID yet
					return &plan{id: l.Session.ID, label: label, dir: l.Dir, args: l.Args, note: l.Note, follow: follow(l.Session)}, nil
				},
				attach: func(id string) (*plan, error) {
					s, err := pi.Locate(cfg, id)
					if err != nil {
						return nil, err //nolint:wrapcheck // the caller names the session
					}
					return &plan{id: s.ID, label: s.ID, dir: s.Dir, follow: follow(s)}, nil
				},
				list: func() ([]listed, error) {
					l, err := pi.List(cfg)
					rows := make([]listed, 0, len(l))
					for _, s := range l {
						rows = append(rows, listed{id: s.ID, dir: s.Dir, modified: s.Modified, size: s.Size})
					}
					return rows, err //nolint:wrapcheck // the caller names the agent
				},
			}, nil
		},
	},
	{
		name: "Droid", program: "droid", usage: droidUsage, about: droidAbout, notStreaming: droid.NotStreaming,
		open: func(repo string, report func(string)) (sessions, error) {
			home, err := droid.Home()
			if err != nil {
				return sessions{}, err //nolint:wrapcheck // it names the home
			}
			cfg := droid.Config{Repo: repo, Home: home, Report: report}
			return sessions{
				launch: func(dir string, args []string) (*plan, error) {
					l, err := droid.PrepareLaunch(cfg, dir, args)
					if err != nil {
						return nil, err //nolint:wrapcheck // its message says what to do
					}
					return &plan{
						id: l.Session.ID, label: cmp.Or(l.Session.ID, "(new)"), dir: l.Dir, args: l.Args, env: l.Env, note: l.Note,
						before: func() error { return l.BeforeStart(cfg) },
						follow: func(ctx context.Context, st *linkStarter, end <-chan struct{}) error {
							return droid.Follow(ctx, cfg, l.Session, st, end) // as BeforeStart left it
						},
					}, nil
				},
				attach: func(id string) (*plan, error) {
					s, err := droid.Locate(cfg, id)
					if err != nil {
						return nil, err //nolint:wrapcheck // the caller names the session
					}
					return &plan{id: s.ID, label: s.ID, dir: s.Dir, follow: func(ctx context.Context, st *linkStarter, end <-chan struct{}) error {
						return droid.Follow(ctx, cfg, s, st, end)
					}}, nil
				},
				list: func() ([]listed, error) {
					l, err := droid.List(cfg)
					rows := make([]listed, 0, len(l))
					for _, s := range l {
						rows = append(rows, listed{id: s.ID, dir: s.Dir, modified: s.Modified, size: s.Size})
					}
					return rows, err //nolint:wrapcheck // the caller names the agent
				},
			}, nil
		},
	},
}

// agentNamed is the agent whose program is name, or nil.
func agentNamed(name string) *agent {
	for i := range agents {
		if agents[i].program == name {
			return &agents[i]
		}
	}
	return nil
}
