package droid

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// HomeEnv moves Droid's .factory folder out of the user's home, as it does
// for droid.
const HomeEnv = "FACTORY_HOME_OVERRIDE"

// Home is the folder holding Droid's .factory: $FACTORY_HOME_OVERRIDE,
// else the user's home.
func Home() (string, error) {
	home := os.Getenv(HomeEnv)
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = userHome
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Factory home: %w", err)
	}
	return abs, nil
}

// Launch is how droid is run for one session.
type Launch struct {
	Session Session
	Args    []string // droid's, a resumed session by its full ID
	Dir     string   // where droid runs
	Env     []string // set in droid's environment
	Note    string   // a status line about the choice, or ""
}

// PrepareLaunch chooses the session droid's arguments name, launched in
// dir (chooseDroidSession). A resumed session runs in the folder it ran in.
func PrepareLaunch(cfg Config, dir string, args []string) (Launch, error) {
	var chosen Session
	r := droidResolver{
		newSession: func() error {
			s, err := Expect(cfg, dir)
			if err != nil {
				return fmt.Errorf("the Droid session to launch: %w", err)
			}
			chosen = s
			return nil
		},
		byID: func(id string) (string, error) {
			s, err := Locate(cfg, id)
			if err != nil {
				return "", fmt.Errorf("--resume %s: %w", id, err)
			}
			chosen = s
			return s.ID, nil
		},
		latest: func() (string, error) {
			s, err := Latest(cfg, dir)
			if err != nil {
				return "", fmt.Errorf("--resume --last: %w", err)
			}
			chosen = s
			return s.ID, nil
		},
	}
	droidArgs, err := chooseDroidSession(args, r)
	if err != nil {
		return Launch{}, err
	}
	l := Launch{Session: chosen, Args: droidArgs, Dir: dir}
	if os.Getenv(HomeEnv) != "" {
		// droid resolves a relative one against its own folder, which may not
		// be this one: give it the home the stream watches.
		l.Env = []string{HomeEnv + "=" + cfg.Home}
	}
	repo := sessionfiles.NewCheckout(cfg.Repo)
	cwd := sessionfiles.Resolved(chosen.CWD)
	if chosen.CWD != "" && cwd != sessionfiles.Resolved(dir) && repo.Contains(cwd) {
		if info, err := os.Stat(chosen.CWD); err == nil && info.IsDir() {
			l.Dir = chosen.CWD
			l.Note = fmt.Sprintf("resuming Droid session %s in %s, where it ran", chosen.ID, repo.Relative(l.Dir))
		}
	}
	return l, nil
}

// BeforeStart notes a new session's folder again just before droid starts:
// the new session is the first new file since, so a session another droid
// starts there meanwhile isn't taken for it.
func (l *Launch) BeforeStart(cfg Config) error {
	if l.Session.ID != "" {
		return nil
	}
	s, err := Expect(cfg, l.Dir)
	if err != nil {
		return fmt.Errorf("the Droid session to launch: %w", err)
	}
	l.Session = s
	return nil
}
