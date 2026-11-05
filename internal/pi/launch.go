package pi

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

const (
	// HomeEnv selects Pi's home, as it does for pi.
	HomeEnv = "PI_CODING_AGENT_DIR"
	// SessionDirEnv moves Pi's sessions out of its home, over the
	// sessionDir setting; refused as the setting is.
	SessionDirEnv = "PI_CODING_AGENT_SESSION_DIR"
)

// Home is Pi's home as Pi resolves it: $PI_CODING_AGENT_DIR, else
// ~/.pi/agent; "~" and a leading "~/" are the user's home.
func Home() (string, error) { return resolveHome(os.Getenv(HomeEnv)) }

func resolveHome(home string) (string, error) {
	if home == "" || home == "~" || strings.HasPrefix(home, "~/") {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		switch home {
		case "":
			home = filepath.Join(userHome, ".pi", "agent")
		case "~":
			home = userHome
		default:
			home = filepath.Join(userHome, home[2:])
		}
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Pi home: %w", err)
	}
	return abs, nil
}

// Launch is how pi is run for one session.
type Launch struct {
	Session Session
	Args    []string // pi's, always with --session <file>
	Dir     string   // where pi runs
	Note    string   // a status line about the choice, or ""
}

// PrepareLaunch chooses the session file pi's arguments name, launched in
// dir (choosePiSession). A resumed session runs in the folder it ran in.
// It refuses a sessionDir setting where pi runs, and in the environment.
func PrepareLaunch(cfg Config, dir string, args []string) (Launch, error) {
	var chosen Session
	pick := func(s Session, err error) (string, error) {
		if err != nil {
			return "", err
		}
		chosen = s
		return s.File, nil
	}
	launching := func(file string, err error) (string, error) {
		if err != nil {
			return "", fmt.Errorf("the Pi session to launch: %w", err)
		}
		return file, nil
	}
	r := piResolver{
		newFile: func() (string, error) { return launching(pick(Expect(cfg, dir, ""))) },
		byPath: func(p string) (string, error) {
			abs, err := filepath.Abs(p)
			if err != nil {
				return "", fmt.Errorf("--session %s: %w", p, err)
			}
			return launching(pick(Expect(cfg, dir, abs)))
		},
		byID: func(prefix string) (string, error) {
			file, err := pick(Locate(cfg, prefix))
			if err != nil {
				return "", fmt.Errorf("--session %s: %w", prefix, err)
			}
			return file, nil
		},
		latest: func() (string, error) {
			l, err := Latest(cfg, dir)
			if errors.Is(err, ErrUnknownSession) {
				return "", nil
			}
			if err != nil {
				return "", fmt.Errorf("--continue: %w", err)
			}
			return pick(Expect(cfg, dir, l.File))
		},
	}
	// Pi reads <its cwd>/.pi/settings.json: check where it runs, before
	// --session or --continue look in the default folders, which such a
	// setting, or the environment, moves.
	if v := os.Getenv(SessionDirEnv); v != "" {
		return Launch{}, fmt.Errorf("pi: %w in the environment (%s=%q): entire stream pi follows Pi's default session folders only; unset it to stream", ErrSessionDirSet, SessionDirEnv, v)
	}
	if err := CheckSessionDir(cfg, dir); err != nil {
		return Launch{}, err
	}
	_, piArgs, err := choosePiSession(args, r)
	if err != nil {
		return Launch{}, err
	}
	l := Launch{Session: chosen, Args: piArgs, Dir: dir}
	repo := sessionfiles.NewCheckout(cfg.Repo)
	cwd := sessionfiles.Resolved(chosen.CWD)
	if chosen.CWD != "" && cwd != sessionfiles.Resolved(dir) && repo.Contains(cwd) {
		if info, err := os.Stat(chosen.CWD); err == nil && info.IsDir() {
			if err := CheckSessionDir(cfg, chosen.CWD); err != nil {
				return Launch{}, err
			}
			l.Dir = chosen.CWD
			l.Note = fmt.Sprintf("resuming Pi session %s in %s, where it ran", chosen.ID, repo.Relative(l.Dir))
		}
	}
	return l, nil
}
