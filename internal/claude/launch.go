package claude

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/entireio/entire-stream/internal/sessionfiles"
)

// HomeEnv selects Claude's home, as it does for claude.
const HomeEnv = "CLAUDE_CONFIG_DIR"

// Home is Claude's home: $CLAUDE_CONFIG_DIR, else ~/.claude.
func Home() (string, error) {
	home := os.Getenv(HomeEnv)
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home: %w", err)
		}
		home = filepath.Join(userHome, ".claude")
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", fmt.Errorf("resolve Claude home: %w", err)
	}
	return abs, nil
}

// Launch is how claude is run for one session.
type Launch struct {
	Session Session
	Args    []string // claude's, naming the session
	Dir     string   // where claude runs
	Note    string   // a status line about the choice, or ""
}

// PrepareLaunch chooses the session claude's arguments name, launched in
// dir (chooseSession). A session --resume names runs in the folder it ran
// in, whose project store holds its transcript, when that differs and
// still exists; it must be in the checkout.
func PrepareLaunch(cfg Config, dir string, args []string) (Launch, error) {
	latest := func() (string, error) {
		l, err := Latest(cfg, dir)
		if errors.Is(err, ErrUnknownSession) {
			return "", fmt.Errorf("--continue: there is no Claude session to continue in %s; start one without --continue: %w", dir, err)
		}
		if err != nil {
			return "", fmt.Errorf("--continue: %w", err)
		}
		return l.ID, nil
	}
	id, claudeArgs, resumed, err := chooseSession(args, latest, newSessionID)
	if err != nil {
		return Launch{}, err
	}
	l := Launch{Args: claudeArgs, Dir: dir}
	if resumed {
		s, err := Locate(cfg, id)
		switch {
		case err == nil:
			if info, err := os.Stat(s.Dir); err == nil && info.IsDir() && sessionfiles.Resolved(s.Dir) != sessionfiles.Resolved(dir) {
				l.Dir = s.Dir
				l.Note = fmt.Sprintf("resuming Claude session %s in %s, where it ran", id, sessionfiles.NewCheckout(cfg.Repo).Relative(s.Dir))
			}
			l.Session = s
			return l, nil
		case !errors.Is(err, ErrUnknownSession) && !errors.Is(err, ErrUnreadable):
			return Launch{}, fmt.Errorf("the Claude session to resume: %w", err)
		}
	}
	// A new session, one that doesn't exist yet, or one whose transcript
	// doesn't say where it ran (claude still resumes it).
	if l.Session, err = Expect(cfg, l.Dir, id); err != nil {
		return Launch{}, fmt.Errorf("the Claude session to launch: %w", err)
	}
	return l, nil
}

// newSessionID is a random (version 4) UUID, as claude's --session-id needs.
func newSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate a session ID: %w", err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
}
