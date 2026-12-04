package pi

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// runningCall is the assistant entry of a bash call of command, not yet
// answered.
func runningCall(command string) string {
	return `{"type":"message","id":"a1","message":{"role":"assistant","content":[{"type":"thinking","thinking":"run it"},{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"` + command + `"}}]}}`
}

// answered is the tool result that follows a call.
const answered = `{"type":"message","id":"r1","message":{"role":"toolResult","toolCallId":"c1","content":[{"type":"text","text":"ok"}]}}`

// writeRunningSession writes session id, run in cwd, with entries after its
// header, into cwd's folder of Pi's home, modified at mod.
func writeRunningSession(t *testing.T, home, cwd, id string, mod time.Time, entries ...string) {
	t.Helper()
	file := filepath.Join(home, "sessions", folderName(cwd), "2026-12-02T10-00-00-000Z_"+id+".jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	quoted, err := json.Marshal(cwd) // Windows paths hold backslashes
	if err != nil {
		t.Fatal(err)
	}
	header := `{"type":"session","version":3,"id":"` + id + `","timestamp":"2026-12-02T10:00:00.000Z","cwd":` + string(quoted) + `}`
	if err := os.WriteFile(file, []byte(header+"\n"+strings.Join(entries, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(file, mod, mod); err != nil {
		t.Fatal(err)
	}
}

const (
	runningA = "1a2b3c4d-0000-4000-8000-00000000000a"
	runningB = "1a2b3c4d-0000-4000-8000-00000000000b"
	streamPi = "entire stream pi"
)

func runningConfig(t *testing.T) (Config, string) {
	t.Helper()
	repo, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return Config{Repo: repo, PiHome: t.TempDir()}, repo
}

func TestRunningFindsTheSessionRunningTheCommand(t *testing.T) {
	cfg, repo := runningConfig(t)
	now := time.Now()
	writeRunningSession(t, cfg.PiHome, repo, runningA, now, `{"type":"message","id":"u1","message":{"role":"user","content":[{"type":"text","text":"stream this"}]}}`, runningCall(streamPi))
	writeRunningSession(t, cfg.PiHome, filepath.Join(repo, "sub"), runningB, now, runningCall("ls"))
	s, err := Running(cfg, streamPi)
	if err != nil || s.ID != runningA || s.CWD != repo {
		t.Fatalf("Running = %+v, %v; want session %s", s, err, runningA)
	}
}

func TestRunningSkipsAnsweredCallsOtherCommandsAndOldFiles(t *testing.T) {
	for name, write := range map[string]func(cfg Config, repo string){
		"answered": func(cfg Config, repo string) {
			writeRunningSession(t, cfg.PiHome, repo, runningA, time.Now(), runningCall(streamPi), answered)
		},
		"another command": func(cfg Config, repo string) {
			writeRunningSession(t, cfg.PiHome, repo, runningA, time.Now(), runningCall("ls -la"))
		},
		"old": func(cfg Config, repo string) {
			writeRunningSession(t, cfg.PiHome, repo, runningA, time.Now().Add(-time.Hour), runningCall(streamPi))
		},
		"outside the checkout": func(cfg Config, _ string) {
			writeRunningSession(t, cfg.PiHome, t.TempDir(), runningA, time.Now(), runningCall(streamPi))
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, repo := runningConfig(t)
			write(cfg, repo)
			if s, err := Running(cfg, streamPi); !errors.Is(err, ErrUnknownSession) {
				t.Fatalf("Running = %+v, %v; want ErrUnknownSession", s, err)
			}
		})
	}
}

func TestRunningRefusesTwoSessionsRunningTheCommand(t *testing.T) {
	cfg, repo := runningConfig(t)
	writeRunningSession(t, cfg.PiHome, repo, runningA, time.Now(), runningCall(streamPi))
	writeRunningSession(t, cfg.PiHome, filepath.Join(repo, "sub"), runningB, time.Now(), runningCall(streamPi+" --context work"))
	if s, err := Running(cfg, streamPi); !errors.Is(err, ErrSeveralRunning) {
		t.Fatalf("Running = %+v, %v; want ErrSeveralRunning", s, err)
	}
}
