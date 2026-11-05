package pi

import (
	"path/filepath"
	"testing"
)

// resolveHome follows Pi's rule for $PI_CODING_AGENT_DIR.
func TestPiHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	abs := func(p string) string {
		a, err := filepath.Abs(p)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	for env, want := range map[string]string{
		"":         filepath.Join(home, ".pi", "agent"),
		"~":        home,
		"~/x":      filepath.Join(home, "x"),
		"~x":       abs("~x"),
		"rel/home": abs("rel/home"),
	} {
		if got, err := resolveHome(env); err != nil || got != want {
			t.Errorf("resolveHome(%q) = %q, %v; want %q", env, got, err, want)
		}
	}
}
