package claude

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHooksOffReadsManagedAndUserSettings(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	// managed is a managed settings folder holding the named documents.
	managed := func(name string, docs map[string]string) string {
		dir := filepath.Join(base, name)
		for file, content := range docs {
			path := filepath.Join(dir, file)
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	user := func(name, content string) string {
		return filepath.Join(managed(name, map[string]string{"settings.json": content}), "settings.json")
	}
	missing := filepath.Join(base, "missing")
	const file, dropIns, allOff, offMsg = "managed-settings.json", "managed-settings.d/", `{"disableAllHooks":true}`, "disable all hooks"
	for _, c := range []struct {
		name, managed, user, want string
	}{
		{"nothing", missing, filepath.Join(missing, "settings.json"), ""},
		{"hooks allowed", managed("m0", map[string]string{file: `{"permissions":{}}`}), user("u0", `{"hooks":{}}`), ""},
		{"managed off", managed("m1", map[string]string{file: allOff}), missing, offMsg},
		{"managed only", managed("m2", map[string]string{file: `{"allowManagedHooksOnly":true}`}), missing, "allow only managed hooks"},
		{"drop-in off", managed("m3", map[string]string{dropIns + "10-hooks.json": allOff}), missing, "managed-settings.d"},
		{"drop-in not json", managed("m4", map[string]string{dropIns + "10-hooks.txt": allOff, dropIns + ".hidden.json": allOff}), missing, ""},
		{"user off", missing, user("u1", allOff), offMsg},
		{"malformed", managed("m5", map[string]string{file: `{not json`}), missing, ""},
		// Merged in Claude's order, a later value winning.
		{"drop-in turns it back on", managed("m6", map[string]string{file: allOff, dropIns + "10-on.json": `{"disableAllHooks":false}`}), missing, ""},
		{"later drop-in wins", managed("m7", map[string]string{dropIns + "10-off.json": allOff, dropIns + "20-on.json": `{"disableAllHooks":false}`}), missing, ""},
		{"drop-in without the key keeps it", managed("m8", map[string]string{file: allOff, dropIns + "10.json": `{"permissions":{}}`}), missing, "managed-settings.json"},
		{"managed only, then off", managed("m9", map[string]string{file: `{"allowManagedHooksOnly":true}`, dropIns + "10.json": allOff}), missing, offMsg},
		{"over 1 MiB", managed("m10", map[string]string{file: `{"disableAllHooks":true,"x":"` + strings.Repeat("x", maxSettingsBytes) + `"}`}), missing, ""},
		{"a folder, not a file", managed("m11", map[string]string{file + "/x": allOff}), missing, ""},
	} {
		got := hooksOff(c.managed, c.user)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: hooksOff = %q, want %q", c.name, got, c.want)
		}
	}
}
