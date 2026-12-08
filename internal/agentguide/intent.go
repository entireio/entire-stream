package agentguide

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"strings"

	"github.com/entireio/entire-stream/internal/localfs"
)

// SettingsFile is Entire's shared settings for the repository, which the
// CLI reads session_intent from; localSettingsFile is the user's own layer,
// whose values win.
const (
	SettingsFile      = ".entire/settings.json"
	localSettingsFile = ".entire/settings.local.json"
)

// intentKey is the CLI's setting that asks agents to record a session
// intent (`echo "Entire-Session-Intent: <goal>"`), which entire stream list
// --live shows and the guide compares.
const intentKey = "session_intent"

// jsonTrue is session_intent's raw JSON value when it is on.
const jsonTrue = "true"

// maxSettingsBytes bounds a settings file init-agents reads.
const maxSettingsBytes = 1 << 20

// IntentState is whether the repository's agents are asked to record a
// session intent, read as the CLI reads it.
type IntentState int

const (
	// IntentNoSettings: the repository has no SettingsFile, so Entire isn't
	// set up in it and its agents record nothing.
	IntentNoSettings IntentState = iota
	// IntentOff: neither settings file turns session_intent on.
	IntentOff
	// IntentOn: the agents are asked to record an intent.
	IntentOn
	// IntentOffLocally: the user's own settings.local.json turns it off,
	// whatever SettingsFile says.
	IntentOffLocally
)

func (s IntentState) String() string {
	return [...]string{"no settings", "off", "on", "off locally"}[s]
}

// ReadIntent reads session_intent from the repository whose root is repo,
// merged as the CLI merges it: the local file's own value wins, and either
// file can turn it on.
func ReadIntent(repo string) (IntentState, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return 0, fmt.Errorf("open repository %s: %w", repo, err)
	}
	defer root.Close()
	shared, sharedSet, sharedExists, err := readIntentKey(root, SettingsFile)
	if err != nil {
		return 0, err
	}
	if !sharedExists {
		return IntentNoSettings, nil
	}
	local, localSet, _, err := readIntentKey(root, localSettingsFile)
	if err != nil {
		return 0, err
	}
	switch {
	case localSet && local:
		return IntentOn, nil
	case localSet && shared:
		return IntentOffLocally, nil
	case sharedSet && shared:
		return IntentOn, nil
	}
	return IntentOff, nil
}

// readIntentKey reads session_intent from one settings file: its value,
// whether the file sets it, and whether the file exists.
func readIntentKey(root *os.Root, name string) (value, set, exists bool, err error) {
	data, exists, err := readSettings(root, name)
	if err != nil || !exists {
		return false, false, exists, err
	}
	raw, set, err := intentValue(name, data)
	if err != nil || !set {
		return false, set, true, err
	}
	return string(raw) == jsonTrue, true, true, nil
}

// intentValue is session_intent's raw JSON value in a settings file, which
// must be an object whose session_intent, if any, is a boolean.
func intentValue(name string, data []byte) (json.RawMessage, bool, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, false, fmt.Errorf("read %s: %w", name, err)
	}
	if fields == nil {
		return nil, false, fmt.Errorf("read %s: not a JSON object", name)
	}
	raw, ok := fields[intentKey]
	if !ok {
		return nil, false, nil
	}
	if s := string(raw); s != jsonTrue && s != "false" {
		return nil, false, fmt.Errorf("read %s: %s is %s, not true or false", name, intentKey, raw)
	}
	return raw, true, nil
}

// readSettings reads a settings file under .entire, refusing a link (as
// init-agents refuses to write through one) and a file too large to be
// settings. A missing file or folder is no error.
func readSettings(root *os.Root, name string) (data []byte, exists bool, err error) {
	dir, file := path.Split(name)
	dir = strings.TrimSuffix(dir, "/")
	info, err := root.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspect %s: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, false, fmt.Errorf("%s is not a real folder (a link or a file)", dir)
	}
	sub, err := localfs.Child(root, dir)
	if err != nil {
		return nil, false, err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	info, err = sub.Lstat(file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspect %s: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%s is not a regular file (a link?): refusing to use it", name)
	}
	data, err = localfs.Read(sub, file, maxSettingsBytes)
	if err != nil {
		return nil, false, err //nolint:wrapcheck // localfs names the file
	}
	return data, true, nil
}

// intentFalse matches a session_intent key set to false.
var intentFalse = regexp.MustCompile(`("` + intentKey + `"\s*:\s*)false`)

// firstIndent is the indentation of a settings file's first key.
var firstIndent = regexp.MustCompile(`\n([ \t]+)"`)

// TurnOnIntent sets session_intent to true in the repository's
// SettingsFile, the shared settings a team commits, so every teammate's
// agents record their session's intent. It edits only that key, leaving the
// file's other keys, order and formatting as they were, and returns no
// Change when it is already on. It refuses to create the file (without it
// Entire isn't set up here), to write through a link, or to edit a file it
// can't edit unambiguously.
func TurnOnIntent(repo string) (Change, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return Change{}, fmt.Errorf("open repository %s: %w", repo, err)
	}
	defer root.Close()
	data, exists, err := readSettings(root, SettingsFile)
	if err != nil {
		return Change{}, err
	}
	if !exists {
		return Change{}, fmt.Errorf("no %s: Entire isn't set up in this repository; run entire enable first", SettingsFile)
	}
	raw, set, err := intentValue(SettingsFile, data)
	if err != nil {
		return Change{}, err
	}
	if set && string(raw) == jsonTrue {
		return Change{}, nil
	}
	edited, err := withIntentOn(string(data), set)
	if err != nil {
		return Change{}, err
	}
	if raw, set, err := intentValue(SettingsFile, []byte(edited)); err != nil || !set || string(raw) != jsonTrue {
		return Change{}, fmt.Errorf("couldn't set %s in %s safely: edit it by hand", intentKey, SettingsFile)
	}
	dir, file := path.Split(SettingsFile)
	sub, err := localfs.Child(root, strings.TrimSuffix(dir, "/"))
	if err != nil {
		return Change{}, err //nolint:wrapcheck // localfs names the folder
	}
	defer sub.Close()
	info, err := sub.Lstat(file)
	if err != nil {
		return Change{}, fmt.Errorf("inspect %s: %w", SettingsFile, err)
	}
	if err := localfs.WriteAtomic(sub, file, []byte(edited), info.Mode().Perm()); err != nil {
		return Change{}, err //nolint:wrapcheck // localfs names the file
	}
	return Change{Path: SettingsFile, What: "turned on " + intentKey + " in"}, nil
}

// withIntentOn is a settings file's text with session_intent set to true:
// a false value flipped where it stands, or the key added as the object's
// last, indented like its first key and with its line endings.
func withIntentOn(s string, set bool) (string, error) {
	if set {
		if n := len(intentFalse.FindAllStringIndex(s, -1)); n != 1 {
			return "", fmt.Errorf("%s names %s %d times: edit it by hand", SettingsFile, intentKey, n)
		}
		return intentFalse.ReplaceAllString(s, "${1}true"), nil
	}
	end := strings.LastIndexByte(s, '}')
	if end < 0 {
		return "", fmt.Errorf("%s is not a JSON object: edit it by hand", SettingsFile)
	}
	eol := "\n"
	if strings.Contains(s, "\r\n") {
		eol = "\r\n"
	}
	indent := "  "
	if m := firstIndent.FindStringSubmatch(s); m != nil {
		indent = m[1]
	}
	body := strings.TrimRight(s[:end], " \t\r\n")
	sep := ","
	if strings.HasSuffix(body, "{") {
		sep = ""
	}
	return body + sep + eol + indent + `"` + intentKey + `": true` + eol + s[end:], nil
}
