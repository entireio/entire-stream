package agentguide

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

// HookRecordFile is where init-agents records what it created in the
// agents' hook files (the file itself, "hooks", an event's list), relative
// to the repository's root: --remove deletes a container left empty only
// when init-agents created it, so a key the user had before stays. It is
// committed with the hook files, so whoever runs --remove knows.
const HookRecordFile = ".entire/stream-hooks.json"

// hookRecord is HookRecordFile's content.
type hookRecord struct {
	About   string              `json:"about"`
	Created map[string][]string `json:"created"`
}

const hookRecordAbout = "Written by `entire stream init-agents`: what it created in the agents' hook files, so `--remove` takes out only that."

// readHookRecord reads HookRecordFile (an empty record when missing). A
// record that is a link, or that isn't init-agents' (not its JSON), is an
// error on install; on remove (lenient) it is no record: no container is
// deleted, and the file is left alone.
func readHookRecord(root *os.Root, lenient bool) (hookRecord, bool, error) {
	rec := hookRecord{About: hookRecordAbout, Created: map[string][]string{}}
	data, err := inspect(root, HookRecordFile, lenient)
	if err != nil || data == nil {
		return rec, false, err
	}
	var got hookRecord
	err = json.Unmarshal(data, &got)
	if err == nil && got.About != hookRecordAbout && got.Created == nil {
		err = errors.New("it has neither init-agents' about nor its created")
	}
	if err != nil {
		if lenient {
			return rec, false, nil // someone else's file: left alone
		}
		return rec, true, fmt.Errorf("%s isn't init-agents' record (%w): move it away, then run again", HookRecordFile, err)
	}
	for k, v := range got.Created {
		rec.Created[k] = v
	}
	return rec, true, nil
}

// write writes the record, or deletes it when nothing is left in it (after
// a remove).
func (r hookRecord) write(root *os.Root) (Change, error) {
	if len(r.Created) == 0 {
		if err := removeFile(root, HookRecordFile); err != nil {
			return Change{}, err
		}
		return Change{Path: HookRecordFile, What: deleted}, nil
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return Change{}, fmt.Errorf("%s: %w", HookRecordFile, err)
	}
	_, existed, err := readHookRecord(root, false)
	if err != nil {
		return Change{}, err
	}
	if err := writeFile(root, HookRecordFile, append(data, '\n')); err != nil {
		return Change{}, err
	}
	return Change{Path: HookRecordFile, What: made(existed)}, nil
}
