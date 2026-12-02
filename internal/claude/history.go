package claude

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
)

// History is the conversation so far of session s, from its transcript
// (read through the session's store), as messages: prompts are user
// text, Claude's are as they came; what a resumed console shows first.
// At most limit messages, the latest.
func History(s Session, limit int) ([]Message, error) {
	if s.store == nil {
		return nil, errors.New("claude: History needs a session from Locate or Expect")
	}
	name, _, err := s.store.file(s.ID)
	if err != nil {
		return nil, err
	}
	f, err := s.store.openRead(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var r streamReader
	var out []Message
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 64<<20)
	for sc.Scan() {
		var l line
		if json.Unmarshal(sc.Bytes(), &l) != nil || (l.Type != "assistant" && l.Type != roleUser) || l.Message == nil {
			continue
		}
		for _, o := range r.message(l) {
			if o.Kind == OutMessage && len(o.Message.Blocks) > 0 {
				out = append(out, o.Message)
			}
			// Only the latest are kept while reading: a long session's
			// transcript isn't held whole for its last limit messages.
			if limit > 0 && len(out) >= 2*limit {
				n := copy(out, out[len(out)-limit:])
				clear(out[n:])
				out = out[:n]
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read the transcript: %w", err)
	}
	if len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}
