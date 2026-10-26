package sessionsource

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/entireio/cli/transcript"
)

// Size caps. The server refuses an oversized event for good, which would
// block the stream, so content is capped deterministically: the same record
// always gives the same capped record.
const (
	// maxString caps text, thinking, tool input strings and tool output.
	maxString = 256 << 10
	// maxRecord caps one encoded record; above it its images are replaced
	// by a note, then, if it is still over, its content by a placeholder.
	maxRecord = 1 << 20
	// maxBody caps one event body; above it the largest records' images,
	// then their content, are replaced until it fits.
	maxBody = 2 << 20
)

// encodeRecords returns a records event body. Records within the caps are
// encoded as they are, so folding them gives exactly what transcript.Convert
// gives; only a record a cap applies to is changed.
func encodeRecords(records []transcript.Record) (json.RawMessage, error) {
	encoded := make([][]byte, len(records))
	for i, r := range records {
		b, err := encodeRecord(r)
		if err != nil {
			return nil, err
		}
		encoded[i] = b
	}
	records = slices.Clone(records) // images are dropped in place
	replaced := make([]bool, len(records))
	imagesDropped := make([]bool, len(records))
	for {
		body := joinRecords(encoded)
		if len(body) <= maxBody {
			return body, nil
		}
		i := largest(encoded, replaced)
		if i < 0 {
			// Every record is a placeholder already; nothing is left to cut.
			return body, nil
		}
		r := records[i]
		if !imagesDropped[i] {
			imagesDropped[i] = true
			if without, ok := dropImages(r, "event"); ok {
				// Encoded as the record cap encodes, so long strings stay cut.
				b, err := encodeRecord(without)
				if err != nil {
					return nil, err
				}
				// The images were cut first; the record may still be the
				// largest, which replaces its content next.
				records[i], encoded[i] = without, b
				continue
			}
		}
		b, err := json.Marshal(placeholder(r, len(encoded[i]), "event"))
		if err != nil {
			return nil, fmt.Errorf("encoding record: %w", err)
		}
		encoded[i], replaced[i] = b, true
	}
}

func joinRecords(encoded [][]byte) json.RawMessage {
	var body bytes.Buffer
	body.WriteString(`{"records":[`)
	for i, b := range encoded {
		if i > 0 {
			body.WriteByte(',')
		}
		body.Write(b)
	}
	body.WriteString(`]}`)
	return body.Bytes()
}

// largest returns the index of the largest record not replaced yet, or -1.
func largest(encoded [][]byte, replaced []bool) int {
	best := -1
	for i, b := range encoded {
		if !replaced[i] && (best < 0 || len(b) > len(encoded[best])) {
			best = i
		}
	}
	return best
}

// encodeRecord encodes r, cutting long strings, then replacing images and
// then content while it is still over maxRecord.
func encodeRecord(r transcript.Record) ([]byte, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("encoding record: %w", err)
	}
	// A string inside content is never longer than the encoded content, so
	// a record whose content and output are short has nothing to cut.
	long := len(r.Content) > maxString || (r.Result != nil && len(r.Result.Output) > maxString)
	if !long && len(b) <= maxRecord {
		return b, nil
	}
	if long {
		r = cutStrings(r)
		if b, err = json.Marshal(r); err != nil {
			return nil, fmt.Errorf("encoding record: %w", err)
		}
	}
	if len(b) <= maxRecord {
		return b, nil
	}
	if without, ok := dropImages(r, "record"); ok {
		wb, err := json.Marshal(without)
		if err != nil {
			return nil, fmt.Errorf("encoding record: %w", err)
		}
		if len(wb) <= maxRecord {
			return wb, nil
		}
	}
	b, err = json.Marshal(placeholder(r, len(b), "record"))
	if err != nil {
		return nil, fmt.Errorf("encoding record: %w", err)
	}
	return b, nil
}

// cutStrings returns r with its long text, thinking, tool input strings and
// tool output cut to maxString.
func cutStrings(r transcript.Record) transcript.Record {
	if r.Result != nil && len(r.Result.Output) > maxString {
		res := *r.Result
		res.Output = cut(res.Output)
		r.Result = &res
	}
	if len(r.Content) > maxString {
		r.Content = cutContent(r.Content)
	}
	return r
}

// cutContent cuts the long strings of content: a content array of blocks,
// or a bare string. Blocks with nothing to cut keep their bytes.
func cutContent(content json.RawMessage) json.RawMessage {
	var str string
	if json.Unmarshal(content, &str) == nil {
		return mustMarshal(cut(str), content)
	}
	var blocks []json.RawMessage
	if json.Unmarshal(content, &blocks) != nil {
		return content
	}
	changed := false
	for i, raw := range blocks {
		if len(raw) <= maxString {
			continue
		}
		var block map[string]json.RawMessage
		if json.Unmarshal(raw, &block) != nil {
			continue
		}
		cutBlock := false
		for _, key := range []string{"text", "thinking"} {
			var s string
			if v, ok := block[key]; ok && len(v) > maxString && json.Unmarshal(v, &s) == nil && len(s) > maxString {
				block[key] = mustMarshal(cut(s), v)
				cutBlock = true
			}
		}
		if v, ok := block["input"]; ok && len(v) > maxString {
			if in, ok := cutValue(v); ok {
				block["input"] = in
				cutBlock = true
			}
		}
		if cutBlock {
			blocks[i] = mustMarshal(block, raw)
			changed = true
		}
	}
	if !changed {
		return content
	}
	return mustMarshal(blocks, content)
}

// cutValue cuts every long string in a JSON value, such as a tool input.
// ok is false when nothing was cut.
func cutValue(raw json.RawMessage) (json.RawMessage, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return raw, false
	}
	v, changed := cutAny(v)
	if !changed {
		return raw, false
	}
	return mustMarshal(v, raw), true
}

func cutAny(v any) (any, bool) {
	switch x := v.(type) {
	case string:
		if len(x) > maxString {
			return cut(x), true
		}
	case []any:
		changed := false
		for i, e := range x {
			var c bool
			if x[i], c = cutAny(e); c {
				changed = true
			}
		}
		return x, changed
	case map[string]any:
		changed := false
		for k, e := range x {
			var c bool
			if x[k], c = cutAny(e); c {
				changed = true
			}
		}
		return x, changed
	}
	return v, false
}

// cut shortens s to maxString bytes on a rune boundary and appends a
// visible marker.
func cut(s string) string { return cutTo(s, maxString) }

// cutTo shortens s to limit bytes on a rune boundary and appends a visible
// marker.
func cutTo(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	n := limit
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + fmt.Sprintf("\n\n[entire-stream: truncated %d of %d bytes]", len(s)-n, len(s))
}

// dropImages returns r with each image block of its content replaced by a
// text block saying what was omitted, so the message's text stays; limit
// names the cap that applied. ok is false when r has no image block. The
// CLI's adapters pass images through as inline data (Claude's source.data,
// Pi's data); a block of type "image" is replaced whatever its shape.
func dropImages(r transcript.Record, limit string) (transcript.Record, bool) {
	if !bytes.Contains(r.Content, []byte(`"image"`)) {
		return r, false
	}
	var blocks []json.RawMessage
	if json.Unmarshal(r.Content, &blocks) != nil {
		return r, false
	}
	changed := false
	for i, raw := range blocks {
		var block struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(raw, &block) != nil || block.Type != "image" {
			continue
		}
		note := fmt.Sprintf("[entire-stream: %d-byte image omitted, over the live stream's %s size limit]", len(raw), limit)
		blocks[i] = mustMarshal(map[string]string{"type": transcript.ContentTypeText, "text": note}, raw)
		changed = true
	}
	if !changed {
		return r, false
	}
	r.Content = mustMarshal(blocks, r.Content)
	return r, true
}

// placeholder returns r with its content and tool output replaced by a
// short note saying what was omitted. size is the encoded record's size and
// limit names the cap that applied.
func placeholder(r transcript.Record, size int, limit string) transcript.Record {
	note := fmt.Sprintf("[entire-stream: %d bytes omitted, over the live stream's %s size limit]", size, limit)
	if r.Result != nil {
		res := *r.Result
		res.Output = note
		r.Result = &res
	}
	if len(r.Content) > 0 {
		r.Content = mustMarshal([]map[string]string{{"type": transcript.ContentTypeText, "text": note}}, r.Content)
	}
	return r
}

// mustMarshal encodes v, which holds only values decoded from JSON or plain
// strings and so always encodes; fallback is returned if it somehow fails.
func mustMarshal(v any, fallback json.RawMessage) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return fallback
	}
	return b
}
