package sessionsource

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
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
	encoded, err := capRecords(records)
	if err != nil {
		return nil, err
	}
	return joinRecords(encoded), nil
}

// capRecords returns records encoded as one records event body holds them
// (encodeRecords): each capped (encodeRecord), then the largest ones' images,
// then their content, replaced until the body fits maxBody.
func capRecords(records []transcript.Record) ([][]byte, error) {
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
	for bodySize(encoded) > maxBody {
		i := largest(encoded, replaced)
		if i < 0 {
			// Every record is a placeholder already; nothing is left to cut.
			break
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
	return encoded, nil
}

// bodyOverhead is the bytes of a records event body around its records.
const bodyOverhead = len(`{"records":[]}`)

// bodySize is len(joinRecords(encoded)), without making the body.
func bodySize(encoded [][]byte) int {
	n := bodyOverhead
	for i, b := range encoded {
		if i > 0 {
			n++
		}
		n += len(b)
	}
	return n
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

// cutContent cuts the long strings of content: a content array of blocks
// (text, thinking, tool input strings and an inlined tool result's output),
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
		if v, ok := block["result"]; ok && len(v) > maxString {
			if res, ok := cutResult(v); ok {
				block["result"] = res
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

// cutResult cuts the output of a tool result inlined in a tool_use block,
// as Pi's adapter writes it, as a result record's output is cut. An output
// holding images (an image-only result's content as JSON) is left whole:
// cutting it would stream truncated base64, so the caps drop its images
// first (dropImages), then cut what is left. ok is false when nothing was
// cut.
func cutResult(raw json.RawMessage) (json.RawMessage, bool) {
	var res map[string]json.RawMessage
	var out string
	if json.Unmarshal(raw, &res) != nil || json.Unmarshal(res["output"], &out) != nil || len(out) <= maxString {
		return raw, false
	}
	if _, images := dropOutputImages(out, ""); images {
		return raw, false
	}
	res["output"] = mustMarshal(cut(out), res["output"])
	return mustMarshal(res, raw), true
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

// dropImages returns r with each image of its content replaced by a text
// block saying what was omitted, so the message's text stays; limit names
// the cap that applied. ok is false when r has no image. The CLI's adapters
// pass images through as inline data: in content, a block of type "image"
// (Claude's source.data, Pi's data), replaced whatever its shape. Pi's
// adapter inlines a tool result into its tool_use block and writes an
// image-only result's content there as JSON in result.output (a screenshot,
// an image read), whose images are replaced in turn. Claude's adapter keeps
// no image of a tool result, so r.Result never holds one.
func dropImages(r transcript.Record, limit string) (transcript.Record, bool) {
	if !bytes.Contains(r.Content, []byte("image")) {
		return r, false
	}
	var blocks []json.RawMessage
	if json.Unmarshal(r.Content, &blocks) != nil {
		return r, false
	}
	changed := false
	for i, raw := range blocks {
		if !bytes.Contains(raw, []byte("image")) {
			continue
		}
		var block map[string]json.RawMessage
		if json.Unmarshal(raw, &block) != nil {
			continue
		}
		var typ string
		if json.Unmarshal(block["type"], &typ) == nil && typ == "image" {
			blocks[i] = mustMarshal(map[string]string{"type": transcript.ContentTypeText, "text": imageNote(len(raw), limit)}, raw)
			changed = true
			continue
		}
		var res map[string]json.RawMessage
		var out string
		if json.Unmarshal(block["result"], &res) != nil || json.Unmarshal(res["output"], &out) != nil {
			continue
		}
		if dropped, ok := dropOutputImages(out, limit); ok {
			// What is left is text, cut as cutResult cuts an output.
			res["output"] = mustMarshal(cut(dropped), res["output"])
			block["result"] = mustMarshal(res, block["result"])
			blocks[i] = mustMarshal(block, raw)
			changed = true
		}
	}
	if !changed {
		return r, false
	}
	r.Content = mustMarshal(blocks, r.Content)
	return r, true
}

// dropOutputImages returns a tool output that is a JSON array of content
// items holding an image as plain text: each text item's text and a note
// for each image, a line each, as Pi's adapter joins text items. ok is
// false when output has no image item.
func dropOutputImages(output, limit string) (string, bool) {
	if !strings.Contains(output, "image") {
		return output, false
	}
	var items []json.RawMessage
	if json.Unmarshal([]byte(output), &items) != nil {
		return output, false
	}
	lines := make([]string, len(items))
	changed := false
	for i, raw := range items {
		var item struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		_ = json.Unmarshal(raw, &item) //nolint:errcheck // an item that is not an object stays as it is
		switch item.Type {
		case "image":
			lines[i], changed = imageNote(len(raw), limit), true
		case transcript.ContentTypeText:
			lines[i] = item.Text
		default:
			lines[i] = string(raw)
		}
	}
	if !changed {
		return output, false
	}
	return strings.Join(lines, "\n"), true
}

func imageNote(size int, limit string) string {
	return fmt.Sprintf("[entire-stream: %d-byte image omitted, over the live stream's %s size limit]", size, limit)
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
