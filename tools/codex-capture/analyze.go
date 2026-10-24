package main

// The analysis of a capture: the four answers the Codex stream design needs,
// computed from the recorded files alone so it can be rerun and tested.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
)

const (
	connObserver     = "observer"
	connSubscriber   = "subscriber"
	methodStarted    = "thread/started"
	methodItemDone   = "item/completed"
	evSubscribed     = "subscribed"
	evSubscribing    = "subscribing"
	evSubscribeError = "subscribe-error"
	evReadable       = "readable"
	evReadError      = "read-error"
	evLoadedList     = "loaded-list"
	answerYes        = "yes"
)

// validThreadID guards thread IDs before they go into a file name or glob.
var validThreadID = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// recMsg is one line of messages.jsonl, with the parts of msg we use.
type recMsg struct {
	At   int64           `json:"at"`
	Conn string          `json:"conn"`
	Seq  int             `json:"seq"`
	Msg  json.RawMessage `json:"msg"`

	method, thread, itemID, turnID string
	item                           json.RawMessage
	request                        bool // a server request: method and id
}

// threadEvent is one line of threads.jsonl.
type threadEvent struct {
	At     int64           `json:"at"`
	Thread string          `json:"thread"`
	Event  string          `json:"event"`
	Detail json.RawMessage `json:"detail,omitempty"`
}

// item is the part of a live or rollout item we compare.
type item struct {
	ID   string          `json:"id"`
	Type string          `json:"type"`
	raw  json.RawMessage // the whole item
	turn string          // the history turn's ID
}

// capture is everything read from the output folder.
type capture struct {
	dir     string
	msgs    []recMsg
	events  []threadEvent
	skipped map[string]int // file -> lines that didn't decode
}

// analyze reads the recorded files in dir and renders the report.
func analyze(dir string) (string, error) {
	c := &capture{dir: dir, skipped: map[string]int{}}
	if err := readLines(c, "messages.jsonl", func(line []byte) bool {
		var m recMsg
		if json.Unmarshal(line, &m) != nil {
			return false
		}
		m.fill()
		c.msgs = append(c.msgs, m)
		return true
	}); err != nil {
		return "", err
	}
	if err := readLines(c, "threads.jsonl", func(line []byte) bool {
		var e threadEvent
		if json.Unmarshal(line, &e) != nil || e.Thread == "" {
			return false
		}
		c.events = append(c.events, e)
		return true
	}); err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString("# Codex capture report\n")
	for _, name := range slices.Sorted(maps.Keys(c.skipped)) {
		fmt.Fprintf(&b, "\n%s: %d lines skipped (not decodable)\n", name, c.skipped[name])
	}
	threads := c.threadIDs()
	if len(threads) == 0 {
		b.WriteString("\nNo threads were noticed.\n")
	}
	for _, t := range threads {
		c.renderThread(&b, t)
	}
	c.renderRequests(&b)
	return b.String(), nil
}

// renderRequests lists the server requests (approvals, tool calls) each
// connection received, so a stalled one is visible.
func (c *capture) renderRequests(b *strings.Builder) {
	b.WriteString("\n## Server requests\n\n")
	for _, conn := range []string{connObserver, connSubscriber} {
		counts := map[string]int{}
		n := 0
		for _, m := range c.msgs {
			if m.Conn == conn && m.request {
				counts[m.method]++
				n++
			}
		}
		var parts []string
		for _, method := range slices.Sorted(maps.Keys(counts)) {
			parts = append(parts, fmt.Sprintf("%s ×%d", method, counts[method]))
		}
		fmt.Fprintf(b, "- %s: %d: %s\n", conn, n, list(parts))
	}
}

// readLines calls decode for each non-empty line of dir/name, counting the
// lines it rejects. A missing file reads as empty.
func readLines(c *capture, name string, decode func([]byte) bool) error {
	f, err := os.Open(filepath.Join(c.dir, name)) //nolint:gosec // a file in the capture folder the user named
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open %s: %w", name, err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), codexFrameLimit+1<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) > 0 && !decode(line) {
			c.skipped[name]++
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("read %s: %w", name, err)
	}
	return nil
}

// fill extracts the method, thread and item from the raw message.
func (m *recMsg) fill() {
	var v struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			ThreadID string          `json:"threadId"`
			TurnID   string          `json:"turnId"`
			ItemID   string          `json:"itemId"`
			Item     json.RawMessage `json:"item"`
			Thread   struct {
				ID string `json:"id"`
			} `json:"thread"`
		} `json:"params"`
	}
	decodeLenient(m.Msg, &v)
	m.method, m.thread, m.itemID, m.item = v.Method, v.Params.ThreadID, v.Params.ItemID, v.Params.Item
	m.turnID = v.Params.TurnID
	m.request = v.Method != "" && len(v.ID) > 0 && string(v.ID) != "null"
	if m.thread == "" {
		m.thread = v.Params.Thread.ID
	}
	if m.itemID == "" && len(m.item) > 0 {
		var it item
		decodeLenient(m.item, &it)
		m.itemID = it.ID
	}
}

// threadIDs lists the threads in threads.jsonl in order of first notice.
func (c *capture) threadIDs() []string {
	var ids []string
	for _, e := range c.events {
		if !slices.Contains(ids, e.Thread) {
			ids = append(ids, e.Thread)
		}
	}
	return ids
}

func (c *capture) eventsOf(t string) []threadEvent {
	var out []threadEvent
	for _, e := range c.events {
		if e.Thread == t {
			out = append(out, e)
		}
	}
	return out
}

func (c *capture) msgsOf(conn, t string) []recMsg {
	var out []recMsg
	for _, m := range c.msgs {
		if m.Conn == conn && m.thread == t {
			out = append(out, m)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

func (c *capture) renderThread(b *strings.Builder, t string) {
	fmt.Fprintf(b, "\n## Thread %s\n", t)
	if !validThreadID.MatchString(t) {
		b.WriteString("\nThe thread ID is not a UUID: its history and rollout were not collected.\n")
	}
	c.renderBroadcast(b, t)
	live := c.liveItems(t)
	hist, histOK := c.historyItems(t)
	roll, rollMissing := c.rolloutItems(t)
	renderIDs(b, live, hist, histOK, roll, rollMissing)
	c.renderTurns(b, t, hist)
	renderContent(b, live, roll)
	c.renderTiming(b, t, live)
}

// renderBroadcast answers question 1 from the observer's messages.
func (c *capture) renderBroadcast(b *strings.Builder, t string) {
	obs := c.msgsOf(connObserver, t)
	sub := c.msgsOf(connSubscriber, t)
	evs := c.eventsOf(t)
	b.WriteString("\n### 1. Broadcast\n\n")

	started := answerYes
	if !slices.ContainsFunc(obs, func(m recMsg) bool { return m.method == methodStarted }) {
		seen := slices.ContainsFunc(sub, func(m recMsg) bool { return m.method == methodStarted }) ||
			slices.ContainsFunc(evs, func(e threadEvent) bool { return e.Event == evLoadedList })
		started = conclusion(seen, "the thread was not seen otherwise")
	}
	fmt.Fprintf(b, "- thread/started to a non-subscribed client: %s\n", started)

	items := answerYes
	if !slices.ContainsFunc(obs, isItem) {
		subAt, subscribed := firstEvent(evs, evSubscribed)
		after := subscribed && slices.ContainsFunc(sub, func(m recMsg) bool { return isItem(m) && m.At > subAt })
		items = conclusion(after, "no items after subscribing")
	}
	fmt.Fprintf(b, "- item notifications to a non-subscribed client: %s\n", items)

	before := "no"
	subAt, subscribed := firstEvent(evs, evSubscribed)
	if slices.ContainsFunc(sub, func(m recMsg) bool { return isItem(m) && (!subscribed || m.At < subAt) }) {
		before = answerYes
	}
	fmt.Fprintf(b, "- item notifications to the subscriber before it subscribed: %s\n", before)
}

func conclusion(conclusive bool, why string) string {
	if conclusive {
		return "no (conclusive)"
	}
	return "no (inconclusive: " + why + ")"
}

func isItem(m recMsg) bool { return strings.HasPrefix(m.method, "item/") }

func firstEvent(evs []threadEvent, name string) (int64, bool) {
	for _, e := range evs {
		if e.Event == name {
			return e.At, true
		}
	}
	return 0, false
}

// liveItems are the subscriber's item/completed items, by ID.
func (c *capture) liveItems(t string) map[string]item {
	out := map[string]item{}
	for _, m := range c.msgsOf(connSubscriber, t) {
		if m.method != methodItemDone || len(m.item) == 0 {
			continue
		}
		it := item{raw: m.item}
		decodeLenient(m.item, &it)
		if it.ID != "" {
			out[it.ID] = it
		}
	}
	return out
}

// historyItems are turns[].items[] over every page of history-<t>.json.
func (c *capture) historyItems(t string) (map[string]item, bool) {
	if !validThreadID.MatchString(t) {
		return nil, false
	}
	data, err := os.ReadFile(filepath.Join(c.dir, "history-"+t+".json")) //nolint:gosec // a file in the capture folder, UUID-checked name
	if err != nil {
		return nil, false
	}
	var h struct {
		Pages []struct {
			Data []struct {
				ID    string            `json:"id"`
				Items []json.RawMessage `json:"items"`
			} `json:"data"`
		} `json:"pages"`
	}
	decodeLenient(data, &h)
	out := map[string]item{}
	for _, p := range h.Pages {
		for _, turn := range p.Data {
			for _, raw := range turn.Items {
				it := item{raw: raw, turn: turn.ID}
				decodeLenient(raw, &it)
				if it.ID != "" {
					out[it.ID] = it
				}
			}
		}
	}
	return out, true
}

// rolloutItems are the event_msg item_completed items of rollout-<t>.jsonl;
// missing says why there are none when the file is absent or unreadable.
func (c *capture) rolloutItems(t string) (items map[string]item, missing string) {
	const notFound = "not found (no rollout file was copied for this thread)"
	if !validThreadID.MatchString(t) {
		return nil, notFound
	}
	name := "rollout-" + t + ".jsonl"
	if _, err := os.Stat(filepath.Join(c.dir, name)); errors.Is(err, fs.ErrNotExist) {
		return nil, notFound
	} else if err != nil {
		return nil, "unreadable: " + err.Error()
	}
	out := map[string]item{}
	err := readLines(c, name, func(line []byte) bool {
		var l struct {
			Type    string `json:"type"`
			Payload struct {
				Type string          `json:"type"`
				Item json.RawMessage `json:"item"`
			} `json:"payload"`
		}
		if json.Unmarshal(line, &l) != nil {
			return false
		}
		if l.Type == "event_msg" && l.Payload.Type == "item_completed" {
			it := item{raw: l.Payload.Item}
			decodeLenient(l.Payload.Item, &it)
			if it.ID != "" {
				out[it.ID] = it
			}
		}
		return true
	})
	if err != nil {
		return nil, "unreadable: " + err.Error()
	}
	return out, ""
}

// renderIDs answers question 2.
func renderIDs(b *strings.Builder, live, hist map[string]item, histOK bool, roll map[string]item, rollMissing string) {
	rollOK := rollMissing == ""
	b.WriteString("\n### 2. Item IDs\n\n")
	fmt.Fprintf(b, "- live item IDs: %d\n", len(live))
	if histOK {
		fmt.Fprintf(b, "- history item IDs: %d\n", len(hist))
	} else {
		b.WriteString("- history: not collected\n")
	}
	if rollOK {
		fmt.Fprintf(b, "- rollout item IDs: %d\n", len(roll))
	} else {
		fmt.Fprintf(b, "- rollout: %s\n", rollMissing)
	}
	sets := []struct {
		name string
		ids  map[string]item
		ok   bool
	}{{"live", live, true}, {"history", hist, histOK}, {"rollout", roll, rollOK}}
	for i, s := range sets {
		if !s.ok {
			continue
		}
		var only, missing []string
		for id := range unionIDs(sets[0].ids, sets[1].ids, sets[2].ids) {
			_, in := s.ids[id]
			others := 0
			for j, o := range sets {
				if _, ok := o.ids[id]; j != i && o.ok && ok {
					others++
				}
			}
			if in && others == 0 {
				only = append(only, id)
			}
			if !in {
				missing = append(missing, id)
			}
		}
		fmt.Fprintf(b, "- in %s only: %s\n", s.name, list(only))
		fmt.Fprintf(b, "- missing from %s: %s\n", s.name, list(missing))
	}
}

// renderTurns explains "in history only": the turns whose item
// notifications reached the subscriber only before it subscribed, and the
// history turns with no live item/completed at all.
func (c *capture) renderTurns(b *strings.Builder, t string, hist map[string]item) {
	subAt, subscribed := firstEvent(c.eventsOf(t), evSubscribed)
	after := map[string]bool{}
	var turns []string
	for _, m := range c.msgsOf(connSubscriber, t) {
		if !isItem(m) || m.turnID == "" {
			continue
		}
		if !slices.Contains(turns, m.turnID) {
			turns = append(turns, m.turnID)
		}
		if subscribed && m.At > subAt {
			after[m.turnID] = true
		}
	}
	var before []string
	for _, turn := range turns {
		if !after[turn] {
			before = append(before, turn)
		}
	}
	fmt.Fprintf(b, "- turns with item notifications only before subscribing: %s\n", list(before))
	live := c.liveItems(t)
	byTurn := map[string][]string{}
	hasLive := map[string]bool{}
	for id, it := range hist {
		byTurn[it.turn] = append(byTurn[it.turn], id)
		if _, ok := live[id]; ok {
			hasLive[it.turn] = true
		}
	}
	for _, turn := range slices.Sorted(maps.Keys(byTurn)) {
		if !hasLive[turn] {
			fmt.Fprintf(b, "- history turn %s has no live item/completed (items: %s)\n", turn, list(byTurn[turn]))
		}
	}
}

func unionIDs(sets ...map[string]item) map[string]bool {
	out := map[string]bool{}
	for _, s := range sets {
		for id := range s {
			out[id] = true
		}
	}
	return out
}

func list(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	slices.Sort(ids)
	return strings.Join(ids, ", ")
}

// renderContent answers question 3: the two encodings side by side.
func renderContent(b *strings.Builder, live, roll map[string]item) {
	b.WriteString("\n### 3. Content (live vs rollout)\n\n")
	var ids []string
	for id := range live {
		if _, ok := roll[id]; ok {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		b.WriteString("- no item is both live and in the rollout\n")
	}
	slices.Sort(ids)
	for _, id := range ids {
		l, r := live[id], roll[id]
		types := fmt.Sprintf("%s %s/%s", id, l.Type, r.Type)
		switch strings.ToLower(l.Type) {
		case "agentmessage":
			fmt.Fprintf(b, "- %s: %s\n", types, compareText(l, r))
		case "commandexecution":
			fmt.Fprintf(b, "- %s\n- %s command: live %q rollout %s\n", types, id, field(l, "command"), rawField(r, "command"))
		case "filechange":
			fmt.Fprintf(b, "- %s\n", types)
			renderFileChange(b, id, l, r)
		case "mcptoolcall":
			fmt.Fprintf(b, "- %s\n- %s result: live %s rollout %s\n- %s error: live %s rollout %s\n", types,
				id, rawField(l, "result"), rawField(r, "result"), id, rawField(l, "error"), rawField(r, "error"))
		case "websearch":
			fmt.Fprintf(b, "- %s\n- %s query: live %q rollout %q (rollout item: %s)\n", types, id, field(l, "query"), findString(r.raw, "query"), compact(r.raw))
		default:
			fmt.Fprintf(b, "- %s\n", types)
		}
	}
}

func compareText(l, r item) string {
	var rc struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	decodeLenient(r.raw, &rc)
	var parts []string
	for _, c := range rc.Content {
		parts = append(parts, c.Text)
	}
	lt, rt := field(l, "text"), strings.Join(parts, "")
	if lt == rt {
		return "text equal"
	}
	return fmt.Sprintf("text differs: live %q rollout %q", lt, rt)
}

// renderFileChange prints, per path, the rollout change type and both diffs.
func renderFileChange(b *strings.Builder, id string, l, r item) {
	var lc struct {
		Changes []struct {
			Path string `json:"path"`
			Diff string `json:"diff"`
		} `json:"changes"`
	}
	decodeLenient(l.raw, &lc)
	liveDiff := map[string]string{}
	for _, c := range lc.Changes {
		liveDiff[c.Path] = c.Diff
	}
	type change struct {
		Path        string `json:"path"`
		Type        string `json:"type"`
		UnifiedDiff string `json:"unified_diff"`
		Content     string `json:"content"`
	}
	rollChanges := map[string]change{}
	var asMap struct {
		Changes map[string]change `json:"changes"`
	}
	var asList struct {
		Changes []change `json:"changes"`
	}
	decodeLenient(r.raw, &asMap)
	decodeLenient(r.raw, &asList)
	for _, c := range asList.Changes {
		rollChanges[c.Path] = c
	}
	for p, c := range asMap.Changes {
		rollChanges[p] = c
	}
	paths := slices.Collect(maps.Keys(liveDiff))
	for p := range rollChanges {
		if !slices.Contains(paths, p) {
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	for _, p := range paths {
		c := rollChanges[p]
		rollText := c.UnifiedDiff
		if c.Type == "add" {
			rollText = c.Content
		}
		fmt.Fprintf(b, "- %s %s: rollout type %q, live diff %q, rollout %q\n", id, p, c.Type, liveDiff[p], rollText)
	}
	if len(paths) == 0 {
		fmt.Fprintf(b, "- %s changes: live %s rollout %s\n", id, rawField(l, "changes"), rawField(r, "changes"))
	}
}

// field is a string field of an item ("" when absent or not a string).
func field(it item, name string) string {
	var m map[string]json.RawMessage
	decodeLenient(it.raw, &m)
	var s string
	decodeLenient(m[name], &s)
	return s
}

// rawField is a field of an item as compact JSON ("null" when absent).
func rawField(it item, name string) string {
	var m map[string]json.RawMessage
	decodeLenient(it.raw, &m)
	if len(m[name]) == 0 {
		return "null"
	}
	return compact(m[name])
}

func compact(raw json.RawMessage) string {
	var buf bytes.Buffer
	if json.Compact(&buf, raw) != nil {
		return string(raw)
	}
	return buf.String()
}

// findString finds the first string value under key anywhere in raw.
func findString(raw json.RawMessage, key string) string {
	var v any
	decodeLenient(raw, &v)
	var walk func(any) string
	walk = func(v any) string {
		switch x := v.(type) {
		case map[string]any:
			if s, ok := x[key].(string); ok {
				return s
			}
			for _, k := range slices.Sorted(maps.Keys(x)) {
				if s := walk(x[k]); s != "" {
					return s
				}
			}
		case []any:
			for _, e := range x {
				if s := walk(e); s != "" {
					return s
				}
			}
		}
		return ""
	}
	return walk(v)
}

// renderTiming answers question 4: readiness, then per-item message order.
func (c *capture) renderTiming(b *strings.Builder, t string, live map[string]item) {
	b.WriteString("\n### 4. Timing and order\n\n")
	evs := c.eventsOf(t)
	var errs []string
	readable := int64(-1)
	for _, e := range evs {
		if e.Event == evReadError {
			var s string
			decodeLenient(e.Detail, &s)
			errs = append(errs, s)
		}
		if e.Event == evReadable {
			readable = e.At
			break
		}
	}
	distinct := slices.Compact(slices.Clone(errs))
	if readable >= 0 {
		fmt.Fprintf(b, "- readable after %d ms, %d read errors: %s\n", readable-evs[0].At, len(errs), strings.Join(distinct, " | "))
	} else {
		fmt.Fprintf(b, "- never readable, %d read errors: %s\n", len(errs), strings.Join(distinct, " | "))
	}
	sub := c.msgsOf(connSubscriber, t)
	var ids []string
	for id, it := range live {
		if lt := strings.ToLower(it.Type); lt == "agentmessage" || lt == "commandexecution" {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		var steps []string
		var first int64
		for _, m := range sub {
			if !isItem(m) || m.itemID != id {
				continue
			}
			if len(steps) == 0 {
				first = m.At
			}
			steps = append(steps, fmt.Sprintf("%s +%d", m.method, m.At-first))
		}
		fmt.Fprintf(b, "- %s: %s\n", id, strings.Join(steps, ", "))
	}
}
