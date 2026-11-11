package sessionsource

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/entireio/cli/transcript"

	"github.com/entireio/entire-stream/internal/livestream"
)

// modelLines is a transcript whose lines say which model ran: "rec m1" gives
// a record whose usage names model m1, "rec" gives a record without usage,
// "usage m2" gives a usage record naming m2 (as the Claude adapter sends a
// later fragment's usage), "none" gives nothing.
const modelLines = "rec m1\nrec\nrec m1\nusage m2\nnone\nrec m2\nrec m3\n"

// testRole is the role of lineAdapter's records.
const testRole = "user"

// lineAdapter turns each "rec…" line into one record, and each "usage…"
// line into a usage record for the message before it.
type lineAdapter struct{ n int }

func (a *lineAdapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for _, line := range strings.Split(strings.TrimSuffix(string(chunk), "\n"), "\n") {
		a.n++
		fields := strings.Fields(line)
		var usage *transcript.CallUsage
		if len(fields) == 2 {
			usage = &transcript.CallUsage{Model: fields[1]}
		}
		switch {
		case strings.HasPrefix(line, "rec"):
			out = append(out, transcript.Record{Op: transcript.OpMessage, ID: "@L" + string(rune('0'+a.n)), Role: testRole, Content: json.RawMessage(`[{"text":"x"}]`), Usage: usage})
		case strings.HasPrefix(line, "usage"):
			out = append(out, transcript.Record{Op: transcript.OpUsage, ID: "@L" + string(rune('0'+a.n-1)), Usage: usage})
		}
	}
	return out
}

func modelTranscript(path string) Transcript {
	return Transcript{
		SessionID:  "s1",
		Agent:      "Test",
		CWD:        "/work/repo",
		NewAdapter: func() Adapter { return &lineAdapter{} },
		Open:       func() (*os.File, error) { return openShared(path) },
	}
}

// configModel is the model a config event names.
func configModel(t *testing.T, e livestream.Event) string {
	t.Helper()
	var body struct {
		Models struct {
			CurrentModelID string `json:"currentModelId"`
		} `json:"models"`
	}
	if err := json.Unmarshal(e.Body, &body); err != nil {
		t.Fatalf("config body %s: %v", e.Body, err)
	}
	return body.Models.CurrentModelID
}

// A model change, on a message or a usage record, gives one config event
// after that line's records; repeats and records without a model give none.
func TestConfigFollowsModelChanges(t *testing.T) {
	t.Parallel()
	s := newTestSource(t, modelTranscript(writeTemp(t, []byte(modelLines))))
	events := drain(t, s)
	var got []string
	for _, e := range events {
		if e.Kind == kindConfig {
			got = append(got, "config "+configModel(t, e))
		} else {
			got = append(got, e.Kind)
		}
	}
	want := []string{
		kindOpen,
		kindRecords, "config m1", // rec m1
		kindRecords,              // rec
		kindRecords,              // rec m1: unchanged
		kindRecords, "config m2", // usage m2
		kindRecords,              // rec m2: unchanged
		kindRecords, "config m3", // rec m3
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("events\n got %v\nwant %v", got, want)
	}
}

// Replays from any seq give the same config events.
func TestConfigResetToEverySeqEqualsStraightRead(t *testing.T) {
	t.Parallel()
	s := newTestSource(t, modelTranscript(writeTemp(t, []byte(modelLines))))
	s.Ended()
	straight := drain(t, s)
	for n := int64(1); n <= int64(len(straight))+1; n++ {
		if err := s.ResetTo(n); err != nil {
			t.Fatalf("ResetTo(%d): %v", n, err)
		}
		requireSameEvents(t, drain(t, s), straight[n-1:])
	}
}

// modelAdapter names model m1 in the usage of the records of the first line
// that launches a subagent.
type modelAdapter struct {
	Adapter

	named bool
}

func (a *modelAdapter) Feed(chunk []byte) []transcript.Record {
	records := a.Adapter.Feed(chunk)
	if !a.named && len(records) > 0 && strings.Contains(string(chunk), `"agentId"`) {
		a.named = true
		records[len(records)-1].Usage = &transcript.CallUsage{Model: "m1"}
	}
	return records
}

// A line's config event comes after its subagent.spawned events.
func TestConfigFollowsSubagentEvents(t *testing.T) {
	t.Parallel()
	tr := subagentTranscript(subagentFixture, testNaming(nil))
	tr.NewAdapter = func() Adapter { return &modelAdapter{Adapter: transcript.NewClaudeAdapter()} }
	events := drain(t, newTestSource(t, tr))
	got := kinds(events)
	i := slices.IndexFunc(events, func(e livestream.Event) bool { return e.Kind == kindConfig && configModel(t, e) == "m1" })
	if i < 2 || got[i-1] != kindSpawned || got[i-2] != kindRecords {
		t.Fatalf("events %v, want m1's config right after a line's records and its subagent.spawned", got)
	}
}

func TestFormatIsVersion5(t *testing.T) {
	t.Parallel()
	if Format != "sessionsource/5" {
		t.Fatalf("Format = %q", Format)
	}
}

// A real Claude transcript names one model, once; its <synthetic> line
// names none.
func TestConfigOnClaudeTranscript(t *testing.T) {
	t.Parallel()
	var got []string
	for _, e := range drain(t, newTestSource(t, fileTranscript("testdata/claude_full2.jsonl"))) {
		if e.Kind == kindConfig {
			got = append(got, configModel(t, e))
		}
	}
	if len(got) != 1 || got[0] != "claude-opus-4-6" {
		t.Fatalf("config models = %v, want [claude-opus-4-6]", got)
	}
}

// Records without usage give no config events.
func TestNoUsageNoConfig(t *testing.T) {
	t.Parallel()
	tr := modelTranscript(writeTemp(t, []byte("rec\nrec\n")))
	for _, e := range drain(t, newTestSource(t, tr)) {
		if e.Kind == kindConfig {
			t.Fatalf("config event without a model: %s", e.Body)
		}
	}
}
