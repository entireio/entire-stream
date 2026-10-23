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
// a record and names model m1, "rec" gives a record only, "model m2" names a
// model without a record, "none" gives nothing.
const modelLines = "rec m1\nrec\nrec m1\nmodel m2\nnone\nrec m2\nrec m3\n"

// testRole is the role of lineAdapter's records.
const testRole = "user"

// lineAdapter turns each "rec…" line into one user record.
type lineAdapter struct{ n int }

func (a *lineAdapter) Feed(chunk []byte) []transcript.Record {
	var out []transcript.Record
	for _, line := range strings.Split(strings.TrimSuffix(string(chunk), "\n"), "\n") {
		a.n++
		if strings.HasPrefix(line, "rec") {
			out = append(out, transcript.Record{Op: transcript.OpMessage, ID: "@L" + string(rune('0'+a.n)), Role: testRole, Content: json.RawMessage(`[{"text":"x"}]`)})
		}
	}
	return out
}

func lineModel(line []byte) string {
	fields := strings.Fields(string(line))
	if len(fields) == 2 && (fields[0] == "rec" || fields[0] == "model") {
		return fields[1]
	}
	return ""
}

func modelTranscript(path string) Transcript {
	return Transcript{
		SessionID:  "s1",
		Agent:      "Test",
		CWD:        "/work/repo",
		NewAdapter: func() Adapter { return &lineAdapter{} },
		Open:       func() (*os.File, error) { return os.Open(path) },
		Model:      lineModel,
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

// A model change gives one config event after that line's records (or
// alone, for a line with no records); repeats and lines without a model
// give none.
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
		"config m2",              // model m2: no records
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

// A line's config event comes after its subagent.spawned events.
func TestConfigFollowsSubagentEvents(t *testing.T) {
	t.Parallel()
	tr := subagentTranscript(subagentFixture, testNaming(nil))
	tr.Model = func(line []byte) string {
		if strings.Contains(string(line), `"agentId"`) {
			return "m1" // the first such line names the launched subagent
		}
		return ""
	}
	got := kinds(drain(t, newTestSource(t, tr)))
	i := slices.Index(got, kindConfig)
	if i < 2 || got[i-1] != kindSpawned || got[i-2] != kindRecords || slices.Contains(got[i+1:], kindConfig) {
		t.Fatalf("events %v, want one config, right after a line's records and its subagent.spawned", got)
	}
}

func TestFormatIsVersion4(t *testing.T) {
	t.Parallel()
	if Format != "sessionsource/4" {
		t.Fatalf("Format = %q", Format)
	}
}

// Without Model, no config events (Claude fixtures stream as before).
func TestNoModelNoConfig(t *testing.T) {
	t.Parallel()
	tr := modelTranscript(writeTemp(t, []byte(modelLines)))
	tr.Model = nil
	for _, e := range drain(t, newTestSource(t, tr)) {
		if e.Kind == kindConfig {
			t.Fatalf("config event without Model: %s", e.Body)
		}
	}
}
