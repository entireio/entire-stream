package opencode

import (
	"encoding/json"
	"slices"
	"testing"
)

// A patch names each file section's path, a move's new path too, as
// written (relative or absolute); text inside a section that looks like a
// header but isn't at a line's start, and an input that isn't a patch,
// name nothing.
func TestPatchPaths(t *testing.T) {
	for _, tt := range []struct {
		name, patch string
		want        []string
	}{
		{"sections", "*** Begin Patch\n*** Add File: a.txt\n+x\n*** Delete File: /repo/b.txt\n*** Update File: c.txt\n*** Move to: d/c.txt\n@@\n-a\n+b\n*** End Patch\n",
			[]string{"a.txt", "/repo/b.txt", "c.txt", "d/c.txt"}},
		{"CRLF and spaces", "*** Begin Patch\r\n*** Update File:  e.txt \r\n*** End Patch", []string{"e.txt"}},
		{"not at a line's start", "*** Begin Patch\n*** Add File: f.txt\n+ *** Add File: g.txt\n*** End Patch", []string{"f.txt"}},
		{"empty path", "*** Add File: \n", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			input, err := json.Marshal(map[string]string{"patchText": tt.patch})
			if err != nil {
				t.Fatal(err)
			}
			if got := patchPaths(input); !slices.Equal(got, tt.want) {
				t.Errorf("patchPaths = %q, want %q", got, tt.want)
			}
		})
	}
	if got := patchPaths(json.RawMessage(`"not an object"`)); got != nil {
		t.Errorf("patchPaths of a string = %q", got)
	}
}
