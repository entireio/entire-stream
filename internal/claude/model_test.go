package claude

import "testing"

func TestLineModel(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ line, want string }{
		{`{"type":"assistant","message":{"model":"claude-opus-5-5","role":"assistant","content":[]}}`, "claude-opus-5-5"},
		{`{"type":"assistant","message":{"model":"<synthetic>","content":[]}}`, ""},
		{`{"type":"user","message":{"role":"user","content":"hi","model":"x"}}`, ""},
		{`{"type":"assistant","message":{"content":[]}}`, ""},
		{`not json "model"`, ""},
		{``, ""},
	} {
		if got := lineModel([]byte(c.line + "\n")); got != c.want {
			t.Errorf("lineModel(%s) = %q, want %q", c.line, got, c.want)
		}
	}
}
