package console

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/entireio/cli/redact"
)

// maxSummaryBytes bounds a permission summary (the contract's 16 KiB).
const maxSummaryBytes = 16 << 10

// redactedText is the redact package's placeholder for a secret.
const redactedText = "REDACTED"

// Scan the actual permission text as one JSON leaf, including embedded
// newlines. On scanner or decoding failure, never expose the original.
func redactText(s string) (string, bool) {
	if s == "" {
		return "", false
	}
	type field struct {
		Text string `json:"text"`
	}
	data, err := json.Marshal(field{Text: s})
	if err != nil {
		return redactedText, true
	}
	safe, err := redact.JSONLBytes(data)
	var result field
	if err != nil || json.Unmarshal(safe.Bytes(), &result) != nil || result.Text == "" {
		return redactedText, true
	}
	return result.Text, result.Text != s
}

// summarize redacts and bounds a permission summary.
func summarize(s string) (summary string, truncated, redacted bool) {
	summary, redacted = redactText(s)
	if len(summary) > maxSummaryBytes {
		summary, truncated = cutBytes(summary, maxSummaryBytes), true
	}
	return strings.TrimSpace(summary), truncated, redacted
}

// cutBytes cuts s to at most n bytes on a valid UTF-8 boundary.
func cutBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// permissionText applies the repository rules before enforcing the host field limit.
func permissionText(s string, limit int) string {
	clean, _ := redactText(s)
	return cutBytes(clean, limit)
}
