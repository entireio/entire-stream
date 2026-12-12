package console

// The repo's redaction settings, applied by the console's host before it
// streams: what the host reports to entire-api and the session's
// transcript stream (sessionsource, in the same process) are redacted with
// the same rules, the CLI's built-in ones and the repo's.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/entireio/cli/redact"

	"github.com/entireio/entire-stream/internal/localfs"
	"github.com/entireio/entire-stream/internal/stream/agentrun"
)

// The repo's settings files, in its .entire folder, as the CLI reads them.
const (
	entireDir         = ".entire"
	settingsName      = "settings.json"
	localSettingsName = "settings.local.json"
	maxSettingsBytes  = 1 << 20
)

// redactionSettings is the CLI's settings' "redaction" block
// (cmd/entire/cli/settings.RedactionSettings), the keys the live stream
// applies typed. The rest are known, so that a typo is refused as the CLI
// refuses it, but not applied: the OpenAI Privacy Filter runs only where
// the CLI condenses or exports (its per-turn writes don't run it either),
// and the image keys are for checkpoints' stored transcripts.
type redactionSettings struct {
	PII              *piiSettings      `json:"pii,omitempty"`
	CustomRedactions map[string]string `json:"custom_redactions,omitempty"`
	Betterleaks      *scannerSettings  `json:"betterleaks,omitempty"`
	Goredact         *scannerSettings  `json:"goredact,omitempty"`

	OpenAIPrivacyFilter json.RawMessage `json:"openai_privacy_filter,omitempty"`
	Images              json.RawMessage `json:"images,omitempty"`
	ExternalizeImages   json.RawMessage `json:"externalize_images,omitempty"`
	DropImages          json.RawMessage `json:"drop_images,omitempty"`
}

type scannerSettings struct {
	Enabled *bool `json:"enabled,omitempty"`
}

// piiSettings is the CLI's PIISettings, each key a pointer so that a local
// file's overrides apply key by key, as the CLI merges them.
type piiSettings struct {
	Enabled        *bool             `json:"enabled,omitempty"`
	Email          *bool             `json:"email,omitempty"`
	Phone          *bool             `json:"phone,omitempty"`
	Address        *bool             `json:"address,omitempty"`
	IP             *bool             `json:"ip,omitempty"`
	CustomPatterns map[string]string `json:"custom_patterns,omitempty"`
}

// errRedaction starts what the host says when it can't apply the repo's
// redaction settings: it refuses to start rather than send with fewer
// rules than the repo asks for.
var errRedaction = errors.New("the repo's redaction settings can't be applied, so --console doesn't start (nothing is sent with fewer rules than the repo asks for)")

// ConfigureRedaction applies repo's redaction settings, as the CLI's
// strategy.EnsureRedactionConfigured does, to this process's redaction (the
// redact package's configuration is the process's): the scanner engines
// (from .entire/settings.json only), PII detection, inline
// custom_redactions (both files, .entire/settings.local.json overriding
// key by key unless git tracks it) and the rule packs in
// .entire/redactors/. Any of them that can't be read, parsed or compiled
// is an error: the caller must not stream. It returns what is applied, for
// the status line; log gets the redact package's warnings.
func ConfigureRedaction(ctx context.Context, repo string, log func(string)) (string, error) {
	fail := func(err error) (string, error) { return "", fmt.Errorf("%w: %w", errRedaction, err) }
	dir, err := openEntire(repo)
	switch {
	case errors.Is(err, errNoEntire): // no settings, no packs: the built-in rules
	case err != nil:
		return fail(err)
	default:
		defer dir.Close()
	}
	s, err := readRedaction(ctx, repo, dir, log)
	if err != nil {
		return fail(err)
	}
	logger := &warnings{log: log}
	scanners := redact.ScannersConfig{Betterleaks: s.betterleaks(), Goredact: s.goredact()}
	if !scanners.Betterleaks && !scanners.Goredact {
		return fail(errors.New(".entire/settings.json turns both secret scanners off: re-enable redaction.betterleaks or enable redaction.goredact"))
	}
	if err := redact.ConfigureScanners(scanners); err != nil {
		return fail(fmt.Errorf("the secret scanners of .entire/settings.json: %w", err))
	}
	// PII and the custom rules are always set, off or empty when the repo
	// asks for none, so that the process has exactly the repo's rules,
	// whatever an earlier call set.
	pii := s.PII != nil && s.PII.Enabled != nil && *s.PII.Enabled
	if !pii {
		redact.ConfigurePII(redact.PIIConfig{})
	} else {
		before := logger.n.Load()
		redact.ConfigurePII(redact.PIIConfig{Enabled: true, Categories: map[redact.PIICategory]bool{
			redact.PIIEmail:   on(s.PII.Email, true),
			redact.PIIPhone:   on(s.PII.Phone, true),
			redact.PIIAddress: on(s.PII.Address, false),
			redact.PIIIP:      on(s.PII.IP, true),
		}, CustomPatterns: s.PII.CustomPatterns, Logger: slog.New(logger)})
		// ConfigurePII's only warning is the redact package's "skipping
		// invalid custom PII pattern" (compilePIIPatterns), for a custom
		// pattern it leaves out: a warning here is a rule not applied. The
		// redact package has no count of the patterns it took
		// (ActiveCustomRules is the custom rules' only): follow-up 145.
		if logger.n.Load() > before {
			return fail(errors.New("a pattern of redaction.pii.custom_patterns doesn't compile or matches the empty string"))
		}
	}
	var packs []*redact.Pack
	if dir != nil {
		var skipped int
		packs, skipped, err = redact.LoadPacksCountingSkipped(dir.FS(), redact.RedactorsDirName, slog.New(logger))
		switch {
		case err != nil:
			return fail(fmt.Errorf("the rule packs in .entire/%s: %w", redact.RedactorsDirName, err))
		case skipped > 0:
			return fail(fmt.Errorf("%d rule pack file(s) in .entire/%s can't be read or are invalid", skipped, redact.RedactorsDirName))
		}
	}
	rules := len(s.CustomRedactions)
	for _, p := range packs {
		rules += len(p.Rules)
	}
	redact.ConfigureCustomRules(redact.CustomRulesConfig{Inline: s.CustomRedactions, Packs: packs, Logger: slog.New(logger)})
	if active := redact.ActiveCustomRules(); active < rules {
		return fail(fmt.Errorf("%d of %d custom redaction rule(s) don't compile or match the empty string", rules-active, rules))
	}
	return describeRedaction(rules, pii, scanners), nil
}

// describeRedaction is the status line's word on redaction.
func describeRedaction(rules int, pii bool, sc redact.ScannersConfig) string {
	var parts []string
	if rules == 1 {
		parts = append(parts, "1 custom rule")
	} else if rules > 1 {
		parts = append(parts, fmt.Sprintf("%d custom rules", rules))
	}
	if pii {
		parts = append(parts, "PII")
	}
	if sc.Goredact {
		parts = append(parts, "goredact")
	}
	if !sc.Betterleaks {
		parts = append(parts, "betterleaks off")
	}
	if len(parts) == 0 {
		return "secrets redacted (built-in rules; the repo's redaction settings add none)"
	}
	return "secrets redacted (built-in rules and the repo's redaction settings: " + strings.Join(parts, ", ") + ")"
}

func on(b *bool, fallback bool) bool {
	if b == nil {
		return fallback
	}
	return *b
}

func (s *redactionSettings) betterleaks() bool {
	return s.Betterleaks == nil || on(s.Betterleaks.Enabled, true)
}

func (s *redactionSettings) goredact() bool {
	return s.Goredact != nil && on(s.Goredact.Enabled, false)
}

// errNoEntire is openEntire's answer for a checkout without .entire.
var errNoEntire = errors.New("no .entire folder")

// openEntire is repo's .entire folder (errNoEntire when it has none); a
// symlink there is refused, as the CLI refuses it.
func openEntire(repo string) (*os.Root, error) {
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, fmt.Errorf("open the checkout: %w", err)
	}
	defer root.Close()
	dir, err := localfs.Child(root, entireDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errNoEntire
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", entireDir, err)
	}
	return dir, nil
}

// readRedaction is the redaction block of dir's settings.json with
// settings.local.json's merged over it, as the CLI merges them: the local
// file only when git doesn't track it (a tracked one is the team's, not
// this user's, and the CLI ignores it), and never its scanner keys.
func readRedaction(ctx context.Context, repo string, dir *os.Root, log func(string)) (*redactionSettings, error) {
	s := &redactionSettings{}
	if dir == nil {
		return s, nil
	}
	base, ok, err := readBlock(dir, settingsName)
	if err != nil {
		return nil, err
	}
	if ok {
		s = &base
	}
	// A tracked local file is dropped before it is read, as the CLI drops
	// it: whatever it holds is not this user's. git failing to answer
	// leaves the file applied, as the CLI does: it is ignored only on
	// proof that it is tracked.
	if _, err := dir.Lstat(localSettingsName); errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if tracked, err := agentrun.Tracked(ctx, repo, entireDir+"/"+localSettingsName); err == nil && len(tracked) > 0 {
		log("console: ignoring .entire/settings.local.json: git tracks it (fix with: git rm --cached .entire/settings.local.json)")
		return s, nil
	}
	local, ok, err := readBlock(dir, localSettingsName)
	if err != nil || !ok {
		return s, err
	}
	if local.Betterleaks != nil || local.Goredact != nil {
		log("console: redaction scanner settings are ignored in .entire/settings.local.json; set them in .entire/settings.json")
	}
	if local.PII != nil {
		if s.PII == nil {
			s.PII = &piiSettings{}
		}
		for _, f := range []struct{ dst, src **bool }{{&s.PII.Enabled, &local.PII.Enabled}, {&s.PII.Email, &local.PII.Email},
			{&s.PII.Phone, &local.PII.Phone}, {&s.PII.Address, &local.PII.Address}, {&s.PII.IP, &local.PII.IP}} {
			if *f.src != nil {
				*f.dst = *f.src
			}
		}
		s.PII.CustomPatterns = merged(s.PII.CustomPatterns, local.PII.CustomPatterns)
	}
	s.CustomRedactions = merged(s.CustomRedactions, local.CustomRedactions)
	return s, nil
}

// readBlock is the redaction block of settings file name in dir, ok false
// when the file or the block is missing. The block is read strictly: a
// key the CLI doesn't know is refused, as the CLI refuses it.
func readBlock(dir *os.Root, name string) (s redactionSettings, ok bool, err error) {
	data, err := localfs.Read(dir, name, maxSettingsBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return s, false, nil
	}
	if err != nil {
		return s, false, fmt.Errorf("read .entire/%s: %w", name, err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return s, false, fmt.Errorf("parse .entire/%s: %w", name, err)
	}
	raw, ok := top["redaction"]
	if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return s, false, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		if strings.Contains(err.Error(), "unknown field") {
			// Settings written for a newer entire CLI than this plugin
			// knows, or a typo: either way a rule this plugin can't apply.
			return s, false, fmt.Errorf("parse .entire/%s's redaction: %w (if your entire CLI is newer than this plugin, run `entire plugin upgrade stream`; otherwise fix the key)", name, err)
		}
		return s, false, fmt.Errorf("parse .entire/%s's redaction: %w", name, err)
	}
	return s, true, nil
}

// merged is base with over's keys set over it.
func merged(base, over map[string]string) map[string]string {
	if len(over) == 0 {
		return base
	}
	out := make(map[string]string, len(base)+len(over))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// warnings is the redact package's logger: it counts its warnings (a rule
// left out is one) and logs each.
type warnings struct {
	log func(string)
	n   atomic.Int64
}

func (w *warnings) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelWarn }

func (w *warnings) Handle(_ context.Context, r slog.Record) error {
	w.n.Add(1)
	var b strings.Builder
	b.WriteString("console: redaction: " + r.Message)
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != "component" {
			b.WriteString(" " + a.String())
		}
		return true
	})
	w.log(b.String())
	return nil
}

func (w *warnings) WithAttrs([]slog.Attr) slog.Handler { return w }
func (w *warnings) WithGroup(string) slog.Handler      { return w }

// maxSummaryBytes bounds a permission summary (the contract's 16 KiB).
const maxSummaryBytes = 16 << 10

// redactedText is the redact package's placeholder for a secret.
const redactedText = "REDACTED"

// redactText returns s with secrets replaced and whether anything changed.
// When the scanners degraded (redact.ErrScannerDegraded), nothing of s is
// sent: the whole non-empty text becomes redactedText.
func redactText(s string) (string, bool) {
	r := redact.String(s)
	if _, err := redact.JSONLBytes(nil); errors.Is(err, redact.ErrScannerDegraded) && s != "" {
		return redactedText, true
	}
	return r, r != s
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
