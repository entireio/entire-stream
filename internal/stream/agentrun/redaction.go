package agentrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/entireio/cli/redact"
)

// allowBuiltinRedactionEnv lets a user explicitly opt into streaming with
// built-in rules only when the installed `entire` CLI does not support
// `entire redaction-config` yet. Without it, an older CLI fails closed so
// repository or user_redaction rules are never silently skipped.
const allowBuiltinRedactionEnv = "ENTIRE_STREAM_ALLOW_BUILTIN_REDACTION"

// redactionConfigTimeout caps how long `entire redaction-config --json` may
// block stream startup if the CLI hangs.
const redactionConfigTimeout = 15 * time.Second

// RedactionStatus describes which redaction rule sets are active after
// ConfigureRedaction runs.
type RedactionStatus struct {
	// Supported is false when the entire CLI on PATH does not implement
	// `redaction-config` yet (an older CLI release); only built-in rules run.
	Supported bool
	// UserRulesChecked is true when user_redaction was loaded and checked
	// (false when the CLI skipped a symlinked user settings file or is older).
	UserRulesChecked bool
}

// Summary is the short parenthetical phrase for the stream startup status line.
func (s RedactionStatus) Summary() string {
	switch {
	case !s.Supported:
		return "built-in rules; upgrade entire CLI for repo and user redaction rules"
	case s.UserRulesChecked:
		return "built-in, repo and user rules"
	default:
		return "built-in and repo rules; user_redaction skipped"
	}
}

type redactionConfigPayload struct {
	Scanners         redactionScannersPayload  `json:"scanners"`
	PII              redactionPIIPayload       `json:"pii"`
	Inline           map[string]string         `json:"inline"`
	Packs            []redactionPackPayload    `json:"packs"`
	UserRules        []redactionLabeledPayload `json:"user_rules"`
	UserRulesChecked bool                      `json:"user_rules_checked"`
	Warnings         []string                  `json:"warnings"`
}

type redactionScannersPayload struct {
	Betterleaks bool `json:"betterleaks"`
	Goredact    bool `json:"goredact"`
}

type redactionPIIPayload struct {
	Enabled        bool                      `json:"enabled"`
	Email          bool                      `json:"email"`
	Phone          bool                      `json:"phone"`
	Address        bool                      `json:"address"`
	IP             bool                      `json:"ip"`
	CustomPatterns map[string]string         `json:"custom_patterns"`
	UserPatterns   []redactionLabeledPayload `json:"user_patterns"`
}

type redactionPackPayload struct {
	Name    string                     `json:"name"`
	Version string                     `json:"version"`
	Rules   []redactionPackRulePayload `json:"rules"`
}

type redactionPackRulePayload struct {
	ID    string `json:"id"`
	Regex string `json:"regex"`
}

type redactionLabeledPayload struct {
	Label   string `json:"label"`
	Pattern string `json:"pattern"`
}

var (
	scannersMu         sync.Mutex
	scannersCustomized bool
)

var discardRedactionLogger = slog.New(slog.DiscardHandler)

// ConfigureRedaction queries `entire redaction-config --json` in repoDir and
// applies the resolved scanners, PII settings, repository custom rules,
// redactor packs, and user_redaction rules to the process-wide redact pipeline.
//
// It fails closed if `entire redaction-config` reports an invalid/unloaded
// rule, if the payload contains unknown schema fields, if any rule or PII
// pattern fails to validate/compile, or if the entire CLI on PATH is too old
// to support `redaction-config` (unless ENTIRE_STREAM_ALLOW_BUILTIN_REDACTION=1
// is set to explicitly opt into built-in rules only).
func ConfigureRedaction(ctx context.Context, bin, repoDir string, report func(string)) (RedactionStatus, error) {
	if bin == "" {
		bin = entireBin
	}
	cmdCtx, cancel := context.WithTimeout(ctx, redactionConfigTimeout)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, bin, "redaction-config", "--json")
	cmd.Dir = repoDir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errText := strings.TrimSpace(stderr.String())
		if isUnsupportedRedactionConfig(errText) {
			if os.Getenv(allowBuiltinRedactionEnv) == "1" {
				if report != nil {
					report("redaction: entire CLI does not support redaction-config; using built-in rules only (" + allowBuiltinRedactionEnv + "=1)")
				}
				return RedactionStatus{}, nil
			}
			return RedactionStatus{}, fmt.Errorf("load redaction config: your entire CLI does not support 'entire redaction-config'; upgrade entire (or set %s=1 to stream with built-in rules only)", allowBuiltinRedactionEnv)
		}
		if errText != "" {
			return RedactionStatus{}, fmt.Errorf("load redaction config: %s", errText)
		}
		return RedactionStatus{}, fmt.Errorf("load redaction config: %w", err)
	}

	var cfg redactionConfigPayload
	dec := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return RedactionStatus{}, fmt.Errorf("decode redaction config (upgrade entire-stream if your entire CLI is newer): %w", err)
	}
	if err := applyRedactionConfig(cfg, report); err != nil {
		return RedactionStatus{}, err
	}
	return RedactionStatus{
		Supported:        true,
		UserRulesChecked: cfg.UserRulesChecked,
	}, nil
}

func isUnsupportedRedactionConfig(stderr string) bool {
	return strings.Contains(stderr, `unknown command "redaction-config"`)
}

func applyRedactionConfig(cfg redactionConfigPayload, report func(string)) error {
	if !cfg.Scanners.Betterleaks && !cfg.Scanners.Goredact {
		return errors.New("load redaction config: at least one scanner (betterleaks or goredact) must be enabled")
	}
	if err := applyRedactionScanners(cfg.Scanners); err != nil {
		return fmt.Errorf("configure redaction scanners: %w", err)
	}

	if err := applyRedactionPII(cfg.PII); err != nil {
		return err
	}

	if err := applyRedactionCustomRules(cfg.Inline, cfg.Packs, cfg.UserRules); err != nil {
		return err
	}

	for _, w := range cfg.Warnings {
		if report != nil {
			report("redaction: " + w)
		}
	}
	return nil
}

func applyRedactionScanners(s redactionScannersPayload) error {
	isDefault := s.Betterleaks && !s.Goredact
	scannersMu.Lock()
	defer scannersMu.Unlock()
	if isDefault && !scannersCustomized {
		return nil
	}
	if err := redact.ConfigureScanners(redact.ScannersConfig{
		Betterleaks: s.Betterleaks,
		Goredact:    s.Goredact,
	}); err != nil {
		return fmt.Errorf("configure scanners: %w", err)
	}
	scannersCustomized = !isDefault
	return nil
}

func applyRedactionPII(pii redactionPIIPayload) error {
	if !pii.Enabled {
		redact.ConfigurePII(redact.PIIConfig{
			Enabled: false,
			Logger:  discardRedactionLogger,
		})
		return nil
	}
	for label, pat := range pii.CustomPatterns {
		if err := redact.ValidatePattern(pat); err != nil {
			return fmt.Errorf("load redaction config: invalid pii.custom_patterns[%q]: %w", label, err)
		}
	}
	var userPatterns []redact.LabeledPattern
	if len(pii.UserPatterns) > 0 {
		userPatterns = make([]redact.LabeledPattern, 0, len(pii.UserPatterns))
		for _, p := range pii.UserPatterns {
			if err := redact.ValidatePattern(p.Pattern); err != nil {
				return fmt.Errorf("load redaction config: invalid pii.user_patterns[%q]: %w", p.Label, err)
			}
			userPatterns = append(userPatterns, redact.LabeledPattern{
				Label:   p.Label,
				Pattern: p.Pattern,
			})
		}
	}
	redact.ConfigurePII(redact.PIIConfig{
		Enabled: true,
		Categories: map[redact.PIICategory]bool{
			redact.PIIEmail:   pii.Email,
			redact.PIIPhone:   pii.Phone,
			redact.PIIAddress: pii.Address,
			redact.PIIIP:      pii.IP,
		},
		CustomPatterns: pii.CustomPatterns,
		UserPatterns:   userPatterns,
		Logger:         discardRedactionLogger,
	})
	return nil
}

func applyRedactionCustomRules(inline map[string]string, packs []redactionPackPayload, userRules []redactionLabeledPayload) error {
	expected := len(inline) + len(userRules)
	compiledPacks := make([]*redact.Pack, 0, len(packs))
	for _, p := range packs {
		rules := make([]redact.Rule, 0, len(p.Rules))
		for _, r := range p.Rules {
			rules = append(rules, redact.Rule{
				ID:    r.ID,
				Regex: r.Regex,
			})
		}
		expected += len(rules)
		compiledPacks = append(compiledPacks, &redact.Pack{
			Name:    p.Name,
			Version: p.Version,
			Rules:   rules,
		})
	}
	var user []redact.LabeledPattern
	if len(userRules) > 0 {
		user = make([]redact.LabeledPattern, 0, len(userRules))
		for _, r := range userRules {
			user = append(user, redact.LabeledPattern{
				Label:   r.Label,
				Pattern: r.Pattern,
			})
		}
	}

	redact.ConfigureCustomRules(redact.CustomRulesConfig{
		Inline: inline,
		Packs:  compiledPacks,
		User:   user,
		Logger: discardRedactionLogger,
	})
	if active := redact.ActiveCustomRules(); active < expected {
		return fmt.Errorf("load redaction config: %d of %d custom redaction rule(s) failed to compile", expected-active, expected)
	}
	return nil
}
