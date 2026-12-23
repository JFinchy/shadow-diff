// Package config loads and validates shadow-diff YAML configuration.
package config

import (
	"fmt"
	"math"
	"net/url"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Defaults applied when fields are omitted.
const (
	DefaultListen              = ":8080"
	DefaultSampleRate          = 0.10
	DefaultShadowTimeoutMS     = 500
	DefaultMaxBodyBytes        = 512 * 1024 // 524288
	DefaultMaxConcurrentShadow = 64
	DefaultFloatTolerance      = 0.001
	DefaultJSONLPath           = "./mismatches.jsonl"
	DefaultTraceHeader         = "X-Shadow-Diff-Trace"

	// Hard caps (ADR-003 bounded memory / no unbounded goroutines).
	MaxBodyBytesCap        = 10 * 1024 * 1024 // 10MB
	MaxConcurrentShadowCap = 4096
	MaxSampleRate          = 1.0
	// MaxShadowTimeoutMSCap bounds shadow_timeout_ms so graceful shutdown
	// (pool.Wait) and breaker windows can never hang for minutes.
	MaxShadowTimeoutMSCap = 60_000 // 60s
)

// Config is the root shadow-diff configuration.
type Config struct {
	Listen     string `yaml:"listen"`
	PrimaryURL string `yaml:"primary_url"`
	ShadowURL  string `yaml:"shadow_url"`
	Safety     Safety `yaml:"safety"`
	Diff       Diff   `yaml:"diff"`
	Output     Output `yaml:"output"`
}

// Safety controls shadow dispatch eligibility and resource bounds.
type Safety struct {
	SampleRate          float64 `yaml:"sample_rate"`
	AllowMutations      bool    `yaml:"allow_mutations"`
	DryRunHeader        string  `yaml:"dry_run_header"`
	ShadowTimeoutMS     int     `yaml:"shadow_timeout_ms"`
	MaxBodyBytes        int64   `yaml:"max_body_bytes"`
	MaxConcurrentShadow int     `yaml:"max_concurrent_shadow"`
}

// Diff controls normalization applied before structural comparison.
type Diff struct {
	FloatTolerance float64           `yaml:"float_tolerance"`
	IgnorePaths    []string          `yaml:"ignore_paths"`
	SortBy         map[string]string `yaml:"sort_by"`
	PIIPaths       []string          `yaml:"pii_paths"`
}

// Output controls where mismatch telemetry is written.
type Output struct {
	JSONLPath     string `yaml:"jsonl_path"`
	ScorecardPath string `yaml:"scorecard_path,omitempty"`
	// TraceHeader is the dual-hop correlation header (sanitized; length-capped).
	TraceHeader string `yaml:"trace_header,omitempty"`
}

// Load reads path, applies defaults, and validates the result.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse(data)
}

// Parse unmarshals YAML bytes, applies defaults, and validates.
func Parse(data []byte) (*Config, error) {
	cfg := defaults()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func defaults() *Config {
	return &Config{
		Listen: DefaultListen,
		Safety: Safety{
			SampleRate:          DefaultSampleRate,
			ShadowTimeoutMS:     DefaultShadowTimeoutMS,
			MaxBodyBytes:        DefaultMaxBodyBytes,
			MaxConcurrentShadow: DefaultMaxConcurrentShadow,
		},
		Diff: Diff{
			FloatTolerance: DefaultFloatTolerance,
		},
		Output: Output{
			JSONLPath:   DefaultJSONLPath,
			TraceHeader: DefaultTraceHeader,
		},
	}
}

// Validate enforces fail-closed configuration rules.
func (c *Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen: required")
	}
	if err := validateHTTPURL("primary_url", c.PrimaryURL); err != nil {
		return err
	}
	if err := validateHTTPURL("shadow_url", c.ShadowURL); err != nil {
		return err
	}
	if c.PrimaryURL == c.ShadowURL {
		return fmt.Errorf("primary_url and shadow_url must differ")
	}
	if math.IsNaN(c.Safety.SampleRate) || c.Safety.SampleRate < 0 || c.Safety.SampleRate > 1 {
		// NaN slips through both bounds checks — yaml.v3 accepts ".nan".
		return fmt.Errorf("safety.sample_rate: must be in [0, 1], got %g", c.Safety.SampleRate)
	}
	if c.Safety.ShadowTimeoutMS <= 0 {
		return fmt.Errorf("safety.shadow_timeout_ms: must be > 0, got %d", c.Safety.ShadowTimeoutMS)
	}
	if c.Safety.ShadowTimeoutMS > MaxShadowTimeoutMSCap {
		return fmt.Errorf("safety.shadow_timeout_ms: must be <= %d, got %d", MaxShadowTimeoutMSCap, c.Safety.ShadowTimeoutMS)
	}
	if c.Safety.MaxBodyBytes <= 0 {
		return fmt.Errorf("safety.max_body_bytes: must be > 0, got %d", c.Safety.MaxBodyBytes)
	}
	if c.Safety.MaxBodyBytes > MaxBodyBytesCap {
		return fmt.Errorf("safety.max_body_bytes: must be <= %d, got %d", MaxBodyBytesCap, c.Safety.MaxBodyBytes)
	}
	if c.Safety.MaxConcurrentShadow <= 0 {
		return fmt.Errorf("safety.max_concurrent_shadow: must be > 0, got %d", c.Safety.MaxConcurrentShadow)
	}
	if c.Safety.MaxConcurrentShadow > MaxConcurrentShadowCap {
		return fmt.Errorf("safety.max_concurrent_shadow: must be <= %d, got %d", MaxConcurrentShadowCap, c.Safety.MaxConcurrentShadow)
	}
	if c.Safety.AllowMutations && c.Safety.DryRunHeader == "" {
		return fmt.Errorf("safety.dry_run_header: required when safety.allow_mutations is true")
	}
	if c.Safety.DryRunHeader != "" &&
		(len(c.Safety.DryRunHeader) > 128 || !validHeaderName(c.Safety.DryRunHeader)) {
		// An invalid header name would be silently dropped by the transport,
		// sending unmarked shadow writes; reject at config time (exit 2).
		return fmt.Errorf("safety.dry_run_header: must be a valid HTTP header name (got %q)", c.Safety.DryRunHeader)
	}
	if math.IsNaN(c.Diff.FloatTolerance) || c.Diff.FloatTolerance < 0 {
		return fmt.Errorf("diff.float_tolerance: must be >= 0, got %g", c.Diff.FloatTolerance)
	}
	if c.Output.JSONLPath == "" {
		return fmt.Errorf("output.jsonl_path: required")
	}
	if c.Output.TraceHeader == "" {
		c.Output.TraceHeader = DefaultTraceHeader
	}
	if len(c.Output.TraceHeader) > 128 || !validHeaderName(c.Output.TraceHeader) {
		return fmt.Errorf("output.trace_header: must be a valid HTTP header name (got %q)", c.Output.TraceHeader)
	}
	return nil
}

func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		switch r {
		case '-', '_', '.', '!', '#', '$', '%', '&', '\'', '*', '+', '^', '`', '|', '~':
			continue
		default:
			return false
		}
	}
	return true
}

// ShadowTimeout returns the shadow dispatch timeout as a Duration.
func (c *Config) ShadowTimeout() time.Duration {
	return time.Duration(c.Safety.ShadowTimeoutMS) * time.Millisecond
}

func validateHTTPURL(field, raw string) error {
	if raw == "" {
		return fmt.Errorf("%s: required", field)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: invalid URL: %w", field, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%s: must be http or https, got %q", field, u.Scheme)
	}
	if u.Host == "" {
		return fmt.Errorf("%s: missing host", field)
	}
	return nil
}
