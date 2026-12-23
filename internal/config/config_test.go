package config

import (
	"strings"
	"testing"
)

const validYAML = `
listen: ":8080"
primary_url: "http://legacy-billing:3000"
shadow_url: "http://new-billing:4000"
safety:
  sample_rate: 0.10
  allow_mutations: false
  shadow_timeout_ms: 500
  max_body_bytes: 524288
  max_concurrent_shadow: 64
diff:
  float_tolerance: 0.001
  ignore_paths:
    - "$.meta.request_id"
  sort_by:
    "$.line_items": "sku"
  pii_paths:
    - "$.customer.email"
output:
  jsonl_path: "./mismatches.jsonl"
`

func TestParseValidConfig(t *testing.T) {
	cfg, err := Parse([]byte(validYAML))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if cfg.Listen != ":8080" {
		t.Errorf("Listen = %q, want :8080", cfg.Listen)
	}
	if cfg.Safety.SampleRate != 0.10 {
		t.Errorf("SampleRate = %g, want 0.10", cfg.Safety.SampleRate)
	}
	if cfg.Safety.MaxBodyBytes != 524288 {
		t.Errorf("MaxBodyBytes = %d, want 524288", cfg.Safety.MaxBodyBytes)
	}
	if cfg.ShadowTimeout().Milliseconds() != 500 {
		t.Errorf("ShadowTimeout = %v, want 500ms", cfg.ShadowTimeout())
	}
	if len(cfg.Diff.IgnorePaths) != 1 || cfg.Diff.IgnorePaths[0] != "$.meta.request_id" {
		t.Errorf("IgnorePaths = %v", cfg.Diff.IgnorePaths)
	}
	if cfg.Diff.SortBy["$.line_items"] != "sku" {
		t.Errorf("SortBy = %v", cfg.Diff.SortBy)
	}
	if len(cfg.Diff.PIIPaths) != 1 {
		t.Errorf("PIIPaths = %v", cfg.Diff.PIIPaths)
	}
}

func TestParseAppliesDefaults(t *testing.T) {
	yaml := `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if cfg.Listen != DefaultListen {
		t.Errorf("Listen default = %q, want %q", cfg.Listen, DefaultListen)
	}
	if cfg.Safety.ShadowTimeoutMS != DefaultShadowTimeoutMS {
		t.Errorf("ShadowTimeoutMS default = %d", cfg.Safety.ShadowTimeoutMS)
	}
	if cfg.Safety.MaxBodyBytes != DefaultMaxBodyBytes {
		t.Errorf("MaxBodyBytes default = %d", cfg.Safety.MaxBodyBytes)
	}
	if cfg.Safety.MaxConcurrentShadow != DefaultMaxConcurrentShadow {
		t.Errorf("MaxConcurrentShadow default = %d", cfg.Safety.MaxConcurrentShadow)
	}
	if cfg.Output.JSONLPath != DefaultJSONLPath {
		t.Errorf("JSONLPath default = %q", cfg.Output.JSONLPath)
	}
}

func TestValidateFailures(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantSub string
	}{
		{
			name:    "missing primary_url",
			yaml:    `shadow_url: "http://b.example.com"`,
			wantSub: "primary_url",
		},
		{
			name:    "missing shadow_url",
			yaml:    `primary_url: "http://a.example.com"`,
			wantSub: "shadow_url",
		},
		{
			name: "same urls",
			yaml: `
primary_url: "http://same.example.com"
shadow_url: "http://same.example.com"
`,
			wantSub: "must differ",
		},
		{
			name: "sample_rate out of range",
			yaml: `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  sample_rate: 1.5
`,
			wantSub: "sample_rate",
		},
		{
			name: "zero timeout",
			yaml: `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  shadow_timeout_ms: 0
`,
			wantSub: "shadow_timeout_ms",
		},
		{
			name: "zero max_body_bytes",
			yaml: `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  max_body_bytes: 0
`,
			wantSub: "max_body_bytes",
		},
		{
			name: "zero max_concurrent_shadow",
			yaml: `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  max_concurrent_shadow: 0
`,
			wantSub: "max_concurrent_shadow",
		},
		{
			name: "allow_mutations without dry_run_header",
			yaml: `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  allow_mutations: true
`,
			wantSub: "dry_run_header",
		},
		{
			// An invalid header name would be silently dropped by the HTTP
			// transport, sending unmarked shadow writes — reject at exit 2.
			name: "invalid dry_run_header name",
			yaml: `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  allow_mutations: true
  dry_run_header: "Bad Header!"
`,
			wantSub: "dry_run_header",
		},
		{
			name: "bad scheme",
			yaml: `
primary_url: "ftp://a.example.com"
shadow_url: "http://b.example.com"
`,
			wantSub: "primary_url",
		},
		{
			name:    "malformed yaml",
			yaml:    "listen: [unclosed",
			wantSub: "parse config",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatal("Parse() error = nil, want failure")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestParseMissingFile(t *testing.T) {
	_, err := Load("/nonexistent/shadow.yaml")
	if err == nil {
		t.Fatal("Load() error = nil, want failure")
	}
	if !strings.Contains(err.Error(), "read config") {
		t.Errorf("error = %v, want read config", err)
	}
}

func TestConfigUpperBounds(t *testing.T) {
	_, err := Parse([]byte(`
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  max_concurrent_shadow: 1000000
`))
	if err == nil || !strings.Contains(err.Error(), "max_concurrent_shadow") {
		t.Fatalf("want max_concurrent_shadow cap error, got %v", err)
	}
	_, err = Parse([]byte(`
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  max_body_bytes: 999999999999
`))
	if err == nil || !strings.Contains(err.Error(), "max_body_bytes") {
		t.Fatalf("want max_body_bytes cap error, got %v", err)
	}
}

func TestShadowTimeoutUpperBound(t *testing.T) {
	_, err := Parse([]byte(`
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  shadow_timeout_ms: 300000
`))
	if err == nil {
		t.Fatal("shadow_timeout_ms above cap must fail (exit 2)")
	}
	if !strings.Contains(err.Error(), "shadow_timeout_ms") {
		t.Errorf("error = %v, want shadow_timeout_ms", err)
	}
}

// yaml.v3 parses ".nan" to float64 NaN; both bounds checks pass for NaN, so
// it must be rejected explicitly (exit 2).
func TestNaNArejected(t *testing.T) {
	cases := []struct {
		name, yaml, wantSub string
	}{
		{"sample_rate nan", `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
safety:
  sample_rate: .nan
`, "sample_rate"},
		{"float_tolerance nan", `
primary_url: "http://a.example.com"
shadow_url: "http://b.example.com"
diff:
  float_tolerance: .nan
`, "float_tolerance"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatal("NaN must be rejected")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %v, want %q", err, tc.wantSub)
			}
		})
	}
}
