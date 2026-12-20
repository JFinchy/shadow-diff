# ARCHITECTURE — shadow-diff

## 1. Repository Layout

```text
shadow-diff/
├── cmd/shadow-diff/
│   └── main.go                 # CLI entry point (`proxy`, `denoise`, `version`)
├── internal/
│   ├── config/                 # YAML loader, defaults, and strict validation
│   ├── safety/                 # Read-only HTTP/GraphQL guard, reservoir sampler, circuit breaker
│   ├── proxy/                  # Primary ReverseProxy + non-blocking shadow dispatcher & tee buffer
│   ├── diff/                   # JSON normalizer, structural differ, edge PII hasher
│   ├── denoise/                # Mismatch JSONL clusterer + YAML normalizer generator
│   └── telemetry/              # Structured JSONL writer + OpenTelemetry metrics/spans
└── test/
    └── integration/            # Local mock primary/shadow HTTP servers (100% offline)