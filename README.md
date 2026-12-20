<div align="center">

# `shadow-diff`

**A safe, single-binary Go sidecar proxy for dual-source-of-truth API migrations—with built-in auto-denoising.**

[![CI](https://img.shields.io/badge/CI-passing-brightgreen?style=flat-square)](https://github.com/your-org/shadow-diff/actions)
[![Go](https://img.shields.io/badge/Go-1.23+-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)](./LICENSE)

*Prove your new backend matches your legacy API under real traffic—without slowing down users, corrupting state, or drowning in noisy diffs.*

</div>

---

## The Problem

Rewriting a legacy API (billing, orders, inventory) is easy; **proving parity under real production traffic** is where migrations stall:
* **Write-Side-Effect Disasters:** Shadowing a `POST` or GraphQL `mutation` by mistake double-bills customers or mutates state.
* **Latency & OOM Risk:** Buffering two full JSON responses in an application's Node.js/Python process triggers GC pauses and tail-latency spikes.
* **Alert Fatigue:** 15% of responses diff immediately on timestamps, UUIDs, or unsorted arrays—so teams mute the alerts within 48 hours.

`shadow-diff` solves all three in a single, language-agnostic Go binary.

---

## Architecture

```mermaid
flowchart LR
    Client([Client Traffic]) --> Guard

    subgraph SD["shadow-diff (Go Sidecar Binary)"]
        Guard["Read-Only Guard\n+ Sampler + Circuit Breaker"]
        Primary["Primary ReverseProxy\n(Sync · Zero-Delay Fast Path)"]
        Pool["Bounded Worker Pool\n(Async · Timeout Protected)"]
        Diff["Normalizer + Structural Diff\n+ Edge PII Hasher"]
    end

    Guard --> Primary --> Legacy[(Legacy API)]
    Guard -.->|Sampled GETs only| Pool -.-> New[(New API)]
    Primary -.->|Capped Tee Buffer| Diff
    Pool -.-> Diff
    Diff --> Logs["mismatches.jsonl\n+ OpenTelemetry"]
    Logs --> Denoise["shadow-diff denoise\n(Auto-Generates YAML Rules)"]
```

---

## Quick Start

### 1. Configure `shadow.yaml`

```yaml
listen: ":8080"
primary_url: "http://legacy-billing:3000"
shadow_url: "http://new-billing:4000"

safety:
  sample_rate: 0.10           # Shadow 10% of eligible read traffic
  allow_mutations: false      # Fail-closed: blocks non-GET & GraphQL mutations
  shadow_timeout_ms: 500      # Strict timeout; never blocks primary
  max_body_bytes: 524288      # 512KB capture ceiling (prevents OOM)
  max_concurrent_shadow: 64   # Bounded worker pool

diff:
  float_tolerance: 0.001
  ignore_paths:
    - "$.meta.request_id"
    - "$.meta.generated_at"
  sort_by:
    "$.line_items": "sku"
  pii_paths:
    - "$.customer.email"      # SHA-256 hashed at the edge before logging

output:
  jsonl_path: "./mismatches.jsonl"
```

### 2. Run the Sidecar Proxy

```bash
shadow-diff proxy --config shadow.yaml
```

### 3. Auto-Denoise Noisy Fields in 5 Seconds

After collecting a sample of mismatches, let `shadow-diff` identify recurring timestamp, UUID, and array-order noise automatically:

```bash
shadow-diff denoise ./mismatches.jsonl
```

```yaml
# Suggested normalizer rules (analyzed 142 mismatches):
diff:
  ignore_paths:
    - "$.meta.trace_id"       # 100% UUIDv4 variance (142/142)
    - "$.invoice.updated_at"  # 98% RFC3339 timestamp variance (139/142)
  sort_by:
    "$.discounts": "code"     # 94% identical elements in different order (133/142)
```

---

## Safety Guarantees

* **Zero Impact on Primary Traffic:** Shadow execution is 100% asynchronous behind a bounded worker pool and circuit breaker. If your new service hangs or crashes, users never notice.
* **Fail-Closed Read-Only:** Non-`GET`/`HEAD` requests and GraphQL `mutation` bodies are blocked from shadow dispatch by default.
* **Edge PII Protection:** Sensitive fields are SHA-256 hashed in memory before any mismatch is written to disk or OpenTelemetry.

---

## License

Licensed under the [MIT License](./LICENSE).