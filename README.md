<div align="center">

# `shadow-diff`

**A safe, single-binary Go sidecar proxy for dual-source-of-truth API migrations—with built-in auto-denoising and a CI cutover gate.**

[![CI](https://img.shields.io/badge/CI-passing-brightgreen?style=flat-square)](https://github.com/JFinchy/shadow-diff/actions)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)](./LICENSE)

*Prove your new backend matches your legacy API under real traffic—without slowing down users, corrupting state, or drowning in noisy diffs.*

</div>

---

## The Problem

Rewriting a legacy API (billing, orders, inventory) is easy; **proving parity under real production traffic** is where migrations stall:
* **Write-Side-Effect Disasters:** Shadowing a `POST` or GraphQL `mutation` by mistake double-bills customers or mutates state.
* **Latency & OOM Risk:** Buffering two full JSON responses in an application's Node.js/Python process triggers GC pauses and tail-latency spikes.
* **Alert Fatigue:** 15% of responses diff immediately on timestamps, UUIDs, or unsorted arrays—so teams mute the alerts within 48 hours.
* **No Cutover Signal:** Even with diffs logged, nobody can answer "is this route ready to cut over?" without a spreadsheet.

`shadow-diff` solves all four in a single, language-agnostic Go binary.

---

## What It Does

```mermaid
flowchart LR
    Client([Client Traffic]) --> Guard

    subgraph SD["shadow-diff (Go Sidecar Binary)"]
        Guard["Read-Only Guard\n+ Sampler + Circuit Breaker"]
        Primary["Primary ReverseProxy\n(Sync · Zero-Delay Fast Path)"]
        Pool["Bounded Worker Pool\n(Async · Timeout · Panic-Safe)"]
        Diff["Normalizer + Structural Diff\n+ Edge PII Hasher"]
    end

    Guard --> Primary --> Legacy[(Legacy API)]
    Guard -.->|Sampled reads only| Pool -.-> New[(New API)]
    Primary -.->|Capped Tee Buffer| Diff
    Pool -.-> Diff
    Diff --> Logs["mismatches.jsonl\n+ in-process counters"]
    Logs --> Denoise["denoise → YAML rules"]
    Logs --> Score["scorecard → per-route readiness"]
    Score --> Gate["gate → exit 0/1 for CI"]
```

1. **Shadow proxy** — forwards live traffic synchronously to `primary_url` and clones a sampled subset asynchronously to `shadow_url` behind a strict timeout and circuit breaker.
2. **Structural JSON diff** — normalizes (`ignore_paths`, `sort_by`, `float_tolerance`), hashes PII at the edge, and writes one bounded JSONL record per observation (clean or dirty).
3. **Auto-denoiser** — clusters recurring timestamp / UUID / array-order noise into ready-to-paste YAML rules.
4. **Scorecard** — per-route readiness table: samples, mismatch rate, p95 latency delta, write attempts, dry-run violations, last sample time.
5. **Cutover gate** — CI-friendly exit code over the same data: `0` ready, `1` not ready, `2` bad usage.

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
  # dry_run_header: "X-Shadow-Dry-Run"   # required when allow_mutations: true
  shadow_timeout_ms: 500      # Strict timeout; never blocks primary (max 60s)
  max_body_bytes: 524288      # 512KB capture ceiling per side (max 10MB)
  max_concurrent_shadow: 64   # Bounded worker pool (max 4096)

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
  scorecard_path: "./scorecard.json"   # written on graceful shutdown
  trace_header: "X-Shadow-Diff-Trace"  # dual-hop correlation ID
```

Invalid configuration exits `2` before any traffic is accepted.

### 2. Run the Sidecar Proxy

```bash
shadow-diff proxy --config shadow.yaml
# Ctrl-C (SIGINT/SIGTERM) shuts down gracefully and flushes the scorecard
```

### 3. Auto-Denoise Noisy Fields

```bash
shadow-diff denoise ./mismatches.jsonl
```

```yaml
# Suggested normalizer rules (analyzed 142 mismatches in 100 records):
diff:
  ignore_paths:
    - "$.meta.trace_id"       # 100% UUIDv4 variance (142/142)
    - "$.invoice.updated_at"  # 98% RFC3339 timestamp variance (139/142)
  sort_by:
    "$.discounts": "code"     # 94% identical elements in different order (133/142)
```

Paste the rules back into `shadow.yaml`, re-run, and watch the mismatch rate fall.

### 4. Score the Routes

```bash
shadow-diff scorecard ./mismatches.jsonl            # markdown table on stdout
shadow-diff scorecard -out scorecard.json ./mismatches.jsonl
```

### 5. Gate the Cutover in CI

```bash
shadow-diff gate -min-samples 50 -max-mismatch-rate 0 \
  -routes "/invoices,/billing" -since 24h ./mismatches.jsonl
echo $?   # 0 = GATE READY · 1 = not ready · 2 = bad flags
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-min-samples` | 50 | Minimum samples per route |
| `-max-mismatch-rate` | 0 | Maximum allowed mismatch rate `[0,1]` |
| `-routes` | all | Comma-separated route allowlist (`/invoices` or `GET /invoices/:id`) |
| `-require-all-routes` | off | Fail when a listed route is unseen |
| `-since` | off | Freshness window (e.g. `24h`); stale or unknown-age routes fail closed |
| `-json` | off | Machine-readable result on stdout |

---

## CLI Reference

| Command | Purpose | Exit codes |
|---------|---------|-----------|
| `shadow-diff proxy --config shadow.yaml` | Run the sidecar reverse proxy | 0 ok · 1 runtime error · 2 bad config |
| `shadow-diff denoise <mismatches.jsonl>` | Cluster noise into YAML rules | 0 ok · 1 error · 2 bad usage |
| `shadow-diff scorecard [-out f.json] <jsonl>` | Per-route readiness report | 0 ok · 1 error · 2 bad usage |
| `shadow-diff gate [flags] <jsonl>` | Cutover gate for CI/CD | 0 ready · 1 not ready/error · 2 bad flags |
| `shadow-diff version` | Print version | 0 |

---

## Safety Guarantees

* **Primary path is sacred.** Shadow dispatch, diffing, and telemetry run asynchronously behind a bounded worker pool. Shadow timeouts, upstream 5xx, and even panics in the diff path are recovered—they can never delay or fail the primary response.
* **Fail-closed read-only.** Non-`GET`/`HEAD` requests and GraphQL `mutation` payloads are never shadowed unless `allow_mutations` **and** `dry_run_header` are configured. The dry-run marker is verified at the dispatch boundary: an unmarked write is suppressed and recorded as a violation, never sent.
* **Bounded memory everywhere.** Response captures are capped at `max_body_bytes` (≤ 10 MB) on both hops, gzip decoding has a 16 MB ceiling, the worker pool is capped (≤ 4096), and every JSONL record is bounded (≤ 256 mismatches, 64 KB per value, 4 KB per path) so the analysis CLIs can always read the proxy's own output.
* **Circuit breaker.** 5 consecutive shadow failures open the breaker; sampling and dispatch fail closed until it half-opens.
* **Evidence fails closed.** Timeouts, mid-body resets, panics, and truncated bodies are recorded as *dirty* observations—missing evidence can never masquerade as a clean sample or a `GATE READY`.
* **Edge PII protection.** Configured `pii_paths` (including `[*]` wildcards and ancestor propagation) are SHA-256 hashed before anything is written to disk. Raw error strings and panic text never enter the JSONL.
* **Graceful shutdown.** SIGINT/SIGTERM drains in-flight work, flushes `output.scorecard_path`, and exits non-zero if the flush fails.
* **Race-free by construction.** Everything above is verified by `go vet ./... && go test -race ./...` in CI.

### What lands in `mismatches.jsonl`

One record per shadow observation (clean or dirty): `request_id`, dual-hop `trace_id` (reuses inbound `traceparent` when valid), method/path, primary/shadow status, `primary_latency_ms`, `shadow_latency_ms`, `latency_delta_ms`, `queue_wait_ms`, `write_attempt`, `dry_run_violation`, and the bounded `mismatches` array (`value_diff`, `type_diff`, `missing_shadow`, `extra_shadow`, `status_diff`, plus explicit `shadow_error` / `body_truncated` / `truncated` markers). In-process counters cover mismatches, skips, side-effect dispatches, dry-run violations, worker panics, and dropped jobs (OTLP export is planned).

---

## Supported Today / Not Yet

**Supported:** REST and GraphQL *queries* (read traffic); JSON structural diff with ignore/sort/tolerance rules; gzip and plain-text bodies; WebSocket upgrades pass through unshadowed; dual-hop trace correlation; scorecard + gate over the JSONL corpus; torn-final-line tolerance in all analysis CLIs.

**Not yet:** OTLP metric export (counters are in-process only), protobuf/binary payload diffing, write reconciliation (mutations rely on the upstream dry-run contract), a web UI.

**Releases:** single static binaries for Linux/macOS × amd64/arm64 via [GoReleaser](./.goreleaser.yaml).

---

## License

Licensed under the [MIT License](./LICENSE).
