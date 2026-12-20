# PRD — shadow-diff (v0.1.0)

## Problem
During legacy-to-modern API migrations (e.g., strangler-fig rewrites of billing or order APIs), teams must prove the new backend matches the legacy backend under real production traffic. Existing options are either bloated enterprise SaaS platforms or brittle, one-off scripts that cause memory spikes, trigger accidental write side effects, or drown engineers in noisy diffs (timestamps, UUIDs, unsorted arrays).

## Target User
Backend, platform, and infrastructure engineers migrating REST or GraphQL APIs who want a drop-in, language-agnostic single binary they can run as a sidecar or reverse proxy.

## Core Capabilities (v0.1)
1. **Safe Shadow Reverse Proxy (`shadow-diff proxy --config shadow.yaml`):**
   - Forwards live traffic synchronously to `primary_url` and clones a sampled subset (`sample_rate`) asynchronously to `shadow_url` behind a strict timeout and circuit breaker.
   - Blocks shadow dispatch on non-`GET` methods and GraphQL `mutation` operations by default.
2. **Structural JSON Diff & Edge Redaction:**
   - Normalizes responses (`ignore_paths`, `sort_by`, `float_tolerance`) and hashes configured PII fields at the edge before emitting structured JSONL mismatch logs and OpenTelemetry metrics.
3. **Auto-Denoiser CLI (`shadow-diff denoise mismatches.jsonl`):**
   - Ingests raw mismatch logs, clusters recurring high-variance noise (timestamps, UUIDs, unsorted arrays), and outputs a ready-to-paste YAML normalizer block.

## Explicit Non-Goals (v0.1)
- **No web UI or hosted dashboard.** Output is structured JSONL + OpenTelemetry (OTLP) metrics.
- **No stateful write-reconciliation.** Read-only shadow traffic only (mutations require an explicit upstream dry-run contract).
- **No binary/gRPC payload diffing.** JSON HTTP/1.1 and HTTP/2 payloads only in v0.1.

## v0.1 Exit Criteria
1. Proxy passes `go test -race ./...` under concurrent load with zero primary latency impact when shadow upstream hangs or returns 500s.
2. Fail-closed guard blocks `POST`/`PUT`/`DELETE` and GraphQL `mutation` bodies by default.
3. `shadow-diff denoise` accurately identifies timestamp, UUID, and array-order noise from a 100-line mismatch log and outputs valid YAML config.
4. Cross-compiled single binaries (Linux/macOS, amd64/arm64) built via GoReleaser.