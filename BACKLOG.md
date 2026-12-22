# BACKLOG — shadow-diff

## Phase 1: Safe Reverse Proxy Core
- [x] **P1.1 — Go Module & Config Loader:** Initialize `go.mod`, CLI flags (`proxy`, `denoise`), YAML config struct with validation, and GitHub Actions CI (`go vet` + `go test -race`). *AC: Invalid config exits with code `2`; valid config loads cleanly.*
- [x] **P1.2 — Primary Proxy & Bounded Shadow Dispatcher:** Implement `httputil.ReverseProxy` primary path, `cappedTeeWriter` (`sync.Pool`), and bounded worker pool with `shadow_timeout_ms`. *AC: `-race` test proves a hanging shadow server adds <5ms to primary latency.*
- [x] **P1.3 — Read-Only Safety Guard & Circuit Breaker:** Implement `safety.Guard` blocking non-`GET`/`HEAD` and GraphQL `mutation` payloads by default, plus probabilistic `sample_rate` and consecutive-failure circuit breaker. *AC: Unit tests verify `POST` and GraphQL mutations are never shadowed; 5 consecutive shadow 500s open the circuit.*

## Phase 2: Structural Diff Engine & Telemetry
- [x] **P2.1 — JSON Normalizer & Structural Differ:** Implement `ignore_paths`, `sort_by`, `float_tolerance`, and recursive JSON diffing returning structured `[]Mismatch`. *AC: Unit tests cover nested objects, array sorting, float tolerance, and missing/extra keys.*
- [x] **P2.2 — Edge PII Hashing & OTel/JSONL Telemetry:** Implement SHA-256 hashing for `pii_paths`, JSONL mismatch writer, and OpenTelemetry counters (`shadow.diff.mismatch`, `shadow.skipped.oversized`). *AC: Integration test verifies raw email/PII never appears in emitted JSONL.*

## Phase 3: Auto-Denoiser CLI (The Wedge)
- [x] **P3.1 — Mismatch Clusterer & YAML Generator:** Implement `shadow-diff denoise <mismatches.jsonl>` detecting RFC3339 timestamps, UUIDs, and unsorted arrays to output a suggested YAML normalizer block. *AC: Fixture test with 100 noisy mismatches generates exact expected YAML rules.*

## Phase 4: Release
- [x] **P4.1 — End-to-End Integration Suite & GoReleaser:** Add full proxy-to-denoise integration test against local `httptest` billing servers and configure `.goreleaser.yaml` for Linux/macOS binaries. *AC: `go test -race ./...` and `goreleaser build --snapshot --clean` pass.*

## Phase 5: Migration Readiness (from Rust Anything review)
Inspired by record/replay parity gates and obligations tracking. Goal: turn
mismatch noise into a **cutover decision** (“is this route proven?”) instead of
a log-scraping exercise.

- [x] **P5.1 — Per-Route Parity Scorecard (`shadow-diff scorecard`):**
  Aggregate JSONL + in-memory counters into a per-route readiness table:
  `route`, `samples`, `matched`, `mismatched`, `mismatch_rate`, `p95_latency_delta_ms`,
  `last_sample_at`, `top_mismatch_paths`. Persist to
  `output.scorecard_path` (JSON) on graceful shutdown (SIGINT/SIGTERM flushes
  via `srv.Close`); CLI can
  also recompute from a JSONL corpus (`scorecard ./mismatches.jsonl`).
  Design notes:
  - Key by `(method, path template)` — collapse `/invoices/1` and `/invoices/2`
    into `/invoices/:id` (config `route_templates` or simple last-segment heuristic).
  - Scorecard is **additive** to JSONL (don’t break existing pipelines).
  - Omit routes below `min_samples` from “ready” lists (cold-start trap).
  *AC: Integration test drives 50 mixed-OK/mismatch requests and scorecard shows
  exact per-route counts + non-ready flags for under-sampled routes.*

- [x] **P5.2 — Cutover Gate (`shadow-diff gate --config shadow.yaml`):**
  Exit-code gate over the scorecard for CI/CD and deploy pipelines.
  Flags: `--min-samples N` (default 50), `--max-mismatch-rate F` (default 0),
  `--routes /invoices,/billing` (optional allowlist), `--require-all-routes`
  (fail if any configured route is unseen), `--timeout` on analysis window
  (e.g. `--since 24h`).
  Exit codes: `0` ready, `1` not ready / analysis error, `2` bad flags/config.
  Design notes:
  - Fail closed: unknown routes count as not-ready when `--require-all-routes`.
  - Print a short human table to stderr; machine-readable JSON on `--json`.
  - Do **not** invent samples — gate reads the same scorecard/JSONL as P5.1.
  *AC: Fixture with 50/50 clean routes and 1 route with a single mismatch →
  gate exits 1 listing only the dirty route; after denoise + ignore_paths
  re-run, gate exits 0.*

- [x] **P5.3 — Side-Effect Observability (shadow mutation census):**
  Close the “response looks equal but writes differ” blind spot. Count and
  classify shadow dispatches that would be writes (non-GET/HEAD or GraphQL
  mutation) when `allow_mutations` is on; always record a **dry-run contract
  check** (configured `dry_run_header` present on shadow hop). Emit counters
  (`shadow.side_effect.dispatched`, `shadow.side_effect.dry_run_missing`)
  and scorecard columns `shadow_write_attempts`, `dry_run_violations`.
  Design notes:
  - Fail closed in gate: any `dry_run_violation > 0` → not ready (P5.2).
  - Optional later: capture side-effect *descriptors* (SQL/HTTP method+path
    hashes from shadow logs via scrape sidecar) — out of scope for v0.2 core.
  *AC: Unit/integration test with `allow_mutations: true` shows shadow POST
  counted and a missing dry-run header increments the violation counter and
  blocks `gate`.*

- [x] **P5.4 — Dual-Hop Correlation IDs & Timing:**
  Make a mismatch diagnosable without guesswork. Inject/propagate
  `X-Shadow-Diff-Trace` (or reuse inbound `traceparent` if present) on both
  primary and shadow hops; record `trace_id`, `primary_latency_ms`,
  `shadow_latency_ms`, `queue_wait_ms` on every JSONL DiffResult (and zero
  impact on primary path — timing is already measured around enqueue).
  Design notes:
  - Cap/validate client-supplied trace headers (length + charset) — don’t
    trust raw client IDs as schema fields without sanitizing.
  - Config `output.trace_header` default `X-Shadow-Diff-Trace`.
  - Scorecard p95 latency delta uses these fields (P5.1).
  *AC: Proxy integration test asserts both upstreams receive the same trace
  header and JSONL lines include `primary_latency_ms` + `shadow_latency_ms`.*

### Suggested order & dependencies
| Order | Item | Depends on | Notes |
|-------|------|------------|-------|
| 1 | P5.4 correlation/timing | — | Cheap; improves all later analysis |
| 2 | P5.1 scorecard | P5.1 can start parallel to P5.4 | Aggregation layer |
| 3 | P5.2 gate | P5.1 | Gate is a consumer of scorecard |
| 4 | P5.3 side-effect census | P5.2 (for enforcement) | Counters first, gate hooks second |

### Non-goals (still)
- No web UI (Markdown/JSON scorecard is enough).
- No byte-for-byte replay gate (denoise + structural diff remain the parity model).
- No agent/anti-cheat harness (codegen is out of scope; we verify traffic, not patches).