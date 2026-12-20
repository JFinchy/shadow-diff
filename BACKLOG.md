# BACKLOG — shadow-diff

## Phase 1: Safe Reverse Proxy Core
- [ ] **P1.1 — Go Module & Config Loader:** Initialize `go.mod`, CLI flags (`proxy`, `denoise`), YAML config struct with validation, and GitHub Actions CI (`go vet` + `go test -race`). *AC: Invalid config exits with code `2`; valid config loads cleanly.*
- [ ] **P1.2 — Primary Proxy & Bounded Shadow Dispatcher:** Implement `httputil.ReverseProxy` primary path, `cappedTeeWriter` (`sync.Pool`), and bounded worker pool with `shadow_timeout_ms`. *AC: `-race` test proves a hanging shadow server adds <5ms to primary latency.*
- [ ] **P1.3 — Read-Only Safety Guard & Circuit Breaker:** Implement `safety.Guard` blocking non-`GET`/`HEAD` and GraphQL `mutation` payloads by default, plus probabilistic `sample_rate` and consecutive-failure circuit breaker. *AC: Unit tests verify `POST` and GraphQL mutations are never shadowed; 5 consecutive shadow 500s open the circuit.*

## Phase 2: Structural Diff Engine & Telemetry
- [x] **P2.1 — JSON Normalizer & Structural Differ:** Implement `ignore_paths`, `sort_by`, `float_tolerance`, and recursive JSON diffing returning structured `[]Mismatch`. *AC: Unit tests cover nested objects, array sorting, float tolerance, and missing/extra keys.*
- [x] **P2.2 — Edge PII Hashing & OTel/JSONL Telemetry:** Implement SHA-256 hashing for `pii_paths`, JSONL mismatch writer, and OpenTelemetry counters (`shadow.diff.mismatch`, `shadow.skipped.oversized`). *AC: Integration test verifies raw email/PII never appears in emitted JSONL.*

## Phase 3: Auto-Denoiser CLI (The Wedge)
- [x] **P3.1 — Mismatch Clusterer & YAML Generator:** Implement `shadow-diff denoise <mismatches.jsonl>` detecting RFC3339 timestamps, UUIDs, and unsorted arrays to output a suggested YAML normalizer block. *AC: Fixture test with 100 noisy mismatches generates exact expected YAML rules.*

## Phase 4: Release
- [x] **P4.1 — End-to-End Integration Suite & GoReleaser:** Add full proxy-to-denoise integration test against local `httptest` billing servers and configure `.goreleaser.yaml` for Linux/macOS binaries. *AC: `go test -race ./...` and `goreleaser build --snapshot --clean` pass.*