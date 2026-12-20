# AGENTS.md — shadow-diff

## Mission
Lightweight, single-binary Go reverse proxy and auto-denoising CLI for safe, read-only dual-source-of-truth API migrations.

## Stack & Commands
- **Language:** Go 1.23+ (standard library first; minimal external dependencies)
- **Test:** `go test -race ./...`
- **Vet & Lint:** `go vet ./...`
- **Build:** `go build -o bin/shadow-diff ./cmd/shadow-diff`

## Hard Operating Rules (Orchestrator + Sub-Agents)
1. **Fail-Closed Read-Only Default:** Never dispatch shadow requests for non-`GET`/`HEAD` HTTP methods or GraphQL `mutation` payloads unless explicitly opted in via `allow_mutations` + `dry_run_header`.
2. **Primary Path Is Sacred:** Shadow dispatch, normalization, diffing, and telemetry MUST run asynchronously. A shadow failure, panic, or timeout MUST NEVER delay or fail the primary response.
3. **Bounded Memory:** Enforce `max_body_bytes` on both primary and shadow response captures. Never buffer unbounded HTTP bodies in memory.
4. **Atomic PRs:** One subtask ID per branch (`feat/p1-t2-proxy-core`). No drive-by refactors.
5. **Verification Gate:** Every PR must pass `go vet ./... && go test -race ./... && go build ./...` before review.

## Forbidden Patterns
- Unbounded goroutine spawning without a worker pool or semaphore cap.
- Logging raw PII values (always hash or redact configured sensitive paths at the edge).
- Blocking the primary `http.ResponseWriter` while waiting for the shadow upstream.

## Sub-Agent Task Brief Template
- **Role:** [Builder | Reviewer | Git-Ops]
- **Task ID:** [e.g., P1.2]
- **Branch / Worktree:** `feat/<id>-<slug>`
- **Objective:** 1–2 sentences.
- **Allowed Files:** Exact directories/files.
- **Acceptance Criteria:** Concrete behavior + required `-race` tests + passing command.