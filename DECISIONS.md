# DECISIONS — shadow-diff

## ADR-001: Go Single Binary over TypeScript Middleware or Rust Proxy
- **Status:** Accepted
- **Context:** In-process Node.js middleware adds GC pressure when cloning JSON payloads and only works for JS backends. Rust (`tokio`/`hyper`) eliminates GC but slows v0.1 delivery on async body-cloning boilerplate.
- **Decision:** Build `shadow-diff` in Go as a standalone reverse proxy / sidecar binary using `net/http/httputil.ReverseProxy` and `sync.Pool` buffers.
- **Consequences:** Language-agnostic drop-in deployment (works in front of .NET, Java, Python, or Node APIs) with fast iteration velocity and a single static binary release.

## ADR-002: Fail-Closed Read-Only Default
- **Status:** Accepted
- **Context:** Accidentally shadowing a `POST` or GraphQL `mutation` can double-charge customers or corrupt production databases.
- **Decision:** Block all non-`GET`/`HEAD` requests and GraphQL `mutation` payloads from shadow dispatch by default. Opting in requires both `allow_mutations: true` and an explicit `dry_run_header` injected into the shadow request.
- **Consequences:** Safe by default for high-liability enterprise migrations.

## ADR-003: Bounded Worker Pool + Payload Cap Over Unbounded Goroutines
- **Status:** Accepted
- **Context:** Cloning 10MB responses or spawning unbounded goroutines during a traffic spike can OOM the proxy and take down primary traffic.
- **Decision:** Cap captured bodies at `max_body_bytes` (default `512KB`) and bound shadow concurrency with a fixed worker pool that drops excess shadow traffic under load.
- **Consequences:** Primary traffic remains insulated from shadow resource exhaustion.

## ADR-004: Edge PII Hashing Before Emission
- **Status:** Accepted
- **Context:** Mismatch logs often capture customer names, emails, or account IDs, creating compliance risk in log aggregators.
- **Decision:** Hash all values at configured `pii_paths` with SHA-256 in memory before writing JSONL logs or OpenTelemetry attributes.
- **Consequences:** Engineers can still see *whether* two values differed without storing raw PII in logs.