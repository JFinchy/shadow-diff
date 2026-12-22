// Package safety implements fail-closed read-only guards, sampling, and the
// shadow circuit breaker.
package safety

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Reason strings returned by Guard.ShouldShadow.
const (
	ReasonOK              = ""
	ReasonMethodBlocked   = "method_not_read_only"
	ReasonGraphQLMutation = "graphql_mutation"
	ReasonNotSampled      = "not_sampled"
	ReasonCircuitOpen     = "circuit_open"
	ReasonMutationsDenied = "mutations_not_allowed"
)

// Guard decides whether a request may be shadowed.
type Guard interface {
	// ShouldShadow returns false and a reason if the request is unsafe or not sampled.
	ShouldShadow(r *http.Request, bodyPreview []byte) (allowed bool, reason string)
}

// Default circuit-breaker thresholds (AC: 5 consecutive shadow 500s open).
const (
	DefaultFailureThreshold = 5
	DefaultSuccessThreshold = 2
	DefaultOpenTimeout      = 5 * time.Second
)

// CircuitState is the breaker state machine.
type CircuitState int32

const (
	CircuitClosed CircuitState = iota
	CircuitOpen
	CircuitHalfOpen
)

func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// StaticGuard is the default method/GraphQL/sampling guard.
type StaticGuard struct {
	sampleRate     float64
	allowMutations bool
	dryRunHeader   string
}

// NewStaticGuard builds a Guard. sampleRate is clamped to [0,1].
func NewStaticGuard(sampleRate float64, allowMutations bool, dryRunHeader string) *StaticGuard {
	if sampleRate < 0 {
		sampleRate = 0
	}
	if sampleRate > 1 {
		sampleRate = 1
	}
	return &StaticGuard{
		sampleRate:     sampleRate,
		allowMutations: allowMutations,
		dryRunHeader:   dryRunHeader,
	}
}

// ShouldShadow implements Guard.
func (g *StaticGuard) ShouldShadow(r *http.Request, bodyPreview []byte) (bool, string) {
	method := strings.ToUpper(r.Method)
	readOnly := method == http.MethodGet || method == http.MethodHead

	// Check GraphQL mutations before the method guard so the reason is specific.
	mutation := isGraphQLMutation(r.Header.Get("Content-Type"), bodyPreview)
	// GET/HEAD may smuggle a mutation via ?query= (empty body).
	if !mutation && readOnly {
		mutation = isGraphQLMutationQuery(r)
	}
	if mutation && (!g.allowMutations || g.dryRunHeader == "") {
		return false, ReasonGraphQLMutation
	}
	if !readOnly {
		if !g.allowMutations || g.dryRunHeader == "" {
			return false, ReasonMethodBlocked
		}
	}

	if g.sampleRate < 1 && !sampled(g.sampleRate) {
		return false, ReasonNotSampled
	}
	return true, ReasonOK
}

// isGraphQLMutationQuery reports whether URL query parameters carry a mutation.
func isGraphQLMutationQuery(r *http.Request) bool {
	q := r.URL.Query()
	query := q.Get("query")
	if query == "" {
		return false
	}
	return selectedOperationKind(query, q.Get("operationName")) == "mutation"
}

// DryRunHeader returns the configured dry-run header name (empty if none).
func (g *StaticGuard) DryRunHeader() string { return g.dryRunHeader }

// isGraphQLMutation reports whether the request body is a GraphQL mutation.
// Unparseable bodies are not treated as mutations (method guard still blocks
// non-GET/HEAD by default). When operationName selects a mutation — or cannot
// be resolved against a document that contains mutations — fails closed.
func isGraphQLMutation(contentType string, body []byte) bool {
	return IsGraphQLMutationBody(contentType, body)
}

// IsGraphQLMutationBody reports whether a payload is a GraphQL mutation document.
// Exported for side-effect census (P5.3).
func IsGraphQLMutationBody(contentType string, body []byte) bool {
	if len(body) == 0 {
		return false
	}
	ct := strings.ToLower(contentType)
	if ct != "" && !strings.Contains(ct, "json") && !strings.Contains(ct, "graphql") {
		return false
	}

	// application/graphql (and similar): the body is the query document itself.
	if strings.Contains(ct, "graphql") && !strings.Contains(ct, "json") {
		return selectedOperationKind(string(body), "") == "mutation"
	}

	var payload struct {
		Query         string `json:"query"`
		OperationName string `json:"operationName"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return false
	}
	return selectedOperationKind(payload.Query, payload.OperationName) == "mutation"
}

// IsGraphQLMutationRequest reports mutations via body or URL query params.
// Exported for side-effect census (P5.3).
func IsGraphQLMutationRequest(r *http.Request, body []byte) bool {
	if IsGraphQLMutationBody(r.Header.Get("Content-Type"), body) {
		return true
	}
	if isGraphQLMutationQuery(r) {
		return true
	}
	return false
}

// selectedOperationKind resolves which operation runs: named operation when
// operationName is set, otherwise the first top-level operation.
func selectedOperationKind(query, operationName string) string {
	q := stripLeadingComments(strings.TrimSpace(query))
	if q == "" {
		return ""
	}
	if operationName != "" {
		for _, kind := range []string{"mutation", "query", "subscription"} {
			if indexNamedOperation(q, kind, operationName) >= 0 {
				return kind
			}
		}
		// Fail closed: named op not found — if the document contains any
		// mutation, treat as mutation (ADR-002).
		if firstOperationKind(q) == "mutation" || documentContainsMutation(q) {
			return "mutation"
		}
		return firstOperationKind(q)
	}
	return firstOperationKind(q)
}

func stripLeadingComments(q string) string {
	for strings.HasPrefix(q, "#") {
		nl := strings.IndexByte(q, '\n')
		if nl < 0 {
			return ""
		}
		q = strings.TrimSpace(q[nl+1:])
	}
	return q
}

// documentContainsMutation reports whether any mutation operation exists.
func documentContainsMutation(q string) bool {
	return indexOperationKeyword(q, "mutation") >= 0
}

// indexNamedOperation finds `kind Name` at a top-level position, else -1.
func indexNamedOperation(q, kind, name string) int {
	start := 0
	for {
		i := indexOperationKeyword(q[start:], kind)
		if i < 0 {
			return -1
		}
		i += start
		rest := q[i+len(kind):]
		rest = strings.TrimLeft(rest, " \t\r\n(")
		if strings.HasPrefix(rest, name) {
			end := len(name)
			if len(rest) > end {
				next := rest[end]
				if next == ' ' || next == '\t' || next == '\n' || next == '\r' || next == '(' || next == '{' || next == ':' {
					return i
				}
			} else {
				return i
			}
		}
		start = i + len(kind)
		if start >= len(q) {
			return -1
		}
	}
}

// firstOperationKind returns the first top-level GraphQL operation type by
// position in the document (query before a later mutation, etc.).
func firstOperationKind(query string) string {
	q := stripLeadingComments(strings.TrimSpace(query))
	bestIdx := -1
	bestKind := ""
	for _, kind := range []string{"mutation", "query", "subscription"} {
		idx := indexOperationKeyword(q, kind)
		if idx >= 0 && (bestIdx < 0 || idx < bestIdx) {
			bestIdx = idx
			bestKind = kind
		}
	}
	return bestKind
}

func indexOperationKeyword(q, kind string) int {
	for i := 0; i+len(kind) <= len(q); i++ {
		if !strings.HasPrefix(q[i:], kind) {
			continue
		}
		if i > 0 {
			prev := q[i-1]
			if prev != ' ' && prev != '\t' && prev != '\n' && prev != '\r' && prev != '{' && prev != ';' {
				continue
			}
		}
		end := i + len(kind)
		if end < len(q) {
			next := q[end]
			if next != ' ' && next != '\t' && next != '\n' && next != '\r' && next != '(' && next != '{' && next != ':' {
				continue
			}
		}
		return i
	}
	return -1
}

// sampled returns true with probability rate; fails closed on entropy errors.
func sampled(rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return false
	}
	v := binary.BigEndian.Uint64(b[:]) >> 11
	return float64(v)/(1<<53) < rate
}

// Breaker is a consecutive-failure circuit breaker for shadow dispatch.
type Breaker struct {
	mu               sync.Mutex
	state            CircuitState
	consecutiveFails int
	consecutiveOKs   int
	failureThreshold int
	successThreshold int
	openTimeout      time.Duration
	openUntil        time.Time
	now              func() time.Time
	opened           atomic.Uint64
}

// NewBreaker builds a breaker. Non-positive thresholds/timeouts use defaults.
func NewBreaker(failureThreshold, successThreshold int, openTimeout time.Duration) *Breaker {
	if failureThreshold <= 0 {
		failureThreshold = DefaultFailureThreshold
	}
	if successThreshold <= 0 {
		successThreshold = DefaultSuccessThreshold
	}
	if openTimeout <= 0 {
		openTimeout = DefaultOpenTimeout
	}
	return &Breaker{
		failureThreshold: failureThreshold,
		successThreshold: successThreshold,
		openTimeout:      openTimeout,
		now:              time.Now,
	}
}

// Allow reports whether a shadow attempt may proceed under the current state.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case CircuitClosed:
		return true
	case CircuitOpen:
		if !b.now().Before(b.openUntil) {
			b.state = CircuitHalfOpen
			b.consecutiveOKs = 0
			return true
		}
		return false
	case CircuitHalfOpen:
		return true
	}
	return false
}

// RecordSuccess reports a successful shadow attempt.
func (b *Breaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case CircuitHalfOpen:
		b.consecutiveOKs++
		if b.consecutiveOKs >= b.successThreshold {
			b.state = CircuitClosed
			b.consecutiveFails = 0
			b.consecutiveOKs = 0
		}
	case CircuitClosed:
		b.consecutiveFails = 0
	}
}

// RecordFailure reports a shadow failure (transport error or 5xx).
// AC: failureThreshold consecutive failures open the circuit.
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case CircuitHalfOpen:
		b.tripLocked()
	case CircuitClosed:
		b.consecutiveFails++
		if b.consecutiveFails >= b.failureThreshold {
			b.tripLocked()
		}
	}
}

// State returns the current circuit state, lazily half-opening on timeout.
func (b *Breaker) State() CircuitState {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == CircuitOpen && !b.now().Before(b.openUntil) {
		b.state = CircuitHalfOpen
		b.consecutiveOKs = 0
	}
	return b.state
}

// Failures returns consecutive failure count while closed.
func (b *Breaker) Failures() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.consecutiveFails
}

// OpenCount returns how many times the circuit has tripped open.
func (b *Breaker) OpenCount() uint64 { return b.opened.Load() }

func (b *Breaker) tripLocked() {
	b.state = CircuitOpen
	b.consecutiveFails = 0
	b.consecutiveOKs = 0
	b.openUntil = b.now().Add(b.openTimeout)
	b.opened.Add(1)
}

// combinedGuard applies method/GraphQL/sampling then the circuit breaker.
type combinedGuard struct {
	inner   Guard
	breaker *Breaker
}

// WithBreaker wraps inner so open circuits reject shadowing.
func WithBreaker(inner Guard, b *Breaker) Guard {
	return &combinedGuard{inner: inner, breaker: b}
}

func (g *combinedGuard) ShouldShadow(r *http.Request, body []byte) (bool, string) {
	if !g.breaker.Allow() {
		return false, ReasonCircuitOpen
	}
	return g.inner.ShouldShadow(r, body)
}

// ReadBodyPreview reads up to limit bytes and restores r.Body for later use.
func ReadBodyPreview(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	preview, err := io.ReadAll(io.LimitReader(r.Body, limit))
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(preview), r.Body))
	return preview, nil
}
