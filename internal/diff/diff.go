// Package diff implements structural JSON comparison with path normalization
// and edge PII hashing.
package diff

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
)

// Mismatch is one structural difference between primary and shadow bodies.
type Mismatch struct {
	Path       string `json:"path"`        // JSONPath-like, e.g. "$.orders[0].total"
	Kind       string `json:"kind"`        // value_diff | type_diff | missing_shadow | extra_shadow
	PrimaryVal any    `json:"primary_val"` // edge-hashed if path matches pii_paths
	ShadowVal  any    `json:"shadow_val"`
}

// Kinds of structural mismatch.
const (
	KindValueDiff     = "value_diff"
	KindTypeDiff      = "type_diff"
	KindMissingShadow = "missing_shadow"
	KindExtraShadow   = "extra_shadow"
	KindStatusDiff    = "status_diff"
	// KindTruncated marks a record where MaxMismatches capped the output;
	// PrimaryVal carries "…[+N more mismatches]".
	KindTruncated = "truncated"
	// KindShadowError records a shadow transport failure (timeout/refused)
	// as a dirty observation; ShadowVal is "timeout" or "transport_error".
	KindShadowError = "shadow_error"
	// KindBodyTruncated records that one or both bodies exceeded
	// max_body_bytes (or the gzip decode ceiling) and could not be compared;
	// ShadowVal names which side ("primary_truncated" | "shadow_truncated" |
	// "both_truncated"). Counted as dirty — unknown parity must not pass.
	KindBodyTruncated = "body_truncated"
)

// Options controls normalization before comparison.
type Options struct {
	IgnorePaths    []string
	SortBy         map[string]string // JSONPath → object key used to order array elements
	FloatTolerance float64
	PIIPaths       []string
	// MaxMismatches caps how many mismatches Compare stores (0 = unlimited).
	// Beyond the cap the walk continues only to count omissions, keeping
	// worker memory bounded on pathological bodies; one KindTruncated marker
	// with the exact omitted count is appended.
	MaxMismatches int
	// HashPII, when non-nil, replaces values at PIIPaths before emit.
	// Defaults to SHA-256 hex when nil and PIIPaths are set.
	HashPII func(path string, val any) any
}

// collector bounds stored mismatches while counting omissions.
type collector struct {
	out     []Mismatch
	limit   int // 0 = unlimited
	omitted int
}

func (c *collector) add(m Mismatch) {
	if c.limit > 0 && len(c.out) >= c.limit {
		c.omitted++
		return
	}
	c.out = append(c.out, m)
}

// Compare normalizes both bodies and returns structural mismatches.
// Unparseable bodies yield a single type_diff-style mismatch via error.
func Compare(primaryBody, shadowBody []byte, opts Options) ([]Mismatch, error) {
	var p, s any
	if err := json.Unmarshal(primaryBody, &p); err != nil {
		return nil, fmt.Errorf("parse primary: %w", err)
	}
	if err := json.Unmarshal(shadowBody, &s); err != nil {
		return nil, fmt.Errorf("parse shadow: %w", err)
	}

	p = normalize(p, opts, "$")
	s = normalize(s, opts, "$")

	hash := opts.HashPII
	if hash == nil && len(opts.PIIPaths) > 0 {
		// Production path: path-aware hasher (DefaultPIIHasher hashes everything
		// and is only for callers that explicitly opt in).
		hash = HasherFromPaths(opts.PIIPaths)
	}

	c := &collector{limit: opts.MaxMismatches}
	diffValues("$", p, s, opts, hash, c)
	if len(c.out) == 0 {
		return nil, nil
	}
	if c.omitted > 0 {
		c.out = append(c.out, Mismatch{
			Path:       "$",
			Kind:       KindTruncated,
			PrimaryVal: fmt.Sprintf("…[+%d more mismatches]", c.omitted),
			ShadowVal:  nil,
		})
	}
	return c.out, nil
}

// normalize deep-copies v applying ignore_paths removal and sort_by ordering.
func normalize(v any, opts Options, path string) any {
	if matchesAny(path, opts.IgnorePaths) {
		return nil // ignored paths are stripped from both sides before compare
	}

	switch node := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(node))
		for k, child := range node {
			cp := joinKey(path, k)
			if matchesAny(cp, opts.IgnorePaths) {
				continue
			}
			out[k] = normalize(child, opts, cp)
		}
		return out
	case []any:
		out := make([]any, len(node))
		for i, child := range node {
			out[i] = normalize(child, opts, fmt.Sprintf("%s[%d]", path, i))
		}
		if key, ok := sortKeyFor(opts, path); ok {
			out = sortArrayBy(out, key)
		}
		return out
	default:
		return v
	}
}

// sortKeyFor resolves a sort_by key for a concrete array path, also trying
// the generalized [*] form so denoise-emitted rules apply to every index.
func sortKeyFor(opts Options, path string) (string, bool) {
	if key, ok := opts.SortBy[path]; ok {
		return key, true
	}
	if g := generalizeArrayIndices(path); g != path {
		if key, ok := opts.SortBy[g]; ok {
			return key, true
		}
	}
	return "", false
}

var concreteIndexRe = regexp.MustCompile(`\[\d+\]`)

func generalizeArrayIndices(p string) string {
	return concreteIndexRe.ReplaceAllString(p, "[*]")
}

func diffValues(path string, p, s any, opts Options, hash func(string, any) any, c *collector) {
	// After normalize, ignored paths are gone from both trees.
	pMap, pIsMap := p.(map[string]any)
	sMap, sIsMap := s.(map[string]any)
	if pIsMap && sIsMap {
		seen := make(map[string]bool, len(pMap)+len(sMap))
		for k, pv := range pMap {
			seen[k] = true
			cp := joinKey(path, k)
			sv, ok := sMap[k]
			if !ok {
				c.add(Mismatch{
					Path:       cp,
					Kind:       KindMissingShadow,
					PrimaryVal: maybeHash(cp, pv, hash),
					ShadowVal:  nil,
				})
				continue
			}
			diffValues(cp, pv, sv, opts, hash, c)
		}
		for k, sv := range sMap {
			if seen[k] {
				continue
			}
			cp := joinKey(path, k)
			c.add(Mismatch{
				Path:       cp,
				Kind:       KindExtraShadow,
				PrimaryVal: nil,
				ShadowVal:  maybeHash(cp, sv, hash),
			})
		}
		return
	}

	pArr, pIsArr := p.([]any)
	sArr, sIsArr := s.([]any)
	if pIsArr && sIsArr {
		n := len(pArr)
		if len(sArr) > n {
			n = len(sArr)
		}
		for i := 0; i < n; i++ {
			cp := fmt.Sprintf("%s[%d]", path, i)
			switch {
			case i >= len(pArr):
				c.add(Mismatch{
					Path:       cp,
					Kind:       KindExtraShadow,
					PrimaryVal: nil,
					ShadowVal:  maybeHash(cp, sArr[i], hash),
				})
			case i >= len(sArr):
				c.add(Mismatch{
					Path:       cp,
					Kind:       KindMissingShadow,
					PrimaryVal: maybeHash(cp, pArr[i], hash),
					ShadowVal:  nil,
				})
			default:
				diffValues(cp, pArr[i], sArr[i], opts, hash, c)
			}
		}
		return
	}

	// Leaf comparison (or type mismatch).
	if !sameKind(p, s) {
		c.add(Mismatch{
			Path:       path,
			Kind:       KindTypeDiff,
			PrimaryVal: maybeHash(path, p, hash),
			ShadowVal:  maybeHash(path, s, hash),
		})
		return
	}
	if !valuesEqual(p, s, opts.FloatTolerance) {
		c.add(Mismatch{
			Path:       path,
			Kind:       KindValueDiff,
			PrimaryVal: maybeHash(path, p, hash),
			ShadowVal:  maybeHash(path, s, hash),
		})
	}
}

func maybeHash(path string, v any, hash func(string, any) any) any {
	if hash == nil {
		return v
	}
	return hash(path, v)
}

func sameKind(a, b any) bool {
	switch a.(type) {
	case map[string]any:
		_, ok := b.(map[string]any)
		return ok
	case []any:
		_, ok := b.([]any)
		return ok
	case string:
		_, ok := b.(string)
		return ok
	case bool:
		_, ok := b.(bool)
		return ok
	case nil:
		return b == nil
	case float64:
		_, ok := b.(float64)
		return ok
	default:
		// json.Number or other
		return fmt.Sprintf("%T", a) == fmt.Sprintf("%T", b)
	}
}

func valuesEqual(a, b any, tol float64) bool {
	af, aIsFloat := a.(float64)
	bf, bIsFloat := b.(float64)
	if aIsFloat && bIsFloat {
		if tol > 0 && math.Abs(af-bf) <= tol {
			return true
		}
		return af == bf || (math.IsNaN(af) && math.IsNaN(bf))
	}
	// Use canonical JSON for stable equality of strings/bools/nil.
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return false
	}
	return string(ab) == string(bb)
}

func joinKey(path, key string) string {
	if path == "$" {
		return "$." + key
	}
	return path + "." + key
}

// matchesAny reports whether path matches any pattern.
// Patterns support exact match and a trailing ".*" prefix wildcard on the
// final segment (e.g. "$.items.*.id"), plus "$" root.
func matchesAny(path string, patterns []string) bool {
	for _, pat := range patterns {
		if pathMatches(path, pat) {
			return true
		}
	}
	return false
}

func pathMatches(path, pattern string) bool {
	if pattern == path {
		return true
	}
	if pattern == "$" {
		return true
	}
	// Segment-wise match supporting [*] (any index) and trailing .* (subtree).
	return matchSegments(splitPath(path), splitPath(pattern))
}

func splitPath(p string) []string {
	// "$.a[0].b" → ["$", "a", "[0]", "b"]
	var segs []string
	cur := strings.Builder{}
	flush := func() {
		if cur.Len() > 0 {
			segs = append(segs, cur.String())
			cur.Reset()
		}
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		switch c {
		case '.':
			flush()
		case '[':
			flush()
			cur.WriteByte(c)
			for i+1 < len(p) && p[i+1] != ']' && p[i+1] != '.' {
				i++
				cur.WriteByte(p[i])
			}
			if i+1 < len(p) && p[i+1] == ']' {
				i++
				cur.WriteByte(']')
			}
			segs = append(segs, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return segs
}

func matchSegments(path, pattern []string) bool {
	// Trailing .* in pattern: match path prefix as subtree.
	if len(pattern) > 0 && pattern[len(pattern)-1] == ".*" {
		pattern = pattern[:len(pattern)-1]
		if len(path) < len(pattern) {
			return false
		}
		for i := range pattern {
			if !segMatch(path[i], pattern[i]) {
				return false
			}
		}
		return true
	}
	if len(path) != len(pattern) {
		return false
	}
	for i := range pattern {
		if !segMatch(path[i], pattern[i]) {
			return false
		}
	}
	return true
}

func segMatch(pathSeg, patSeg string) bool {
	if patSeg == "[*]" {
		return strings.HasPrefix(pathSeg, "[") && strings.HasSuffix(pathSeg, "]")
	}
	if patSeg == "*" {
		return true
	}
	return pathSeg == patSeg
}

// sortArrayBy orders array elements (objects) by the given key's value.
// Non-object elements keep relative order at the end.
func sortArrayBy(arr []any, key string) []any {
	type item struct {
		idx int
		val any
		obj bool
	}
	items := make([]item, len(arr))
	for i, el := range arr {
		if m, ok := el.(map[string]any); ok {
			items[i] = item{idx: i, val: m[key], obj: true}
		} else {
			items[i] = item{idx: i, val: nil, obj: false}
		}
	}
	// Stable sort: objects by key value, non-objects after, original order preserved.
	idxs := make([]int, len(arr))
	for i := range idxs {
		idxs[i] = i
	}
	less := func(a, b int) bool {
		ia, ib := items[a], items[b]
		if ia.obj != ib.obj {
			return ia.obj // objects first
		}
		if !ia.obj {
			return false
		}
		return lessAny(ia.val, ib.val)
	}
	for i := 1; i < len(idxs); i++ {
		for j := i; j > 0 && less(idxs[j], idxs[j-1]); j-- {
			idxs[j], idxs[j-1] = idxs[j-1], idxs[j]
		}
	}
	sorted := make([]any, len(arr))
	for i, ix := range idxs {
		sorted[i] = arr[ix]
	}
	return sorted
}

func lessAny(a, b any) bool {
	af, aok := toFloat(a)
	bf, bok := toFloat(b)
	if aok && bok {
		return af < bf
	}
	return fmt.Sprintf("%v", a) < fmt.Sprintf("%v", b)
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		return 0, false
	default:
		return 0, false
	}
}
