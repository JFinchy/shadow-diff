package diff

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// HashValue returns a short hex digest suitable for mismatch logs.
// Structured values are marshaled first so equality still correlates without
// exposing raw contents.
func HashValue(val any) string {
	var raw []byte
	switch v := val.(type) {
	case string:
		raw = []byte(v)
	case nil:
		return ""
	default:
		b, err := json.Marshal(v)
		if err != nil {
			raw = []byte(fmt.Sprintf("%v", v))
		} else {
			raw = b
		}
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:8]) // 64-bit prefix; enough to correlate
}

// HasherFromPaths returns a hasher that redacts:
//   - values whose path matches a pii_path (exact or wildcard), and
//   - values at ancestor paths of a pii_path (missing/extra/type on a parent), and
//   - values at descendants when pii_path names a parent subtree (e.g. $.customer).
//
// Non-PII paths pass through unchanged.
func HasherFromPaths(piiPaths []string) func(path string, val any) any {
	if len(piiPaths) == 0 {
		return func(_ string, val any) any { return val }
	}
	return func(path string, val any) any {
		if coversPII(path, piiPaths) {
			return HashValue(val)
		}
		return val
	}
}

// coversPII reports whether a mismatch at path must be redacted given piiPaths.
func coversPII(path string, piiPaths []string) bool {
	pathSegs := splitPath(path)
	for _, p := range piiPaths {
		// Exact / wildcard equality (path is the PII leaf or matches pattern).
		if pathMatches(path, p) {
			return true
		}
		pSegs := splitPath(p)
		// Ancestor relationship either way: one path is a segment-prefix of the
		// other, with wildcards interpreted on the pii_path side only.
		if ancestorRelated(pathSegs, pSegs) {
			return true
		}
	}
	return false
}

// ancestorRelated reports whether pathSegs and patternSegs form an ancestor /
// descendant pair (either is a prefix of the other). Wildcards in patternSegs
// match concrete segments of pathSegs; pathSegs never contains wildcards.
func ancestorRelated(pathSegs, patternSegs []string) bool {
	// path is ancestor of (or equal to) the pattern: pathSegs prefixes patternSegs.
	if len(pathSegs) <= len(patternSegs) {
		ok := true
		for i := range pathSegs {
			// pattern side may be [*] / *; path side is concrete.
			if !segMatch(pathSegs[i], patternSegs[i]) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	// Pattern is ancestor of path (config names a parent subtree).
	if len(patternSegs) <= len(pathSegs) {
		ok := true
		for i := range patternSegs {
			if !segMatch(pathSegs[i], patternSegs[i]) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}
