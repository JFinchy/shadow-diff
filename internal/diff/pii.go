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
// True when path matches a pattern, is an ancestor of one, or is a descendant
// of a non-leaf pattern (subtree protection).
func coversPII(path string, piiPaths []string) bool {
	pathSegs := splitPath(path)
	for _, p := range piiPaths {
		// Exact / wildcard equality (path is the PII leaf or matches pattern).
		if pathMatches(path, p) {
			return true
		}
		pSegs := splitPath(p)
		// path is a strict ancestor of the PII pattern (emit on parent key).
		if len(pathSegs) <= len(pSegs) && segPrefixMatch(pathSegs, pSegs) {
			return true
		}
		// PII pattern is an ancestor/subtree of path (config names a parent).
		if len(pSegs) <= len(pathSegs) && segPrefixMatch(pSegs, pathSegs) {
			return true
		}
	}
	return false
}

// segPrefixMatch reports whether pat is a segment-wise prefix of concrete
// (pat may contain wildcards; concrete segments are matched against them).
func segPrefixMatch(pat, concrete []string) bool {
	if len(pat) > len(concrete) {
		return false
	}
	for i := range pat {
		// Wildcards live on the pattern side (pat[i]); also accept reverse
		// when both are concrete and equal.
		if !segMatch(concrete[i], pat[i]) && pat[i] != concrete[i] {
			return false
		}
	}
	return true
}
