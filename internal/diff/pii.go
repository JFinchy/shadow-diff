package diff

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// DefaultPIIHasher SHA-256-hashes scalar values (and JSON-encoded composites)
// when the path matches a configured pii_path. Non-scalar values are hashed
// via their canonical JSON encoding.
func DefaultPIIHasher(path string, val any) any {
	if val == nil {
		return nil
	}
	return HashValue(val)
}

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

// HasherFromPaths returns a hasher that redacts matching paths and any
// ancestor path whose subtree contains a PII path (so missing/extra/type
// mismatches on a parent key never leak raw descendants).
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

// coversPII reports whether path is a PII path or an ancestor of one.
func coversPII(path string, piiPaths []string) bool {
	for _, p := range piiPaths {
		if path == p {
			return true
		}
		// path is a strict ancestor of p (p lives under path)
		if strings.HasPrefix(p, path+".") || strings.HasPrefix(p, path+"[") {
			return true
		}
		// Wildcard patterns under path, e.g. path=$.customer, p=$.customer.*.email
		if strings.HasPrefix(p, path) {
			rest := p[len(path):]
			if strings.HasPrefix(rest, ".") || strings.HasPrefix(rest, "[") || strings.HasPrefix(rest, ".*") {
				return true
			}
		}
	}
	return false
}
