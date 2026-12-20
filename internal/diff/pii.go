package diff

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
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

// HasherFromPaths returns a hasher that only redacts matching paths and
// passes other values through unchanged.
func HasherFromPaths(piiPaths []string) func(path string, val any) any {
	if len(piiPaths) == 0 {
		return func(_ string, val any) any { return val }
	}
	return func(path string, val any) any {
		if matchesAny(path, piiPaths) {
			return HashValue(val)
		}
		return val
	}
}
