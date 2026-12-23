// Package denoise clusters recurring mismatch noise and emits YAML normalizer rules.
package denoise

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/your-org/shadow-diff/internal/telemetry"
)

// Thresholds for promoting a path into a suggested rule.
const (
	// DefaultMinRatio is the fraction of classified values that must share a
	// noise kind before the path is ignored.
	DefaultMinRatio = 0.80
	// DefaultMinCount is the minimum mismatch observations at a path.
	DefaultMinCount = 3
	// maxUniquePaths caps distinct path stats per run (consumer-side memory
	// bound against corpora with dynamic object keys).
	maxUniquePaths = 10_000
)

var (
	uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	// RFC3339 and common variants produced by Go / JS serializers.
	tsLayouts = []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.000Z07:00",
		"2006-01-02T15:04:05Z07:00",
		"2006-01-02 15:04:05.999999999 -0700 MST",
	}
	// parent[i] — element is a leaf value (string/number array).
	arrayIndexRe = regexp.MustCompile(`^(.*)\[\d+\]$`)
	// parent[i].field... — leaf under an array element (object arrays).
	arrayLeafRe = regexp.MustCompile(`^(.*)\[(\d+)\](\..+)$`)
)

// Mismatch mirrors the JSONL mismatch object.
type Mismatch struct {
	Path       string `json:"path"`
	Kind       string `json:"kind"`
	PrimaryVal any    `json:"primary_val"`
	ShadowVal  any    `json:"shadow_val"`
}

// Record is one JSONL line (subset of telemetry.DiffResult).
type Record struct {
	RequestID  string     `json:"request_id"`
	Method     string     `json:"method"`
	Path       string     `json:"path"`
	Mismatches []Mismatch `json:"mismatches"`
}

// PathStats aggregates observations for one JSON path.
type PathStats struct {
	Path       string
	Total      int // value/type mismatches at this exact path
	Timestamps int
	UUIDs      int
	Other      int
	NullPairs  int
}

// SortCandidate is a proposed sort_by rule for an array parent path.
type SortCandidate struct {
	ArrayPath string
	Key       string
	Count     int // order-only observations supporting this rule
	Sample    int // total array-order samples examined
}

// sideVals accumulates per-index values for one side of an array comparison.
type sideVals struct {
	byIndex map[int]any
}

// Result is the full denoise analysis.
type Result struct {
	Records     int
	Mismatches  int
	IgnorePaths []PathStats     // sorted by path
	SortBy      []SortCandidate // sorted by array path
	MinRatio    float64
	MinCount    int
}

// Analyze reads JSONL from r and returns clustered noise rules.
func Analyze(r io.Reader, minRatio float64, minCount int) (*Result, error) {
	if minRatio <= 0 {
		minRatio = DefaultMinRatio
	}
	if minCount <= 0 {
		minCount = DefaultMinCount
	}
	res := &Result{MinRatio: minRatio, MinCount: minCount}
	byPath := map[string]*PathStats{}

	// Aggregated order-noise votes across records: parent → totals.
	type orderVote struct {
		key    string
		count  int
		sample int
		// votes[parent][key] tracks which sort key each record supported
	}
	orderVotes := map[string]map[string]*orderVote{}

	sc := bufio.NewScanner(r)
	// Mismatch lines can carry two full response bodies; use the producer's
	// line-size ceiling instead of a 4MB default that legal output exceeds.
	sc.Buffer(make([]byte, 0, 64*1024), telemetry.MaxJSONLLineBytes)

	lineNo := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		lineNo++
		var rec Record
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			// Torn final line (crash/disk-full mid-write) is skipped with a
			// warning; interior corruption still fails closed.
			if telemetry.HasMoreNonEmpty(sc) {
				return nil, fmt.Errorf("line %d: %w", lineNo, err)
			}
			fmt.Fprintf(os.Stderr, "warning: skipping unparseable final JSONL line %d (torn write?)\n", lineNo)
			continue
		}
		res.Records++

		// Per-record array maps: never merge indices across records (avoids
		// false multiset permutations from independent value diffs).
		recPrim := map[string]*sideVals{}
		recShadow := map[string]*sideVals{}

		for _, m := range rec.Mismatches {
			res.Mismatches++
			st, ok := byPath[m.Path]
			if !ok {
				// Cardinality cap: dynamic object keys (UUIDs, tenant slugs)
				// must not grow this map without bound on a large corpus.
				if len(byPath) >= maxUniquePaths {
					continue
				}
				st = &PathStats{Path: m.Path}
				byPath[m.Path] = st
			}
			classifyInto(st, m)

			if m.Kind == "value_diff" {
				accumulateArray(recPrim, recShadow, m)
			}
		}

		// Score order noise within this record only, then aggregate votes.
		for parent, prim := range recPrim {
			sh := recShadow[parent]
			key, count, sample := detectSortKey(prim.byIndex, sh.byIndex)
			if key == "" || sample < 2 {
				continue
			}
			if orderVotes[parent] == nil {
				orderVotes[parent] = map[string]*orderVote{}
			}
			v := orderVotes[parent][key]
			if v == nil {
				v = &orderVote{key: key}
				orderVotes[parent][key] = v
			}
			v.count += count
			v.sample += sample
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	// Promote ignore_paths candidates.
	for _, st := range byPath {
		// Require minCount *classified* observations: null pairs count toward
		// Total (they are real evidence) but not toward the ratio, so they
		// must not let a rule promote on a handful of classified samples.
		classified := st.Timestamps + st.UUIDs + st.Other
		if classified < minCount {
			continue
		}
		ratioTS := float64(st.Timestamps) / float64(classified)
		ratioUUID := float64(st.UUIDs) / float64(classified)
		// Prefer the dominant kind; only ignore when one noise kind dominates.
		if ratioTS >= minRatio && st.Timestamps >= st.UUIDs {
			cp := *st
			cp.Path = generalizeIndexPath(cp.Path)
			res.IgnorePaths = append(res.IgnorePaths, cp)
		} else if ratioUUID >= minRatio {
			cp := *st
			cp.Path = generalizeIndexPath(cp.Path)
			res.IgnorePaths = append(res.IgnorePaths, cp)
		}
	}
	sort.Slice(res.IgnorePaths, func(i, j int) bool {
		return res.IgnorePaths[i].Path < res.IgnorePaths[j].Path
	})

	// Promote sort_by candidates: pick the best-supported key per parent.
	for parent, keys := range orderVotes {
		keyNames := make([]string, 0, len(keys))
		for k := range keys {
			keyNames = append(keyNames, k)
		}
		sort.Strings(keyNames) // deterministic tie-break
		var best *orderVote
		for _, k := range keyNames {
			v := keys[k]
			if best == nil || v.count > best.count || (v.count == best.count && v.sample > best.sample) {
				best = v
			}
		}
		if best == nil || best.sample < 2 {
			continue
		}
		res.SortBy = append(res.SortBy, SortCandidate{
			ArrayPath: generalizeIndexPath(parent),
			Key:       best.key,
			Count:     best.count,
			Sample:    best.sample,
		})
	}
	sort.Slice(res.SortBy, func(i, j int) bool {
		return res.SortBy[i].ArrayPath < res.SortBy[j].ArrayPath
	})
	return res, nil
}

// AnalyzeFile opens path and runs Analyze.
func AnalyzeFile(path string, minRatio float64, minCount int) (*Result, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Analyze(f, minRatio, minCount)
}

func classifyInto(st *PathStats, m Mismatch) {
	// Only leaf value noise matters for ignore_paths.
	if m.Kind != "value_diff" {
		return
	}
	st.Total++
	seenClassified := false
	if isTimestamp(m.PrimaryVal) || isTimestamp(m.ShadowVal) {
		st.Timestamps++
		seenClassified = true
	}
	if isUUID(m.PrimaryVal) || isUUID(m.ShadowVal) {
		st.UUIDs++
		seenClassified = true
	}
	if !seenClassified {
		if m.PrimaryVal == nil && m.ShadowVal == nil {
			st.NullPairs++
		} else {
			st.Other++
		}
	}
}

// accumulateArray records order-noise samples for array parent paths.
// Handles both element-level paths (parent[i]) and object leaves (parent[i].field).
func accumulateArray(arrayPrim, arrayShadow map[string]*sideVals, m Mismatch) {
	// Leaf under array element: parent[i].field
	if am := arrayLeafRe.FindStringSubmatch(m.Path); am != nil {
		parent := am[1]
		idx := atoi(am[2])
		field := strings.TrimPrefix(am[3], ".")
		// Only top-level field of the element (skip deeper .a.b for object key).
		if dot := strings.IndexByte(field, '.'); dot >= 0 {
			field = field[:dot]
		}
		ensureSide(arrayPrim, parent)
		ensureSide(arrayShadow, parent)
		setField(arrayPrim[parent], idx, field, m.PrimaryVal)
		setField(arrayShadow[parent], idx, field, m.ShadowVal)
		return
	}
	// Element-level leaf: parent[i]
	if pm := arrayIndexRe.FindStringSubmatch(m.Path); pm != nil {
		parent := pm[1]
		idx := atoi(strings.TrimSuffix(strings.TrimPrefix(m.Path, parent+"["), "]"))
		ensureSide(arrayPrim, parent)
		ensureSide(arrayShadow, parent)
		arrayPrim[parent].byIndex[idx] = m.PrimaryVal
		arrayShadow[parent].byIndex[idx] = m.ShadowVal
	}
}

func ensureSide(m map[string]*sideVals, parent string) {
	if _, ok := m[parent]; !ok {
		m[parent] = &sideVals{byIndex: map[int]any{}}
	}
}

func setField(sv *sideVals, idx int, field string, val any) {
	obj, ok := sv.byIndex[idx].(map[string]any)
	if !ok {
		obj = map[string]any{}
	}
	obj[field] = val
	sv.byIndex[idx] = obj
}

func atoi(s string) int {
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return n
		}
		n = n*10 + int(c-'0')
	}
	return n
}

func isTimestamp(v any) bool {
	s, ok := v.(string)
	if !ok || s == "" {
		return false
	}
	for _, layout := range tsLayouts {
		if _, err := time.Parse(layout, s); err == nil {
			return true
		}
	}
	return false
}

func isUUID(v any) bool {
	s, ok := v.(string)
	if !ok {
		return false
	}
	return uuidRe.MatchString(s)
}

// detectSortKey finds a sort key when sampled array elements are the same
// multiset in a different order. Returns key, supporting count, sample size.
func detectSortKey(prim, shadow map[int]any) (string, int, int) {
	if len(prim) == 0 || len(prim) != len(shadow) {
		return "", 0, 0
	}
	idxs := make([]int, 0, len(prim))
	for i := range prim {
		idxs = append(idxs, i)
	}
	sort.Ints(idxs)

	pList := make([]any, 0, len(idxs))
	sList := make([]any, 0, len(idxs))
	for _, i := range idxs {
		pList = append(pList, prim[i])
		sList = append(sList, shadow[i])
	}

	// Order-only noise: same elements (as canonical JSON), different sequence.
	if !sameMultiset(pList, sList) {
		return "", 0, len(idxs)
	}
	if sameSequence(pList, sList) {
		return "", 0, len(idxs)
	}

	obj, ok := pList[0].(map[string]any)
	if !ok {
		return "", 0, len(idxs)
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	// Prefer string-valued keys (sku/id/code) over numeric when both work.
	sort.SliceStable(keys, func(i, j int) bool {
		si, sj := isStringVal(obj[keys[i]]), isStringVal(obj[keys[j]])
		if si != sj {
			return si
		}
		return keys[i] < keys[j]
	})

	for _, key := range keys {
		if sortMakesEqual(pList, sList, key) {
			return key, len(idxs), len(idxs)
		}
	}
	return "", 0, len(idxs)
}

func isStringVal(v any) bool {
	_, ok := v.(string)
	return ok
}

func sameMultiset(a, b []any) bool {
	if len(a) != len(b) {
		return false
	}
	ca := canonicalAll(a)
	cb := canonicalAll(b)
	sort.Strings(ca)
	sort.Strings(cb)
	for i := range ca {
		if ca[i] != cb[i] {
			return false
		}
	}
	return true
}

func sameSequence(a, b []any) bool {
	if len(a) != len(b) {
		return false
	}
	ca := canonicalAll(a)
	cb := canonicalAll(b)
	for i := range ca {
		if ca[i] != cb[i] {
			return false
		}
	}
	return true
}

func sortMakesEqual(a, b []any, key string) bool {
	as := append([]any(nil), a...)
	bs := append([]any(nil), b...)
	sortBykey(as, key)
	sortBykey(bs, key)
	return sameSequence(as, bs)
}

func sortBykey(arr []any, key string) {
	sort.SliceStable(arr, func(i, j int) bool {
		return lessByKey(arr[i], arr[j], key)
	})
}

func lessByKey(x, y any, key string) bool {
	xm, okx := x.(map[string]any)
	ym, oky := y.(map[string]any)
	if !okx || !oky {
		return false
	}
	return lessScalar(xm[key], ym[key])
}

func lessScalar(a, b any) bool {
	af, aok := toFloat(a)
	bf, bok := toFloat(b)
	if aok && bok {
		return af < bf
	}
	return canon(a) < canon(b)
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case string:
		return 0, false
	default:
		return 0, false
	}
}

func canonicalAll(vals []any) []string {
	out := make([]string, len(vals))
	for i, v := range vals {
		out[i] = canon(v)
	}
	return out
}

func canon(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}

// YAML renders a paste-ready normalizer block for shadow.yaml.
func (r *Result) YAML() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Suggested normalizer rules (analyzed %d mismatches in %d records):\n", r.Mismatches, r.Records)
	b.WriteString("diff:\n")
	if len(r.IgnorePaths) == 0 && len(r.SortBy) == 0 {
		b.WriteString("  # no recurring timestamp/uuid/order noise detected\n")
		return b.String()
	}
	if len(r.IgnorePaths) > 0 {
		b.WriteString("  ignore_paths:\n")
		for _, st := range r.IgnorePaths {
			classified := st.Timestamps + st.UUIDs + st.Other
			pct := 0
			if classified > 0 {
				noise := st.Timestamps
				if st.UUIDs > noise {
					noise = st.UUIDs
				}
				pct = int(float64(noise) / float64(classified) * 100)
			}
			kind := "value"
			if st.Timestamps >= st.UUIDs && st.Timestamps > 0 {
				kind = "RFC3339 timestamp"
			} else if st.UUIDs > 0 {
				kind = "UUID"
			}
			fmt.Fprintf(&b, "    - %q # %d%% %s variance (%d/%d)\n", st.Path, pct, kind, max(st.Timestamps, st.UUIDs), classified)
		}
	}
	if len(r.SortBy) > 0 {
		b.WriteString("  sort_by:\n")
		for _, sc := range r.SortBy {
			pct := 0
			if sc.Sample > 0 {
				pct = int(float64(sc.Count) / float64(sc.Sample) * 100)
			}
			fmt.Fprintf(&b, "    %q: %q # %d%% identical elements in different order (%d/%d)\n",
				sc.ArrayPath, sc.Key, pct, sc.Count, sc.Sample)
		}
	}
	return b.String()
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

var idxSegmentRe = regexp.MustCompile(`\[\d+\]`)

// generalizeIndexPath rewrites concrete indices to [*] so rules cover all elements.
func generalizeIndexPath(p string) string {
	return idxSegmentRe.ReplaceAllString(p, "[*]")
}
