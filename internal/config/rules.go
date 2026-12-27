package config

import (
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"

	proto "whatever/internal/protocol"
)

// Rule selects streams by filters, and pairs them by at most one of References or Pairs.
type Rule struct {
	Symbol     []string           `json:"symbol"` // globs
	Timeframe  []proto.Timeframe  `json:"timeframe"`
	Data       []string           `json:"data"` // globs over data entry names
	Kind       []proto.StreamKind `json:"kind"`
	References []string           `json:"references"` // stream IDs
	Pairs      *Pairs             `json:"pairs"`
}

// check returns r's shape errors, each prefixed at. Names and patterns matching nothing are left to
// Select, which has the stream table.
func (r Rule) check(at string) []error {
	var errs []error
	if r.References != nil && r.Pairs != nil {
		errs = append(errs, fmt.Errorf("%s: references and pairs are exclusive", at))
	}

	errs = append(errs, checkGiven(at+".symbol", r.Symbol)...)
	errs = append(errs, checkGiven(at+".timeframe", r.Timeframe)...)
	errs = append(errs, checkGiven(at+".data", r.Data)...)
	errs = append(errs, checkGiven(at+".kind", r.Kind)...)
	errs = append(errs, checkGiven(at+".references", r.References)...)
	errs = append(errs, checkGlobs(at+".symbol", r.Symbol)...)
	errs = append(errs, checkGlobs(at+".data", r.Data)...)

	if !r.Pairs.explicit() {
		return errs
	}
	if len(r.Pairs.List) == 0 {
		errs = append(errs, fmt.Errorf("%s.pairs: at least one pair is required", at))
	}
	if r.Symbol != nil || r.Timeframe != nil || r.Data != nil || r.Kind != nil {
		errs = append(errs, fmt.Errorf("%s: explicit pairs take no filter", at))
	}
	for i, p := range r.Pairs.List {
		pat := fmt.Sprintf("%s.pairs[%d]", at, i)
		if len(p) != 2 {
			errs = append(errs, fmt.Errorf("%s: a pair names two streams, got %d", pat, len(p)))
			continue
		}
		errs = append(errs, checkList(pat, p)...)
	}
	return errs
}

// matches reports whether stream i passes every filter r sets.
func (r Rule) matches(st *proto.Streams, i int) bool {
	s := st.All[i]
	return globAny(r.Symbol, s.Symbol) &&
		(len(r.Timeframe) == 0 || slices.Contains(r.Timeframe, s.Timeframe)) &&
		globAny(r.Data, st.Provider(i)) &&
		(len(r.Kind) == 0 || slices.Contains(r.Kind, s.Kind))
}

// Pairs is "*", every pair of the rule's streams, or a list of explicit pairs.
type Pairs struct {
	All  bool
	List [][]string // two names each; checked, since a [2]string would drop extras silently
}

// UnmarshalJSON decodes "*" or [[a, b], …]; any other string is an error.
func (p *Pairs) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		if s != "*" {
			return fmt.Errorf("pairs must be \"*\" or a list of pairs, got %q", s)
		}

		*p = Pairs{All: true}

		return nil
	}

	var list [][]string
	if err := json.Unmarshal(b, &list); err != nil {
		return fmt.Errorf("pairs must be \"*\" or a list of pairs: %w", err)
	}

	*p = Pairs{List: list}

	return nil
}

// explicit reports whether p lists its pairs rather than pairing a rule's streams.
func (p *Pairs) explicit() bool { return p != nil && !p.All }

/*
decodeRules decodes each of f's rules strictly into f.Rules and checks it, returning every rule's errors,
each prefixed at and the rule's index. Absent or null is no rules; a disabled entry's are not read.
*/
func (f *FeatureConfig) decodeRules(at string) []error {
	if f.Disabled || f.RawRules == nil {
		return nil
	}
	if len(f.RawRules) == 0 {
		return []error{fmt.Errorf("%s.rules: at least one rule is required", at)}
	}

	var errs []error
	f.Rules = make([]Rule, len(f.RawRules))
	for i, raw := range f.RawRules {
		rat := fmt.Sprintf("%s.rules[%d]", at, i)
		if err := decodeStrict(raw, &f.Rules[i]); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", rat, err))
			continue
		}
		errs = append(errs, f.Rules[i].check(rat)...)
	}
	return errs
}

/*
Select evaluates f's rules over st: the streams they select and the pairs they make, a < b, both
ascending, each once. Without rules, every stream and no pair. The rules must have passed Load.

Each rule's streams S are those passing its filters: a references rule pairs each reference with S, "*"
pairs S, and explicit pairs are taken as written. The streams are S and every named stream; a stream is
never paired with itself. A name that is no stream's ID, a pattern matching no stream and filters
matching none together are errors, prefixed at and the rule's index; with any, nothing is selected.
*/
func (f FeatureConfig) Select(at string, st *proto.Streams) (streams []int, pairs [][2]int, errs []error) {
	if len(f.Rules) == 0 {
		streams = make([]int, len(st.All))
		for i := range streams {
			streams[i] = i
		}
		return streams, nil, nil
	}

	symbols, entries := make([]string, len(st.All)), make([]string, len(st.All))
	for i, s := range st.All {
		symbols[i], entries[i] = s.Symbol, st.Provider(i)
	}

	selected := make(map[int]bool)
	paired := make(map[[2]int]bool)
	// lookup selects the stream named id, recording an error for a name no stream has
	lookup := func(at, id string) (int, bool) {
		i, ok := st.Index(id)
		if !ok {
			errs = append(errs, fmt.Errorf("%s: no stream has ID %q", at, id))
			return 0, false
		}
		selected[i] = true
		return i, true
	}
	pair := func(a, b int) {
		if a != b {
			paired[[2]int{min(a, b), max(a, b)}] = true
		}
	}

	for ri, r := range f.Rules {
		rat := fmt.Sprintf("%s.rules[%d]", at, ri)

		// explicit pairs take no filter, so select nothing beyond their names
		if r.Pairs.explicit() {
			for pi, p := range r.Pairs.List {
				a, okA := lookup(fmt.Sprintf("%s.pairs[%d][0]", rat, pi), p[0])
				b, okB := lookup(fmt.Sprintf("%s.pairs[%d][1]", rat, pi), p[1])
				if okA && okB {
					pair(a, b)
				}
			}
			continue
		}

		var s []int
		for i := range st.All {
			if r.matches(st, i) {
				s = append(s, i)
				selected[i] = true
			}
		}
		unmatched := append(unmatchedGlobs(rat+".symbol", r.Symbol, symbols),
			unmatchedGlobs(rat+".data", r.Data, entries)...)
		errs = append(errs, unmatched...)
		if len(s) == 0 && len(unmatched) == 0 {
			errs = append(errs, fmt.Errorf("%s: matches no stream", rat))
		}

		if r.Pairs != nil {
			for x, a := range s {
				for _, b := range s[x+1:] {
					pair(a, b)
				}
			}
		}
		for ki, id := range r.References {
			if ref, ok := lookup(fmt.Sprintf("%s.references[%d]", rat, ki), id); ok {
				for _, b := range s {
					pair(ref, b)
				}
			}
		}
	}
	if len(errs) > 0 {
		return nil, nil, errs
	}

	return slices.Sorted(maps.Keys(selected)),
		slices.SortedFunc(maps.Keys(paired), func(a, b [2]int) int { return slices.Compare(a[:], b[:]) }), nil
}

// checkGiven is checkList for a list that may be absent, which then does not constrain.
func checkGiven[T ~string](at string, l []T) []error {
	if l == nil {
		return nil
	}
	return checkList(at, l)
}

// unmatchedGlobs returns an error for each of globs matching none of names, prefixed at and its index.
func unmatchedGlobs(at string, globs, names []string) []error {
	var errs []error
	for i, g := range globs {
		if !slices.ContainsFunc(names, func(name string) bool { return globAny(globs[i:i+1], name) }) {
			errs = append(errs, fmt.Errorf("%s[%d]: %q matches no stream", at, i, g))
		}
	}
	return errs
}

// globAny reports whether name matches any of globs; no globs do not constrain.
func globAny(globs []string, name string) bool {
	if len(globs) == 0 {
		return true
	}

	for _, g := range globs {
		if ok, _ := path.Match(g, name); ok {
			return true
		}
	}

	return false
}
