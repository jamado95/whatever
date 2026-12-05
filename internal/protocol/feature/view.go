package feature

import (
	"cmp"
	"fmt"
	"slices"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/frame"
)

// Results is the feature engine's results, indexed once by the engine and shared, never written, by
// every FeaturesView.
type Results struct {
	Streams map[string]any // by single-stream composed ID: its *frame.Buffer[T], entry i stream i
	Pairs   map[string]any // by pair composed ID: its *frame.Buffer[T], ring i pair i of Table
	IDs     []string       // Streams' keys, sorted
	PairIDs []string       // Pairs' keys, sorted
	Table   PairTable      // the pair table
}

// Pair is one of a stream's pairs: its other end, and its ring in pair results.
type Pair struct {
	Stream    int // the other end's index in the stream table
	RingEntry int // the pair's ring in every pair result's buffer
}

// PairTable holds each stream's pairs, other ends ascending, every pair listed at both ends. Pairs are
// numbered in (a, b) order, a < b.
type PairTable [][]Pair

// RingEntry returns the pair (a, b)'s ring entry, in either order.
func (t PairTable) RingEntry(a, b int) (int, bool) {
	ps := t[a]
	i, ok := slices.BinarySearchFunc(ps, b, func(x Pair, b int) int { return cmp.Compare(x.Stream, b) })
	if !ok {
		return 0, false
	}
	return ps[i].RingEntry, true
}

// Len returns the number of pairs.
func (t PairTable) Len() int {
	n := 0
	for _, ps := range t {
		n += len(ps)
	}
	return n / 2
}

// FeaturesView is the feature layer at one frame: the data view, and every result pinned at its
// column. Valid until the next frame is stepped.
type FeaturesView struct {
	frame.View[proto.Candle]
	results *Results
}

// NewFeaturesView returns the feature layer at v's frame, its results r.
func NewFeaturesView(v frame.View[proto.Candle], r *Results) FeaturesView {
	return FeaturesView{View: v, results: r}
}

// ViewOf returns single-stream composed ID id's results at v's frame: entry i is stream i. An ID that
// is not a stream result, or a value type other than T, is an error.
func ViewOf[T any](v FeaturesView, id string) (frame.View[T], error) {
	return viewOf[T](v, v.results.Streams, "stream", id)
}

// PairViewOf returns pair composed ID id's results at v's frame: entry i is pair i of the pair table
// (Pair). An ID that is not a pair result, or a value type other than T, is an error.
func PairViewOf[T any](v FeaturesView, id string) (frame.View[T], error) {
	return viewOf[T](v, v.results.Pairs, "pair", id)
}

// viewOf pins the result id of results, which holds the kind's, at v's frame.
func viewOf[T any](v FeaturesView, results map[string]any, kind, id string) (frame.View[T], error) {
	r, ok := results[id]
	if !ok {
		return frame.View[T]{}, fmt.Errorf("feature: unknown %s result %q", kind, id)
	}
	buf, ok := r.(*frame.Buffer[T])
	if !ok {
		var zero T
		return frame.View[T]{}, fmt.Errorf("feature: result %q is not %T", id, zero)
	}
	return frame.Pin(v.View, buf), nil
}

// Pair returns the pair (a, b)'s entry in pair results, in either order.
func (v FeaturesView) Pair(a, b int) (int, bool) { return v.results.Table.RingEntry(a, b) }

// StreamResults returns the single-stream composed IDs, sorted: shared, never written.
func (v FeaturesView) StreamResults() []string { return v.results.IDs }

// anyReader is a *frame.Buffer[T] of any T.
type anyReader interface {
	LatestAny(i int, col int64) (any, frame.State, int)
}

// LatestAny returns stream result id's Latest at stream i with the value as any, or false when id is
// not a stream result. For readers that do not know the value type; boxing may allocate.
func (v FeaturesView) LatestAny(id string, i int) (any, frame.State, int, bool) {
	return latestAny(v.results.Streams, id, i, v.Col())
}

// PairResults returns the pair composed IDs, sorted: shared, never written.
func (v FeaturesView) PairResults() []string { return v.results.PairIDs }

// PairsOf returns stream s's pairs, other ends ascending: shared, never written.
func (v FeaturesView) PairsOf(s int) []Pair { return v.results.Table[s] }

// PairLatestAny returns pair result id's Latest at pair entry i with the value as any, or false when
// id is not a pair result. For readers that do not know the value type; boxing may allocate.
func (v FeaturesView) PairLatestAny(id string, i int) (any, frame.State, int, bool) {
	return latestAny(v.results.Pairs, id, i, v.Col())
}

// latestAny reads result id of results, which holds one kind's, at entry i and col.
func latestAny(results map[string]any, id string, i int, col int64) (any, frame.State, int, bool) {
	r, ok := results[id].(anyReader)
	if !ok {
		return nil, frame.Gap, -1, false
	}
	x, s, age := r.LatestAny(i, col)
	return x, s, age, true
}
