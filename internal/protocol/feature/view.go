package feature

import (
	"fmt"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/frame"
)

// Results is the feature engine's results, indexed once by the engine and shared, never written, by
// every FeaturesView.
type Results struct {
	Streams map[string]any // by single-stream composed ID: its *frame.Buffer[T], entry i stream i
	Pairs   map[string]any // by pair composed ID: its *frame.Buffer[T], entry i pair i of Table
	Table   map[[2]int]int // the pair table: (a, b), a < b → entry
	IDs     []string       // Streams' keys, sorted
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
func (v FeaturesView) Pair(a, b int) (int, bool) {
	if a > b {
		a, b = b, a
	}
	i, ok := v.results.Table[[2]int{a, b}]
	return i, ok
}

// StreamResults returns the single-stream composed IDs, sorted: shared, never written.
func (v FeaturesView) StreamResults() []string { return v.results.IDs }

// anyReader is a *frame.Buffer[T] of any T.
type anyReader interface {
	LatestAny(i int, col int64) (any, frame.State, int)
}

// LatestAny returns stream result id's Latest at stream i with the value as any, or false when id is
// not a stream result. For readers that do not know the value type; boxing may allocate.
func (v FeaturesView) LatestAny(id string, i int) (any, frame.State, int, bool) {
	r, ok := v.results.Streams[id].(anyReader)
	if !ok {
		return nil, frame.Gap, -1, false
	}
	x, s, age := r.LatestAny(i, v.Col())
	return x, s, age, true
}
