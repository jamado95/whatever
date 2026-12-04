package feature

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/frame"
)

/*
Feature is a feature as its factory configured it: what the engine needs to place it, and how to bind
it at a coordinate.
*/
type Feature struct {
	ID       string   // variant ID: the base ID and its parameters; never contains '-'
	Lookback int      // bars of its inputs it reads: candles, or its dependencies' results
	Pair     bool     // runs on a pair of streams, unordered; otherwise on one stream
	Deps     []string // feature types read, each once, in composition order; none reads candles
	Bind     any      // a Bind[T], T its value type: what the feature engine switches on
}

// Validate checks what the contract requires of any variant: an ID, without '-', and Deps naming
// each type once.
func (f Feature) Validate() error {
	if f.ID == "" {
		return errors.New("feature: empty ID")
	}
	if strings.Contains(f.ID, "-") {
		return fmt.Errorf("feature: ID %q contains '-'", f.ID)
	}
	for i, d := range f.Deps {
		if d == "" {
			return fmt.Errorf("feature: %s: empty dependency type", f.ID)
		}
		if slices.Contains(f.Deps[:i], d) {
			return fmt.Errorf("feature: %s: dependency type %q listed twice", f.ID, d)
		}
	}

	return nil
}

// Spec is one configured variant: what the composition root builds from a feature entry.
type Spec struct {
	Type     string  // the entry's type: the base ID other types' Deps name
	Universe string  // the entry's universe; "" runs a single-stream feature on every stream
	Feature  Feature // the variant reg.FeatureTypes built from the entry's options
}

/*
Bind places a feature at one coordinate: it takes its inputs from b, allocates its scratch and returns
its node, which returns the value at the frame its inputs are pinned at, or false when it cannot
compute. Bind never reads an input: a failed one has no view.
*/
type Bind[T any] = func(b *Binder) func() (T, bool)

/*
Binder is a node's coordinate at Bind, with its candles and dependencies there. It keeps its first
error: the engine reads Err after Bind and discards the node.
*/
type Binder struct {
	at      [2]int // a stream, or a pair; the second is -1 on a stream
	candles *frame.View[proto.Candle]
	history [][]proto.Candle // one candle copy per stream, refilled by the engine
	deps    map[string]any   // by dependency type: the *Cell[T] its results are read through
	err     error
}

/*
NewBinder places a feature at at. candles and each dependency's view are re-pinned by the engine each
frame; history holds one candle copy per stream, refilled by the engine at each frame its stream
updates; deps maps a dependency type to a *Cell[T] of its value type.
*/
func NewBinder(
	at [2]int,
	candles *frame.View[proto.Candle],
	history [][]proto.Candle,
	deps map[string]any,
) *Binder {
	return &Binder{at: at, candles: candles, history: history, deps: deps}
}

// Err returns the first error of the inputs taken from b.
func (b *Binder) Err() error { return b.err }

func (b *Binder) fail(err error) {
	if b.err == nil {
		b.err = err
	}
}

/*
Cell is a dependency's results as its dependents bind to them: its view, re-pinned each frame, and its
copies by stream, nil without any. The engine refills a stream's copy whenever the dependency fires
with a value there, and a dependent runs only then, so a copy holds the frame's read.
*/
type Cell[T any] struct {
	View   *frame.View[T]
	Copies []Copy[T]
}

// Copy is a dependency's newest results at one stream, as frame.Ring.Data returned them at its depth,
// cap(Vals): its values, newest first, and the bars walked. The engine allocates and refills it.
type Copy[T any] struct {
	Vals   []T
	Walked int
}

// Input is one ring at a node's coordinate, read at the frame the engine pinned.
type Input[T any] struct {
	v    *frame.View[T]
	i    int
	last *[]T     // the engine's copy of a candle input; nil on a dependency's
	cp   *Copy[T] // the engine's copy of a dependency input; nil without one
}

// Latest returns the value at the ring's latest update at or before the frame, its state and its
// age in columns since its last Fresh value: the zero value, Gap and -1 when there is none.
func (in Input[T]) Latest() (T, frame.State, int) { return in.v.Latest(in.i) }

/*
Data returns up to n Fresh values, newest first, one bar per step back from the ring's latest update at
or before the frame, with the bars walked (frame.Ring.Data). For n up to the depth of the engine's copy
of a dependency input, when no bar of the copy was skipped, they are the copy's: valid during the
node's call, never written, never passed back as dst. Otherwise they are appended to dst[:0].
*/
func (in Input[T]) Data(n int, dst []T) ([]T, int) {
	if c := in.cp; c != nil && n <= cap(c.Vals) && c.Walked == len(c.Vals) {
		k := min(max(n, 0), len(c.Vals))
		return c.Vals[:k], k
	}
	return in.v.Data(in.i, n, dst)
}

/*
Last returns up to n Fresh values, newest first: the first n of the engine's copy of a candle input,
filled at the frame. It is valid during the node's call and never written. A dependency input has no
copy: nil.
*/
func (in Input[T]) Last(n int) []T {
	if in.last == nil || n <= 0 {
		return nil
	}
	l := *in.last
	return l[:min(n, len(l))]
}

// Candles returns a single-stream node's candles.
func Candles(b *Binder) Input[proto.Candle] {
	if b.at[1] >= 0 {
		b.fail(errors.New("feature: Candles on a pair node"))
	}
	return b.candleInput(b.at[0])
}

// PairCandles returns a pair node's candles: its first stream's, then its second's.
func PairCandles(b *Binder) (Input[proto.Candle], Input[proto.Candle]) {
	if b.at[1] < 0 {
		b.fail(errors.New("feature: PairCandles on a single-stream node"))
	}
	return b.candleInput(b.at[0]), b.candleInput(b.at[1])
}

// candleInput returns stream s's candles, with its copy when b's history holds one.
func (b *Binder) candleInput(s int) Input[proto.Candle] {
	in := Input[proto.Candle]{v: b.candles, i: s}
	if s >= 0 && s < len(b.history) {
		in.last = &b.history[s]
	}
	return in
}

// Dep returns a single-stream node's results of its dependency of type typ, read as T.
func Dep[T any](b *Binder, typ string) Input[T] {
	if b.at[1] >= 0 {
		b.fail(fmt.Errorf("feature: Dep %q on a pair node", typ))
	}
	return dep[T](b, typ).input(b.at[0])
}

// PairDep returns a pair node's results of its dependency of type typ, read as T: its first
// stream's, then its second's.
func PairDep[T any](b *Binder, typ string) (Input[T], Input[T]) {
	if b.at[1] < 0 {
		b.fail(fmt.Errorf("feature: PairDep %q on a single-stream node", typ))
	}
	c := dep[T](b, typ)
	return c.input(b.at[0]), c.input(b.at[1])
}

// dep returns the cell of b's dependency of type typ, or nil when it has none of value type T.
func dep[T any](b *Binder, typ string) *Cell[T] {
	d, ok := b.deps[typ]
	if !ok {
		b.fail(fmt.Errorf("feature: no dependency of type %q", typ))
		return nil
	}
	c, ok := d.(*Cell[T])
	if !ok {
		var zero T
		b.fail(fmt.Errorf("feature: dependency %q is not %T", typ, zero))
	}
	return c
}

// input returns stream s's results, with its copy when c holds copies; empty on a nil c, which only
// a failed Binder returns.
func (c *Cell[T]) input(s int) Input[T] {
	if c == nil {
		return Input[T]{i: s}
	}
	in := Input[T]{v: c.View, i: s}
	if s >= 0 && s < len(c.Copies) {
		in.cp = &c.Copies[s]
	}
	return in
}
