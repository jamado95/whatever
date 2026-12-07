package features

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
)

// instance is a feature at one coordinate: its composed ID, and the composed ID feeding each of its
// dependencies there — on each end, for a pair.
type instance struct {
	feature  feature.Feature
	id       string
	typ      string            // its spec's type
	universe string            // its spec's universe; "" for every stream
	at       [2]int            // a stream, or a pair a < b; the second is -1 on a stream
	deps     map[string]string // dependency type → composed ID
}

// node is a bound instance: its column's ring at its coordinate, due every period columns, and the
// nodes of its dependencies there: at its stream, or at each end of its pair.
type node struct {
	c      column
	ring   int
	at     [2]int
	period int64
	deps   []int // indices in Graph.nodes
}

/*
Graph is a validated feature graph: one column per composed ID with every node bound, and no ring or
copy allocated. The engine's factory builds it, so --validate-only covers it. It runs once: its nodes
hold the addresses of its views, candle copies and dependency copies.
*/
type Graph struct {
	columns   map[string]column        // by composed ID
	all       []column                 // pinned each frame
	nodes     []node                   // every bound instance, in newGraph's order
	instances []instance               // the bound instances, as nodes; what Describe reads
	pairs     feature.PairTable        // the pair table
	candles   frame.View[proto.Candle] // the candles nodes read, re-pinned each frame
	history   [][]proto.Candle         // one candle copy per stream, read through Input.Last; nil until New
	depth     []int                    // each stream's copy depth; 0 where nothing reads its candles
	lookback  int                      // bars every ring holds: the longest Lookback, at least 1
}

// Lookback is the longest Lookback across the graph's instances, at least 1: the bars every result
// ring holds, and the lookback the data layer keeps.
func (g *Graph) Lookback() int { return g.lookback }

/*
newGraph builds the pair table from the pair instances, sizes one column per composed ID, each
stream's candle copy and each dependency's copies, and binds every instance. Rings hold L bars, L the
longest Lookback, at least 1: a stream's at its Period and Window, a pair's at max(Pa, Pb) with its
coarser end's bar. Every problem is reported, joined.
*/
func newGraph(streams *proto.Streams, instances []instance) (*Graph, error) {
	fit, errs := check(streams, instances)

	g := &Graph{
		columns:  make(map[string]column),
		pairs:    pairTable(len(streams.All), fit),
		history:  make([][]proto.Candle, len(streams.All)),
		depth:    depths(streams, fit),
		lookback: lookback(fit),
	}
	shapes, copies := g.shapes(streams, fit), copyDepths(streams, fit)
	for _, in := range fit {
		sh, ok := shapes[in.id]
		if !ok {
			continue // built, or reported
		}
		delete(shapes, in.id)

		c, err := newColumn(in.feature, sh, copies[in.id])
		if err != nil {
			errs = append(errs, err)
			continue
		}
		g.columns[in.id] = c
		g.all = append(g.all, c)
	}

	for _, in := range fit {
		c, ok := g.columns[in.id]
		if !ok {
			continue
		}
		deps, ok := g.cells(in)
		if !ok {
			continue // a dependency's column failed, already reported
		}
		b := feature.NewBinder(in.at, &g.candles, g.history, deps)
		if err := c.bind(b, g.ring(in.at)); err != nil {
			errs = append(errs, in.wrap(streams, err))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	g.nodes = g.link(streams, fit)
	g.instances = fit
	return g, nil
}

/*
Describe returns each composed ID of the graph, by ID: its spec's type and universe, its variant, pair
flag, lookback, value type and dependencies, and the streams or pairs it runs on, by stream ID, in
table order. st is the table the graph was built over.
*/
func (g *Graph) Describe(st *proto.Streams) map[string]proto.FeatureDescription {
	out := make(map[string]proto.FeatureDescription, len(g.columns))
	ats := make(map[string][][2]int, len(g.columns))
	for _, in := range g.instances {
		ats[in.id] = append(ats[in.id], in.at)
		if _, ok := out[in.id]; ok {
			continue
		}
		out[in.id] = proto.FeatureDescription{
			ID:       in.id,
			Type:     in.typ,
			Variant:  in.feature.ID,
			Universe: in.universe,
			Pair:     in.feature.Pair,
			Lookback: in.feature.Lookback,
			Value:    g.columns[in.id].value(),
			Deps:     maps.Clone(in.deps),
		}
	}

	for id, at := range ats {
		slices.SortFunc(at, func(a, b [2]int) int {
			return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
		})
		d := out[id]
		for _, a := range at {
			if a[1] < 0 {
				d.Streams = append(d.Streams, st.All[a[0]].Sub.ID())
			} else {
				d.Pairs = append(d.Pairs, [2]string{st.All[a[0]].Sub.ID(), st.All[a[1]].Sub.ID()})
			}
		}
		out[id] = d
	}
	return out
}

// link returns one node per instance, each with its dependencies' nodes at its stream, or at each end
// of its pair, in sorted dependency type order. check has found every dependency there.
func (g *Graph) link(st *proto.Streams, instances []instance) []node {
	type placed struct {
		id string
		at [2]int
	}
	index := make(map[placed]int, len(instances))
	for i, in := range instances {
		index[placed{in.id, in.at}] = i
	}

	nodes := make([]node, len(instances))
	for i, in := range instances {
		n := node{c: g.columns[in.id], ring: g.ring(in.at), at: in.at, period: ringShape(st, in.at, 1).Period}
		for _, typ := range slices.Sorted(maps.Keys(in.deps)) {
			for _, end := range in.at {
				if end >= 0 {
					n.deps = append(n.deps, index[placed{in.deps[typ], [2]int{end, -1}}])
				}
			}
		}
		nodes[i] = n
	}
	return nodes
}

// wrap names the instance's composed ID and coordinate on err.
func (in instance) wrap(st *proto.Streams, err error) error {
	return fmt.Errorf("features: %s on %s: %w", in.id, coordinate(st, in.at), err)
}

// coordinate names a stream or a pair by stream ID, and an index outside the table as such.
func coordinate(st *proto.Streams, at [2]int) string {
	name := func(i int) string {
		if i < 0 || i >= len(st.All) {
			return fmt.Sprintf("stream %d", i)
		}
		return st.All[i].Sub.ID()
	}
	if at[1] < 0 {
		return name(at[0])
	}
	return name(at[0]) + ", " + name(at[1])
}

/*
check reports a coordinate outside the table or at odds with its feature's Pair, an ID twice on one
coordinate, two variants under one ID, and a dependency that does not run at the instance's stream, or
on both ends of its pair. It returns the instances that can be sized and bound, so the rest of the
graph is still checked.
*/
func check(st *proto.Streams, instances []instance) ([]instance, []error) {
	type placed struct {
		id string
		at [2]int
	}
	var errs []error
	variants := make(map[string]feature.Feature)
	running := make(map[placed]bool, len(instances))
	fit := make([]instance, 0, len(instances))
	for _, in := range instances {
		if err := placement(st, in); err != nil {
			errs = append(errs, in.wrap(st, err))
			continue
		}
		if running[placed{in.id, in.at}] {
			errs = append(errs, in.wrap(st, errors.New("runs twice on one coordinate")))
			continue
		}
		v, ok := variants[in.id]
		if ok && (v.ID != in.feature.ID || v.Pair != in.feature.Pair) {
			err := fmt.Errorf("variants %q and %q under one ID", v.ID, in.feature.ID)
			errs = append(errs, in.wrap(st, err))
			continue
		}
		variants[in.id] = in.feature
		running[placed{in.id, in.at}] = true
		fit = append(fit, in)
	}

	for _, in := range fit {
		ends := []int{in.at[0]}
		if in.at[1] >= 0 {
			ends = append(ends, in.at[1])
		}
		for _, typ := range slices.Sorted(maps.Keys(in.deps)) {
			for _, end := range ends {
				if !running[placed{in.deps[typ], [2]int{end, -1}}] {
					err := fmt.Errorf("dependency %q: %s does not run on %s",
						typ, in.deps[typ], coordinate(st, [2]int{end, -1}))
					errs = append(errs, in.wrap(st, err))
				}
			}
		}
	}
	return fit, errs
}

// placement checks an instance's coordinate against the stream table and its feature's Pair.
func placement(st *proto.Streams, in instance) error {
	a, b := in.at[0], in.at[1]
	if b < 0 {
		if a < 0 || a >= len(st.All) {
			return errors.New("no such stream")
		}
		if in.feature.Pair {
			return errors.New("a pair feature on one stream")
		}
		return nil
	}
	if a < 0 || a >= b || b >= len(st.All) {
		return errors.New("a pair's ends must be two streams of the table, lower first")
	}
	if !in.feature.Pair {
		return errors.New("a single-stream feature on a pair")
	}
	return nil
}

// pairTable numbers every pair a pair instance runs on, sorted, and lists each at both its ends, so
// each stream's pairs come out ascending.
func pairTable(streams int, instances []instance) feature.PairTable {
	set := make(map[[2]int]bool)
	for _, in := range instances {
		if in.at[1] >= 0 {
			set[in.at] = true
		}
	}
	sorted := slices.SortedFunc(maps.Keys(set), func(a, b [2]int) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	})

	pairs := make(feature.PairTable, streams)
	for i, p := range sorted {
		pairs[p[0]] = append(pairs[p[0]], feature.Pair{Stream: p[1], RingEntry: i})
		pairs[p[1]] = append(pairs[p[1]], feature.Pair{Stream: p[0], RingEntry: i})
	}
	return pairs
}

// shapes sizes every composed ID's rings: one per stream of the table, or per pair of the pair table,
// empty where the ID does not run.
func (g *Graph) shapes(st *proto.Streams, instances []instance) map[string][]frame.Shape {
	shapes := make(map[string][]frame.Shape)
	for _, in := range instances {
		sh, ok := shapes[in.id]
		if !ok {
			n := len(st.All)
			if in.feature.Pair {
				n = g.pairs.Len()
			}
			sh = make([]frame.Shape, n)
			shapes[in.id] = sh
		}
		sh[g.ring(in.at)] = ringShape(st, in.at, int64(g.lookback))
	}
	return shapes
}

// lookback is the longest Lookback across instances, at least 1.
func lookback(instances []instance) int {
	l := 1
	for _, in := range instances {
		l = max(l, in.feature.Lookback)
	}
	return l
}

/*
ringShape sizes the ring at a coordinate to hold bars bars. A stream's steps at its Period and Window.
A pair's steps where both ends are due, max(Pa, Pb) on the timeframes' divisibility chain, with its
coarser end's bar.
*/
func ringShape(st *proto.Streams, at [2]int, bars int64) frame.Shape {
	a := st.All[at[0]]
	period, window := a.Period, a.Window
	if at[1] >= 0 {
		b := st.All[at[1]]
		period = max(a.Period, b.Period)
		window = max(a.Period*a.Window, b.Period*b.Window) / period
	}
	return frame.Shape{Slots: bars * window, Period: period, Window: window, Bars: bars}
}

/*
depths is each stream's candle copy depth: the longest Lookback among the instances reading its
candles, those without dependencies, a pair's counting for both ends; 0 where none does.
*/
func depths(st *proto.Streams, instances []instance) []int {
	d := make([]int, len(st.All))
	for _, in := range instances {
		if len(in.feature.Deps) > 0 {
			continue
		}
		for _, s := range in.at {
			if s >= 0 {
				d[s] = max(d[s], in.feature.Lookback)
			}
		}
	}
	return d
}

/*
copyDepths returns, by dependency composed ID, each stream's copy depth: the longest Lookback among the
instances reading it there, a pair's counting on both ends; 0 below 2, as a Lookback of 1 reads only
the latest result. An ID without a depth at any stream is absent.
*/
func copyDepths(st *proto.Streams, instances []instance) map[string][]int {
	out := make(map[string][]int)
	for _, in := range instances {
		if in.feature.Lookback < 2 {
			continue
		}
		for _, id := range in.deps {
			d, ok := out[id]
			if !ok {
				d = make([]int, len(st.All))
				out[id] = d
			}
			for _, s := range in.at {
				if s >= 0 {
					d[s] = max(d[s], in.feature.Lookback)
				}
			}
		}
	}
	return out
}

// ring returns the ring of a coordinate: a stream's index, or its pair's in the pair table.
func (g *Graph) ring(at [2]int) int {
	if at[1] < 0 {
		return at[0]
	}
	i, _ := g.pairs.RingEntry(at[0], at[1])
	return i
}

// cells returns the views an instance's dependencies are read through, or false when one has no
// column.
func (g *Graph) cells(in instance) (map[string]any, bool) {
	deps := make(map[string]any, len(in.deps))
	for typ, id := range in.deps {
		c, ok := g.columns[id]
		if !ok {
			return nil, false
		}
		deps[typ] = c.cell()
	}
	return deps, true
}
