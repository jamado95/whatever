package features

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"whatever/internal/protocol/feature"
)

// names are the test table's streams, short.
var names = [...]string{direct1h: "d1h", btc5m: "btc5m", eth5m: "eth5m", rolling1h: "r1h"}

// testPairs are the pairs the tests' pair features run on.
var testPairs = [][2]int{pair(direct1h, rolling1h), pair(btc5m, eth5m)}

// expandTest is Expand over a test table.
func expandTest(specs []feature.Spec) (*Graph, error) { return Expand(testStreams(), specs) }

// rendered is each instance as id@stream or id@a,b, with its dependencies in Deps order; sorted.
func rendered(instances []instance) []string {
	out := make([]string, len(instances))
	for i, in := range instances {
		s := in.id + "@" + names[in.at[0]]
		if in.at[1] >= 0 {
			s += "," + names[in.at[1]]
		}
		var deps []string
		for _, d := range in.feature.Deps {
			deps = append(deps, d+"="+in.deps[d])
		}
		if len(deps) > 0 {
			s += " [" + strings.Join(deps, " ") + "]"
		}
		out[i] = s
	}
	slices.Sort(out)
	return out
}

// mustExpand is specs' instances, rendered, failing the test on any error from Expand.
func mustExpand(t *testing.T, specs ...feature.Spec) []string {
	t.Helper()
	if _, err := expandTest(specs); err != nil {
		t.Fatal(err)
	}
	instances, err := expand(specs)
	if err != nil {
		t.Fatal(err)
	}
	return rendered(instances)
}

func wantInstances(t *testing.T, got []string, want ...string) {
	t.Helper()
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("instances:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// every is id on every stream of the test table.
func every(id string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = id + "@" + n
	}
	return out
}

// TestExpandPlacement covers where a spec runs: at its coordinates, every stream, one, or pairs, which
// are then the pair table.
func TestExpandPlacement(t *testing.T) {
	specs := []feature.Spec{
		spec("last", last()),
		spec("sum", sum(2), stream(eth5m)),
		spec("spread", spread(), testPairs...),
	}
	wantInstances(t, mustExpand(t, specs...),
		slices.Concat(every("last"), []string{"sum_2@eth5m", "spread@d1h,r1h", "spread@btc5m,eth5m"})...)

	g, err := expandTest(specs)
	if err != nil {
		t.Fatal(err)
	}
	want := feature.PairTable{
		direct1h:  {{Stream: rolling1h, RingEntry: 0}},
		btc5m:     {{Stream: eth5m, RingEntry: 1}},
		eth5m:     {{Stream: btc5m, RingEntry: 1}},
		rolling1h: {{Stream: direct1h, RingEntry: 0}},
	}
	if !slices.EqualFunc(g.pairs, want, slices.Equal) {
		t.Errorf("pair table = %v, want %v", g.pairs, want)
	}
}

// TestExpandDependencies covers dependencies following their dependents: onto every stream they run
// on, beyond the dependency's own, down a chain, and onto both ends of a pair.
func TestExpandDependencies(t *testing.T) {
	t.Run("beyond the dependency's streams", func(t *testing.T) {
		got := mustExpand(t, spec("last", last(), stream(eth5m)), spec("diff", diff()))
		wantInstances(t, got, slices.Concat(every("last"), []string{
			"diff-last@d1h [last=last]", "diff-last@btc5m [last=last]",
			"diff-last@eth5m [last=last]", "diff-last@r1h [last=last]",
		})...)
	})

	t.Run("down a chain", func(t *testing.T) {
		got := mustExpand(t, spec("last", last(), stream(eth5m)), spec("diff", diff(), stream(eth5m)),
			spec("ddiff", ddiff(), stream(btc5m)))
		wantInstances(t, got,
			"ddiff-diff-last@btc5m [diff=diff-last]",
			"diff-last@btc5m [last=last]", "diff-last@eth5m [last=last]",
			"last@btc5m", "last@eth5m")
	})

	t.Run("onto both ends of a pair", func(t *testing.T) {
		got := mustExpand(t, spec("last", last(), stream(eth5m)), spec("pdiff", pdiff(), testPairs...))
		wantInstances(t, got,
			"pdiff-last@d1h,r1h [last=last]", "pdiff-last@btc5m,eth5m [last=last]",
			"last@d1h", "last@btc5m", "last@eth5m", "last@r1h")
	})
}

// TestExpandVariants covers composition: one composed ID per combination of dependency variants, in
// Deps order, and a type configured in two entries, each on its own stream.
func TestExpandVariants(t *testing.T) {
	t.Run("every combination, in Deps order", func(t *testing.T) {
		got := mustExpand(t,
			spec("sum", sum(2), stream(btc5m)), spec("sum", sum(3), stream(btc5m)),
			spec("last", last(), stream(btc5m)), spec("ratio", ratio(), stream(btc5m)))
		wantInstances(t, got,
			"ratio-sum_2-last@btc5m [sum=sum_2 last=last]",
			"ratio-sum_3-last@btc5m [sum=sum_3 last=last]",
			"sum_2@btc5m", "sum_3@btc5m", "last@btc5m")
	})

	t.Run("a type in two entries", func(t *testing.T) {
		got := mustExpand(t,
			spec("sum", sum(2), stream(btc5m)), spec("sum", sum(3), stream(eth5m)),
			spec("last", last(), stream(direct1h)), spec("ratio", ratio(), stream(direct1h)))
		wantInstances(t, got,
			"sum_2@btc5m", "sum_3@eth5m", "last@d1h",
			"ratio-sum_2-last@d1h [sum=sum_2 last=last]",
			"ratio-sum_3-last@d1h [sum=sum_3 last=last]",
			"sum_2@d1h", "sum_3@d1h")
	})
}

// TestExpandLookback covers the graph's lookback: the longest across its instances, those pulled in
// as dependencies included, and 1 with none.
func TestExpandLookback(t *testing.T) {
	for _, c := range []struct {
		name  string
		specs []feature.Spec
		want  int
	}{
		{"the longest", []feature.Spec{spec("last", last()), spec("sum", sum(9), stream(eth5m)),
			spec("ratio", ratio(), stream(btc5m))}, 9},
		{"none", nil, 1},
	} {
		g, err := expandTest(c.specs)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := g.Lookback(); got != c.want {
			t.Errorf("%s: lookback %d, want %d", c.name, got, c.want)
		}
	}
}

// TestExpandErrors covers each of the graph's checks, alone.
func TestExpandErrors(t *testing.T) {
	pairSum := sum(3)
	pairSum.Pair = true
	depSum := sum(3)
	depSum.Deps = []string{"last"}

	for _, c := range []struct {
		name  string
		specs []feature.Spec
		want  string
	}{
		{"a variant ID twice", []feature.Spec{spec("sum", sum(2)), spec("sum", sum(2), stream(eth5m))},
			"features: sum_2 is configured twice"},
		{"variants of one type unlike in Pair", []feature.Spec{
			spec("sum", sum(2)), spec("sum", pairSum, testPairs...)},
			"features: sum: sum_3 declares Pair or Deps unlike sum_2"},
		{"variants of one type unlike in Deps", []feature.Spec{
			spec("last", last()), spec("sum", sum(2)), spec("sum", depSum)},
			"features: sum: sum_3 declares Pair or Deps unlike sum_2"},
		{"an unregistered dependency type", []feature.Spec{spec("diff", diffOf("diff", "ghost"))},
			`features: diff: dependency type "ghost" is not registered`},
		{"a dependency type with no variant", []feature.Spec{spec("diff", diff())},
			`features: diff: no variant of dependency type "last" is configured`},
		{"a pair dependency type", []feature.Spec{
			spec("spread", spread(), testPairs...), spec("diff", diffOf("diff", "spread"))},
			`features: diff: dependency type "spread" is a pair feature, not supported yet`},
		{"a cycle, its dependent adding nothing", []feature.Spec{
			spec("loop_a", follow("loop_a", "loop_b")), spec("loop_b", follow("loop_b", "loop_a")),
			spec("tail", follow("tail", "loop_a"))},
			"features: dependency cycle: loop_a -> loop_b -> loop_a"},
		{"a type depending on itself", []feature.Spec{spec("loop_self", follow("loop_self", "loop_self"))},
			"features: dependency cycle: loop_self -> loop_self"},
		{"a dependent of a type with an error adds none", []feature.Spec{
			spec("diff", diffOf("diff", "ghost")), spec("ddiff", ddiff())},
			`features: diff: dependency type "ghost" is not registered`},
	} {
		g, err := expandTest(c.specs)
		if err == nil || err.Error() != c.want {
			t.Errorf("%s:\n got %v\nwant %s", c.name, err, c.want)
		}
		if g != nil {
			t.Errorf("%s: a graph despite the error", c.name)
		}
	}
}

// TestExpandStages covers the check stages: a stage's errors arrive together and stop expansion, the
// same on every call.
func TestExpandStages(t *testing.T) {
	btcID := testStreams().All[btc5m].ID()
	bindErrSpecs := []feature.Spec{
		spec("last", sign()), // an int variant of the type diff reads as float64
		spec("diff", diff(), stream(btc5m)),
	}

	for _, c := range []struct {
		name  string
		specs []feature.Spec
		want  []string
	}{
		{"a duplicate hiding a cycle", []feature.Spec{
			spec("sum", sum(2)), spec("sum", sum(2)),
			spec("loop_a", follow("loop_a", "loop_b")), spec("loop_b", follow("loop_b", "loop_a"))},
			[]string{"features: sum_2 is configured twice"}},
		{"a dependency error hiding a coordinate error", []feature.Spec{
			spec("diff", diff()), spec("spread", spread())},
			[]string{`features: diff: no variant of dependency type "last" is configured`}},
		{"newGraph's value type and bind errors together", slices.Concat([]feature.Spec{
			spec("label", label())}, bindErrSpecs),
			[]string{
				"features: label: unsupported Bind func(*feature.Binder) func() (string, bool)",
				fmt.Sprintf(`features: diff-sign on %s: feature: dependency "last" is not float64`, btcID),
			}},
	} {
		_, first := expandTest(c.specs)
		if first == nil {
			t.Errorf("%s: no error", c.name)
			continue
		}
		if got := strings.Split(first.Error(), "\n"); !slices.Equal(got, c.want) {
			t.Errorf("%s:\n%s\nwant:\n%s", c.name, strings.Join(got, "\n"), strings.Join(c.want, "\n"))
		}
		if _, again := expandTest(c.specs); again == nil || again.Error() != first.Error() {
			t.Errorf("%s: a second call reports:\n%v\nthe first:\n%v", c.name, again, first)
		}
	}
}
