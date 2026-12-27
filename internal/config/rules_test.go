package config

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	proto "whatever/internal/protocol"
)

// The streams of testStreams, by ID.
const (
	btc5m  = "BTCUSDT:5m:binance"
	btc1h  = "BTCUSDT:1h:kraken"
	btc1hD = "BTCUSDT:1h:derived_BTCUSDT:5m:binance"
	eth1h  = "ETHUSDT:1h:binance"
	eth5m  = "ETHUSDT:5m:kraken"
	eth1hD = "ETHUSDT:1h:derived_ETHUSDT:5m:kraken"
	ethbtc = "ETHBTC:1h:kraken"
)

// testStreams is a table on two data entries, binance and kraken, with a derived 1h window on each.
func testStreams() *proto.Streams {
	derive1h := map[proto.Timeframe]proto.TimeframeDerivationSet{
		proto.Timeframe5m: proto.NewTimeframeDerivationSet(proto.Timeframe1h)}
	return proto.NewStreams([]proto.Stream{
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "binance"},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "kraken"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1h, Provider: "binance"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m, Provider: "kraken"},
		{Symbol: "ETHBTC", Timeframe: proto.Timeframe1h, Provider: "kraken"},
	}, map[string]map[proto.Timeframe]proto.TimeframeDerivationSet{"binance": derive1h, "kraken": derive1h})
}

func mustIndex(t *testing.T, st *proto.Streams, id string) int {
	t.Helper()
	i, ok := st.Index(id)
	if !ok {
		t.Fatalf("Index(%q) not found", id)
	}
	return i
}

// entryAt is the test entries' error prefix.
const entryAt = "features[0] (f)"

// withRules is a feature entry with rules, as written, and the errors of decoding them as Load does.
func withRules(rules ...string) (FeatureConfig, []error) {
	var f FeatureConfig
	for _, r := range rules {
		f.RawRules = append(f.RawRules, json.RawMessage(r))
	}
	errs := f.decodeRules(entryAt)
	return f, errs
}

// render lists a selection by stream ID, for failure messages.
func render(st *proto.Streams, streams []int, pairs [][2]int) string {
	ids := make([]string, len(streams))
	for i, s := range streams {
		ids[i] = st.All[s].ID()
	}
	names := make([]string, len(pairs))
	for i, p := range pairs {
		names[i] = st.All[p[0]].ID() + " ~ " + st.All[p[1]].ID()
	}
	return fmt.Sprintf("streams %v\npairs %v", ids, names)
}

type selectCase struct {
	name    string
	rules   []string
	streams []string
	pairs   [][2]string // either order
}

// runSelect evaluates each case over st and wants exactly its streams and pairs, ascending and unique.
func runSelect(t *testing.T, st *proto.Streams, cases []selectCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, errs := withRules(tc.rules...)
			wantErrs(t, errs)
			streams, pairs, errs := f.Select(entryAt, st)
			wantErrs(t, errs)

			var wantStreams []int
			for _, id := range tc.streams {
				wantStreams = append(wantStreams, mustIndex(t, st, id))
			}
			slices.Sort(wantStreams)
			var wantPairs [][2]int
			for _, p := range tc.pairs {
				a, b := mustIndex(t, st, p[0]), mustIndex(t, st, p[1])
				wantPairs = append(wantPairs, [2]int{min(a, b), max(a, b)})
			}
			slices.SortFunc(wantPairs, func(a, b [2]int) int {
				return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
			})

			if !slices.Equal(streams, wantStreams) || !slices.Equal(pairs, wantPairs) {
				t.Errorf("got\n%s\nwant\n%s", render(st, streams, pairs), render(st, wantStreams, wantPairs))
			}
		})
	}
}

func TestSelectFilters(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"no rules select every stream", nil,
			[]string{btc5m, btc1h, btc1hD, eth1h, eth5m, eth1hD, ethbtc}, nil},
		{"no filter selects every stream", []string{`{}`},
			[]string{btc5m, btc1h, btc1hD, eth1h, eth5m, eth1hD, ethbtc}, nil},
		{"symbol glob", []string{`{"symbol": ["*USDT"]}`},
			[]string{btc5m, btc1h, btc1hD, eth1h, eth5m, eth1hD}, nil},
		{"timeframe", []string{`{"timeframe": ["5m"]}`},
			[]string{btc5m, eth5m}, nil},
		{"data exact", []string{`{"data": ["kraken"]}`},
			[]string{btc1h, eth5m, eth1hD, ethbtc}, nil},
		{"data glob", []string{`{"data": ["bin*"]}`},
			[]string{btc5m, btc1hD, eth1h}, nil},
		{"kind", []string{`{"kind": ["derived"]}`},
			[]string{btc1hD, eth1hD}, nil},
		{"a list is OR", []string{`{"symbol": ["BTCUSDT", "ETHBTC"]}`},
			[]string{btc5m, btc1h, btc1hD, ethbtc}, nil},
		{"fields are AND", []string{`{"symbol": ["ETH*"], "timeframe": ["1h"], "kind": ["direct"]}`},
			[]string{eth1h, ethbtc}, nil},
		{"a value matching nothing beside one that does", []string{`{"timeframe": ["5m", "1d"]}`},
			[]string{btc5m, eth5m}, nil},
	})
}

func TestSelectDerived(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"its window timeframe and its source's data entry", []string{`{"timeframe": ["1h"], "data": ["binance"]}`},
			[]string{btc1hD, eth1h}, nil},
	})
}

func TestSelectNamed(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"a derived stream by its ID, kind choosing partners only",
			[]string{`{"references": ["BTCUSDT:1h:derived_BTCUSDT:5m:binance"], "timeframe": ["1h"], "kind": ["direct"]}`},
			[]string{btc1hD, btc1h, eth1h, ethbtc},
			[][2]string{{btc1hD, btc1h}, {btc1hD, eth1h}, {btc1hD, ethbtc}}},
		{"a direct stream outside every filter",
			[]string{`{"references": ["BTCUSDT:5m:binance"], "symbol": ["ETH*"], "timeframe": ["1h"]}`},
			[]string{btc5m, eth1h, eth1hD, ethbtc},
			[][2]string{{btc5m, eth1h}, {btc5m, eth1hD}, {btc5m, ethbtc}}},
	})
}

func TestSelectReferences(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"every partner, itself excluded", []string{`{"references": ["BTCUSDT:1h:kraken"], "timeframe": ["1h"]}`},
			[]string{btc1h, btc1hD, eth1h, eth1hD, ethbtc},
			[][2]string{{btc1h, btc1hD}, {btc1h, eth1h}, {btc1h, eth1hD}, {btc1h, ethbtc}}},
		{"references are not partners of each other",
			[]string{`{"references": ["BTCUSDT:1h:kraken", "ETHBTC:1h:kraken"], "symbol": ["ETHUSDT"], "timeframe": ["1h"]}`},
			[]string{btc1h, ethbtc, eth1h, eth1hD},
			[][2]string{{btc1h, eth1h}, {btc1h, eth1hD}, {ethbtc, eth1h}, {ethbtc, eth1hD}}},
		{"itself its only partner, no pairs",
			[]string{`{"references": ["BTCUSDT:1h:kraken"], "data": ["kraken"], "symbol": ["BTCUSDT"]}`},
			[]string{btc1h}, nil},
	})
}

func TestSelectExplicitPairs(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"as written", []string{`{"pairs": [
			["BTCUSDT:1h:kraken", "ETHUSDT:1h:derived_ETHUSDT:5m:kraken"],
			["ETHBTC:1h:kraken", "BTCUSDT:5m:binance"]]}`},
			[]string{btc1h, eth1hD, ethbtc, btc5m},
			[][2]string{{btc1h, eth1hD}, {ethbtc, btc5m}}},
	})
}

func TestSelectAllPairs(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"every unordered pair", []string{`{"pairs": "*", "symbol": ["ETH*"], "timeframe": ["1h"]}`},
			[]string{eth1h, eth1hD, ethbtc},
			[][2]string{{eth1h, eth1hD}, {eth1h, ethbtc}, {eth1hD, ethbtc}}},
		{"across timeframes", []string{`{"pairs": "*", "symbol": ["BTCUSDT"]}`},
			[]string{btc5m, btc1h, btc1hD},
			[][2]string{{btc5m, btc1h}, {btc5m, btc1hD}, {btc1h, btc1hD}}},
		{"one stream, no pairs", []string{`{"pairs": "*", "symbol": ["BTC*"], "kind": ["derived"]}`},
			[]string{btc1hD}, nil},
	})
}

func TestSelectUnion(t *testing.T) {
	runSelect(t, testStreams(), []selectCase{
		{"a pair from two rules, written both ways, is one pair",
			[]string{
				`{"pairs": "*", "symbol": ["ETHUSDT"]}`,
				`{"pairs": [["ETHUSDT:1h:derived_ETHUSDT:5m:kraken", "ETHUSDT:5m:kraken"]]}`,
				`{"references": ["ETHUSDT:5m:kraken"], "symbol": ["ETHUSDT"], "timeframe": ["1h"]}`,
			},
			[]string{eth1h, eth5m, eth1hD},
			[][2]string{{eth1h, eth5m}, {eth1h, eth1hD}, {eth5m, eth1hD}}},
		{"a rule without a pairing adds streams only, sorted",
			[]string{
				`{"symbol": ["ETHBTC"]}`,
				`{"pairs": [["ETHUSDT:1h:binance", "BTCUSDT:5m:binance"]]}`,
			},
			[]string{ethbtc, eth1h, btc5m},
			[][2]string{{eth1h, btc5m}}},
	})
}

/*
TestSelectErrors covers what only the stream table shows: names that are no stream's ID, patterns
matching no stream, beside one that does or in a later rule, and filters matching none together, not
reported beside their rule's pattern. An entry's errors come in one pass, and select nothing.
*/
func TestSelectErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rules []string
		want  []string
	}{
		{"names that are no stream's ID", []string{
			`{"references": ["BTCUSDT:1h:kraken", "BTCUSDT:1h:binance", "BTCUSDT"]}`,
			`{"pairs": [["BTCUSDT:1h:kraken", "SOLUSDT:1h:kraken"]]}`,
		}, []string{
			entryAt + `.rules[0].references[1]: no stream has ID "BTCUSDT:1h:binance"`,
			entryAt + `.rules[0].references[2]: no stream has ID "BTCUSDT"`,
			entryAt + `.rules[1].pairs[0][1]: no stream has ID "SOLUSDT:1h:kraken"`,
		}},
		{"a symbol pattern, alone", []string{`{"symbol": ["BTCUSD"]}`},
			[]string{entryAt + `.rules[0].symbol[0]: "BTCUSD" matches no stream`}},
		{"a symbol pattern beside one that matches", []string{`{"symbol": ["BTC*", "SOL*"]}`},
			[]string{entryAt + `.rules[0].symbol[1]: "SOL*" matches no stream`}},
		{"in the second of two rules", []string{`{}`, `{"symbol": ["SOL*"]}`},
			[]string{entryAt + `.rules[1].symbol[0]: "SOL*" matches no stream`}},
		{"a data pattern matching no entry", []string{`{"data": ["coinbase"]}`},
			[]string{entryAt + `.rules[0].data[0]: "coinbase" matches no stream`}},
		{"a derived stream's own provider field", []string{`{"data": ["derived_*"]}`},
			[]string{entryAt + `.rules[0].data[0]: "derived_*" matches no stream`}},
		{"patterns matching apart, not together", []string{`{"symbol": ["ETHBTC"], "data": ["binance"]}`},
			[]string{entryAt + ".rules[0]: matches no stream"}},
		{"a derived stream at its source's timeframe", []string{`{"timeframe": ["5m"], "kind": ["derived"]}`},
			[]string{entryAt + ".rules[0]: matches no stream"}},
		{"a reference without partners",
			[]string{`{"references": ["BTCUSDT:1h:kraken"], "symbol": ["ETHBTC"], "timeframe": ["5m"]}`},
			[]string{entryAt + ".rules[0]: matches no stream"}},
		{"every error of an entry", []string{
			`{"symbol": ["SOL*"], "data": ["coinbase"], "references": ["BTCUSDT"]}`,
			`{"symbol": ["ETH*"]}`,
			`{"timeframe": ["1d"], "pairs": "*"}`,
		}, []string{
			entryAt + `.rules[0].symbol[0]: "SOL*" matches no stream`,
			entryAt + `.rules[0].data[0]: "coinbase" matches no stream`,
			entryAt + `.rules[0].references[0]: no stream has ID "BTCUSDT"`,
			entryAt + ".rules[2]: matches no stream",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, errs := withRules(tc.rules...)
			wantErrs(t, errs)
			streams, pairs, errs := f.Select(entryAt, testStreams())
			wantErrs(t, errs, tc.want...)
			if streams != nil || pairs != nil {
				t.Errorf("selected\n%s\nwant nothing", render(testStreams(), streams, pairs))
			}
		})
	}
}

// TestRulesShape covers the errors a rule shows on its own, as Load reports them.
func TestRulesShape(t *testing.T) {
	cases := []struct {
		name  string
		rules []string
		want  []string
	}{
		{"valid rules", []string{
			`{}`,
			`{"symbol": ["*USDT"], "timeframe": ["1h"], "data": ["bin*"], "kind": ["direct"]}`,
			`{"references": ["BTCUSDT:1h:derived_BTCUSDT:5m:binance"], "symbol": ["ETH*"]}`,
			`{"pairs": "*", "symbol": ["*USDT"]}`,
			`{"pairs": [["BTCUSDT:1h:kraken", "ETHBTC:1h:kraken"]]}`,
		}, nil},
		{"undecodable rules, each on its own", []string{
			`{"refrences": ["BTCUSDT:1h:kraken"]}`,
			`{"timeframe": ["2h"]}`,
			`{"pairs": "all"}`,
		}, []string{
			entryAt + `.rules[0]: json: unknown field "refrences"`,
			entryAt + `.rules[1]: invalid timeframe "2h", want one of`,
			entryAt + `.rules[2]: pairs must be "*" or a list of pairs, got "all"`,
		}},
		{"references with pairs", []string{`{"references": ["BTCUSDT:1h:kraken"], "pairs": "*"}`},
			[]string{entryAt + ".rules[0]: references and pairs are exclusive"}},
		{"empty lists", []string{
			`{"symbol": [], "timeframe": [], "data": [], "kind": [], "references": []}`,
			`{"pairs": []}`,
		}, []string{
			"rules[0].symbol: at least one value is required",
			"rules[0].timeframe: at least one value is required",
			"rules[0].data: at least one value is required",
			"rules[0].kind: at least one value is required",
			"rules[0].references: at least one value is required",
			"rules[1].pairs: at least one pair is required",
		}},
		{"empty values", []string{`{"symbol": ["BTC*", ""], "data": [""], "references": [""]}`},
			[]string{"rules[0].symbol[1]: empty value", "rules[0].data[0]: empty value", "rules[0].references[0]: empty value"}},
		{"repeated values", []string{`{"symbol": ["BTC*", "BTC*"], "timeframe": ["1h", "5m", "1h"]}`},
			[]string{`rules[0].symbol[1]: repeated value "BTC*"`, `rules[0].timeframe[2]: repeated value "1h"`}},
		{"malformed globs", []string{`{"symbol": ["BTC*", "[BTC"], "data": ["bin\\"]}`},
			[]string{`rules[0].symbol[1]: invalid glob "[BTC"`, `rules[0].data[0]: invalid glob "bin\\"`}},
		{"explicit pairs not of two distinct names", []string{`{"pairs": [
			["BTCUSDT:1h:kraken"],
			["BTCUSDT:1h:kraken", "ETHBTC:1h:kraken", "ETHUSDT:1h:binance"],
			["BTCUSDT:1h:kraken", "BTCUSDT:1h:kraken"],
			["BTCUSDT:1h:kraken", ""]]}`},
			[]string{
				"rules[0].pairs[0]: a pair names two streams, got 1",
				"rules[0].pairs[1]: a pair names two streams, got 3",
				`rules[0].pairs[2][1]: repeated value "BTCUSDT:1h:kraken"`,
				"rules[0].pairs[3][1]: empty value",
			}},
		{"filters on explicit pairs", []string{`{"pairs": [["BTCUSDT:1h:kraken", "ETHBTC:1h:kraken"]], "kind": ["direct"]}`},
			[]string{"rules[0]: explicit pairs take no filter"}},
		{"collected across rules", []string{
			`{"symbol": ["["]}`,
			`{}`,
			`{"references": [""], "pairs": [["BTCUSDT:1h:kraken", "ETHBTC:1h:kraken"]]}`,
		}, []string{
			"rules[0].symbol[0]: invalid glob",
			"rules[2]: references and pairs are exclusive",
			"rules[2].references[0]: empty value",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, errs := withRules(tc.rules...)
			wantErrs(t, errs, tc.want...)
		})
	}
}

func TestPairsUnmarshal(t *testing.T) {
	var all Pairs
	if err := json.Unmarshal([]byte(`"*"`), &all); err != nil || !all.All || all.List != nil {
		t.Errorf(`"*" = %+v, %v; want All`, all, err)
	}

	var list Pairs
	err := json.Unmarshal([]byte(`[["a", "b"], ["c"]]`), &list)
	if err != nil || list.All || !slices.EqualFunc(list.List, [][]string{{"a", "b"}, {"c"}}, slices.Equal) {
		t.Errorf("a list = %+v, %v; want it as written", list, err)
	}

	for _, js := range []string{`"all"`, `3`, `[["a", 1]]`} {
		var p Pairs
		if err := json.Unmarshal([]byte(js), &p); err == nil {
			t.Errorf("%s decoded as %+v, want an error", js, p)
		}
	}
}

// readme labels the streams of configs/README.md § Rules by the guide's letters.
var readme = map[string]string{
	"A": "BTCUSDT:5m:intraday",
	"B": "BTCUSDT:1h:derived_BTCUSDT:5m:intraday",
	"C": "BTCUSDT:1h:hourly",
	"D": "ETHUSDT:5m:intraday",
	"E": "ETHUSDT:1h:derived_ETHUSDT:5m:intraday",
	"F": "SOLUSDT:1h:hourly",
	"G": "ETHBTC:1h:hourly",
}

// readmeStreams is the table of the guide's two example data entries, five direct streams.
func readmeStreams() *proto.Streams {
	return proto.NewStreams([]proto.Stream{
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "intraday"},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "hourly"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m, Provider: "intraday"},
		{Symbol: "SOLUSDT", Timeframe: proto.Timeframe1h, Provider: "hourly"},
		{Symbol: "ETHBTC", Timeframe: proto.Timeframe1h, Provider: "hourly"},
	}, map[string]map[proto.Timeframe]proto.TimeframeDerivationSet{
		"intraday": {proto.Timeframe5m: proto.NewTimeframeDerivationSet(proto.Timeframe1h)},
	})
}

// TestSelectExamples evaluates every rules example of configs/README.md, written as the guide writes it,
// so the guide and Select cannot disagree.
func TestSelectExamples(t *testing.T) {
	st := readmeStreams()
	for _, id := range readme {
		mustIndex(t, st, id) // the guide's stream IDs are the table's
	}

	examples := []struct {
		rules   []string
		streams string // the guide's letters
		pairs   string // two letters each
	}{
		{[]string{`{}`}, "A B C D E F G", ""},
		{[]string{`{"symbol": ["*USDT"]}`}, "A B C D E F", ""},
		{[]string{`{"timeframe": ["1h"]}`}, "B C E F G", ""},
		{[]string{`{"timeframe": ["1h"], "kind": ["direct"]}`}, "C F G", ""},
		{[]string{`{"symbol": ["BTCUSDT", "ETHUSDT"], "timeframe": ["1h"]}`}, "B C E", ""},
		{[]string{`{"data": ["intraday"]}`}, "A B D E", ""},
		{[]string{`{"references": ["BTCUSDT:1h:hourly"], "timeframe": ["1h"]}`}, "B C E F G", "CB CE CF CG"},
		{[]string{`{"references": ["BTCUSDT:5m:intraday"], "symbol": ["*USDT"], "timeframe": ["1h"]}`}, "A B C E F", "AB AC AE AF"},
		{[]string{`{"references": ["BTCUSDT:1h:hourly", "SOLUSDT:1h:hourly"], "symbol": ["ETH*"], "timeframe": ["1h"]}`}, "C E F G", "CE CG FE FG"},
		{[]string{`{"references": ["BTCUSDT:1h:derived_BTCUSDT:5m:intraday"], "timeframe": ["1h"], "kind": ["direct"]}`}, "B C F G", "BC BF BG"},
		{[]string{`{"pairs": [["BTCUSDT:1h:hourly", "ETHUSDT:1h:derived_ETHUSDT:5m:intraday"], ["SOLUSDT:1h:hourly", "ETHBTC:1h:hourly"]]}`}, "C E F G", "CE FG"},
		{[]string{`{"pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"]}`}, "B C E F", "BC BE BF CE CF EF"},
		{[]string{`{"pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"], "kind": ["direct"]}`}, "C F", "CF"},
		{[]string{`{"pairs": "*", "symbol": ["BTCUSDT"]}`}, "A B C", "AB AC BC"},
		{[]string{
			`{ "pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"], "kind": ["direct"] }`,
			`{ "pairs": [["SOLUSDT:1h:hourly", "BTCUSDT:1h:hourly"]] }`,
			`{ "symbol": ["ETHBTC"] }`,
		}, "C F G", "CF"},
		{[]string{`{ "symbol": ["*USDT"] }`}, "A B C D E F", ""}, // rsi_14's
	}

	cases := make([]selectCase, len(examples))
	for i, ex := range examples {
		cases[i] = selectCase{name: strings.Join(ex.rules, " "), rules: ex.rules}
		for _, l := range strings.Fields(ex.streams) {
			cases[i].streams = append(cases[i].streams, readme[l])
		}
		for _, p := range strings.Fields(ex.pairs) {
			cases[i].pairs = append(cases[i].pairs, [2]string{readme[p[:1]], readme[p[1:]]})
		}
	}
	runSelect(t, st, cases)

	errExamples := []struct{ rule, want string }{
		{`{"references": ["BTCUSDT:1h:intraday"]}`, `no stream has ID "BTCUSDT:1h:intraday"`},
		{`{"pairs": [["BTCUSDT:1h:hourly", "SOLUSDT:1h:hourly"]], "kind": ["direct"]}`, "explicit pairs take no filter"},
	}
	for _, ex := range errExamples {
		t.Run(ex.rule, func(t *testing.T) {
			f, errs := withRules(ex.rule)
			if len(errs) == 0 {
				_, _, errs = f.Select(entryAt, st)
			}
			wantErrs(t, errs, ex.want)
		})
	}
}
