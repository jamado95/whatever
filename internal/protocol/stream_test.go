package proto

import (
	"encoding/json"
	"slices"
	"testing"
)

// day0 is the 5m column of 2024-01-01 00:00 UTC.
const day0 = 5680224

// testDirects are three direct streams, each of its own data entry.
func testDirects() []Stream {
	return []Stream{
		{Symbol: "ETHUSDT", Timeframe: Timeframe1d, Provider: "eth_1d"},
		{Symbol: "BTCUSDT", Timeframe: Timeframe1h, Provider: "btc_1h"},
		{Symbol: "BTCUSDT", Timeframe: Timeframe5m, Provider: "btc_5m"},
	}
}

// testDerive derives 1d from btc_1h's 1h and 1h from btc_5m's 5m.
var testDerive = map[string]map[Timeframe]TimeframeDerivationSet{
	"btc_1h": {Timeframe1h: NewTimeframeDerivationSet(Timeframe1d)},
	"btc_5m": {Timeframe5m: NewTimeframeDerivationSet(Timeframe1h)},
}

// testStreams is the table over testDirects and testDerive.
func testStreams() *Streams {
	return NewStreams(testDirects(), testDerive)
}

func mustIndex(t *testing.T, st *Streams, id string) int {
	t.Helper()
	i, ok := st.Index(id)
	if !ok {
		t.Fatalf("Index(%q) not found", id)
	}
	return i
}

func TestStreamsGridIsFinestDirect(t *testing.T) {
	st := testStreams()
	if want := Timeframe5m; st.Stride != want.TimeframeMs() {
		t.Fatalf("Stride = %d, want %d (5m)", st.Stride, want.TimeframeMs())
	}
}

func TestStreamsEntries(t *testing.T) {
	st := testStreams()
	cases := []struct {
		id     string
		kind   StreamKind
		period int64
		window int64
		source string // ID of the source stream; "" for direct
	}{
		{id: "BTCUSDT:5m:btc_5m", kind: StreamDirect, period: 1, window: 1},
		{id: "BTCUSDT:1h:btc_1h", kind: StreamDirect, period: 12, window: 1},
		{id: "ETHUSDT:1d:eth_1d", kind: StreamDirect, period: 288, window: 1},
		{id: "BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m", kind: StreamDerived, period: 1, window: 12,
			source: "BTCUSDT:5m:btc_5m"},
		{id: "BTCUSDT:1d:derived_BTCUSDT:1h:btc_1h", kind: StreamDerived, period: 12, window: 24,
			source: "BTCUSDT:1h:btc_1h"},
	}
	if len(st.All) != len(cases) {
		t.Fatalf("got %d streams, want %d", len(st.All), len(cases))
	}
	for _, c := range cases {
		s := st.All[mustIndex(t, st, c.id)]
		if s.ID() != c.id {
			t.Errorf("%s: ID() = %q", c.id, s.ID())
		}
		if s.Kind != c.kind || s.Period != c.period || s.Window != c.window {
			t.Errorf("%s: kind/period/window = %s/%d/%d, want %s/%d/%d",
				c.id, s.Kind, s.Period, s.Window, c.kind, c.period, c.window)
		}
		wantSource := -1
		if c.source != "" {
			wantSource = mustIndex(t, st, c.source)
		}
		if s.Source != wantSource {
			t.Errorf("%s: Source = %d, want %d", c.id, s.Source, wantSource)
		}
	}
	if _, ok := st.Index("BTCUSDT:1d:btc_5m"); ok {
		t.Error("Index found an undeclared stream")
	}
}

func TestStreamsOrder(t *testing.T) {
	want := []string{
		"BTCUSDT:1h:btc_1h",
		"BTCUSDT:5m:btc_5m",
		"ETHUSDT:1d:eth_1d",
		"BTCUSDT:1d:derived_BTCUSDT:1h:btc_1h",
		"BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m",
	}
	ids := func(st *Streams) []string {
		out := make([]string, len(st.All))
		for i, s := range st.All {
			out[i] = s.ID()
		}
		return out
	}

	directs := testDirects()
	st := NewStreams(directs, testDerive)
	if got := ids(st); !slices.Equal(got, want) {
		t.Errorf("order = %v, want %v", got, want)
	}
	if st.Directs != 3 {
		t.Errorf("Directs = %d, want 3", st.Directs)
	}

	slices.Reverse(directs)
	if got := ids(NewStreams(directs, testDerive)); !slices.Equal(got, want) {
		t.Errorf("order after reversing the config = %v, want %v", got, want)
	}
}

/*
TestStreamsColumn covers placement (ceilDiv): a close at or just before a boundary lands in that
boundary's column; one past it lands in the next.
*/
func TestStreamsColumn(t *testing.T) {
	st := testStreams()
	b := day0 * st.Stride
	for _, tc := range []struct {
		name string
		ts   int64
		want int64
	}{
		{"boundary − 1 ms (Binance)", b - 1, day0},
		{"exact boundary", b, day0},
		{"boundary + 1 ms", b + 1, day0 + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := st.Column(tc.ts); got != tc.want {
				t.Fatalf("Column(%d) = %d, want %d", tc.ts, got, tc.want)
			}
		})
	}
}

// TestStreamsProvider covers the data entry feeding a stream: a direct stream's own, a derived
// stream's source's.
func TestStreamsProvider(t *testing.T) {
	st := testStreams()
	for id, want := range map[string]string{
		"BTCUSDT:5m:btc_5m":                    "btc_5m",
		"ETHUSDT:1d:eth_1d":                    "eth_1d",
		"BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m": "btc_5m",
		"BTCUSDT:1d:derived_BTCUSDT:1h:btc_1h": "btc_1h",
	} {
		if got := st.Provider(mustIndex(t, st, id)); got != want {
			t.Errorf("Provider(%s) = %q, want %q", id, got, want)
		}
	}
}

// TestStreamID covers a stream's ID, read from its own fields, a derived stream's included.
func TestStreamID(t *testing.T) {
	for s, want := range map[Stream]string{
		{Symbol: "BTCUSDT", Timeframe: Timeframe5m, Provider: "binance"}:                                         "BTCUSDT:5m:binance",
		{Symbol: "BTCUSDT", Timeframe: Timeframe1h, Provider: "derived_BTCUSDT:5m:binance", Kind: StreamDerived}: "BTCUSDT:1h:derived_BTCUSDT:5m:binance",
	} {
		if got := s.ID(); got != want {
			t.Errorf("ID() = %q, want %q", got, want)
		}
	}
}

/*
TestStreamsDerive covers derive, by provider then direct timeframe: a provider's windows at a
timeframe are derived from each of its direct streams at that timeframe, and from none at another
timeframe or of another provider.
*/
func TestStreamsDerive(t *testing.T) {
	st := NewStreams([]Stream{
		{Symbol: "BTCUSDT", Timeframe: Timeframe5m, Provider: "a"},
		{Symbol: "ETHUSDT", Timeframe: Timeframe5m, Provider: "a"},
		{Symbol: "BTCUSDT", Timeframe: Timeframe1h, Provider: "a"},
		{Symbol: "BTCUSDT", Timeframe: Timeframe5m, Provider: "b"},
	}, map[string]map[Timeframe]TimeframeDerivationSet{
		"a": {Timeframe5m: NewTimeframeDerivationSet(Timeframe1h, Timeframe1d)},
	})
	want := []string{
		"BTCUSDT:1d:derived_BTCUSDT:5m:a",
		"BTCUSDT:1h:derived_BTCUSDT:5m:a",
		"ETHUSDT:1d:derived_ETHUSDT:5m:a",
		"ETHUSDT:1h:derived_ETHUSDT:5m:a",
	}
	var got []string
	for _, s := range st.All[st.Directs:] {
		got = append(got, s.ID())
	}
	if !slices.Equal(got, want) {
		t.Errorf("derived %v, want %v", got, want)
	}
}

func TestStreamKindUnmarshal(t *testing.T) {
	for in, want := range map[string]StreamKind{`"direct"`: StreamDirect, `"derived"`: StreamDerived} {
		var k StreamKind
		if err := json.Unmarshal([]byte(in), &k); err != nil || k != want {
			t.Errorf("Unmarshal(%s) = %q, %v; want %q", in, k, err, want)
		}
	}
	for _, in := range []string{`"rolling"`, `""`, `1`} {
		var k StreamKind
		if err := json.Unmarshal([]byte(in), &k); err == nil {
			t.Errorf("Unmarshal(%s) = %q, want an error", in, k)
		}
	}
}
