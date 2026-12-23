package data

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"whatever/internal/engine/data/datatest"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/frame"
)

// fakeBuffer is a fake provider's output capacity, matching binance_csv.
const fakeBuffer = 100

// fakeProvider is a DataProvider over a candle slice: once opened it sends its errors, then its
// candles, from a goroutine that stops on Close.
type fakeProvider struct {
	candles   []proto.Candle
	errs      []error
	throttle  bool          // pause every 50 candles
	delay     time.Duration // Open waits this long first
	openErr   error
	asset     proto.Asset // the one Open received
	data      chan proto.MarketData
	errc      chan error
	done      chan struct{}
	sent      atomic.Int64 // candles delivered to data
	opens     atomic.Int32
	closes    atomic.Int32
	closeOnce sync.Once
}

func (p *fakeProvider) ID() string { return "fake" }

func (p *fakeProvider) Assets() ([]proto.Asset, error) { return nil, nil }

func (p *fakeProvider) Open(a proto.Asset) (<-chan proto.MarketData, <-chan error, error) {
	p.opens.Add(1)
	time.Sleep(p.delay)
	if p.openErr != nil {
		return nil, nil, p.openErr
	}
	p.asset = a
	p.data, p.errc, p.done = make(chan proto.MarketData, fakeBuffer), make(chan error, 10), make(chan struct{})
	go func() {
		defer close(p.data)
		defer close(p.errc)
		for _, err := range p.errs {
			select {
			case p.errc <- err:
			case <-p.done:
				return
			}
		}
		for i, c := range p.candles {
			if p.throttle && i%50 == 0 {
				time.Sleep(time.Millisecond)
			}
			select {
			case p.data <- proto.MarketData{Candle: c}:
				p.sent.Add(1)
			case <-p.done:
				return
			}
		}
	}()
	return p.data, p.errc, nil
}

func (p *fakeProvider) Close() {
	p.closes.Add(1)
	p.closeOnce.Do(func() {
		if p.done != nil {
			close(p.done)
		}
	})
}

// directStream is a direct stream and the windows it derives, for table.
type directStream struct {
	stream proto.Stream
	derive proto.TimeframeDerivationSet
}

func direct(symbol string, tf proto.Timeframe, provider string, derive ...proto.Timeframe) directStream {
	return directStream{proto.Stream{Symbol: symbol, Timeframe: tf, Provider: provider},
		proto.NewTimeframeDerivationSet(derive...)}
}

// table is the stream table over ds, each direct stream deriving its windows.
func table(ds []directStream) *proto.Streams {
	directs := make([]proto.Stream, len(ds))
	derive := make(map[string]map[proto.Timeframe]proto.TimeframeDerivationSet)
	for i, d := range ds {
		directs[i] = d.stream
		if derive[d.stream.Provider] == nil {
			derive[d.stream.Provider] = make(map[proto.Timeframe]proto.TimeframeDerivationSet)
		}
		derive[d.stream.Provider][d.stream.Timeframe] |= d.derive
	}
	return proto.NewStreams(directs, derive)
}

func testDirects() []directStream {
	return []directStream{
		direct("ETHUSDT", proto.Timeframe1d, "eth_1d"),
		direct("BTCUSDT", proto.Timeframe1h, "btc_1h", proto.Timeframe1d),
		direct("BTCUSDT", proto.Timeframe5m, "btc_5m", proto.Timeframe1h),
	}
}

func mustIndex(t *testing.T, st *proto.Streams, id string) int {
	t.Helper()
	i, ok := st.Index(id)
	if !ok {
		t.Fatalf("Index(%q) not found", id)
	}
	return i
}

// fakes returns one fake provider per direct stream of st, by stream index, as fakes and as
// providers.
func fakes(st *proto.Streams) ([]*fakeProvider, []proto.DataProvider) {
	fs := make([]*fakeProvider, st.Directs)
	ps := make([]proto.DataProvider, st.Directs)
	for s := range fs {
		fs[s] = &fakeProvider{}
		ps[s] = fs[s]
	}
	return fs, ps
}

// startDataPipeline builds a layer over testSubs with fake providers fed by feed, and starts it.
func startDataPipeline(t *testing.T, headroom int64, log *logger.Logger, feed func(*proto.Streams, []*fakeProvider)) (*DataPipeline, []*fakeProvider) {
	t.Helper()
	st := table(testDirects())
	fs, provs := fakes(st)
	feed(st, fs)
	dp, err := newDataPipeline(st, provs, 20, headroom, log)
	if err != nil {
		t.Fatalf("newDataPipeline: %v", err)
	}
	if err := dp.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(dp.Close)
	return dp, fs
}

// nextAll calls Next until the run ends, passing each frame to fn and collecting it; a stall of
// 10 s fails.
func nextAll(t *testing.T, dp *DataPipeline, fn func(frame.View[proto.Candle])) []frame.View[proto.Candle] {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got []frame.View[proto.Candle]
	for {
		v, err := dp.Next(ctx)
		if errors.Is(err, ErrDone) {
			return got
		}
		if err != nil {
			t.Fatalf("Next after %d frames: %v", len(got), err)
		}
		fn(v)
		got = append(got, v)
	}
}

// within runs fn and fails if it does not return within 10 s.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

/*
model computes the frames expected from each stream's accepted columns by brute force: every column
from the earliest first candle to the latest candle, Complete when every stream that has started and
not ended has a candle at its latest due column.
*/
func model(buf *FrameBuffer, accepted map[int][]int64) []frame.View[proto.Candle] {
	st := buf.streams
	first, last := int64(math.MaxInt64), int64(math.MinInt64)
	sets := make(map[int]map[int64]bool)
	for s, cs := range accepted {
		if len(cs) == 0 {
			continue
		}
		first, last = min(first, cs[0]), max(last, cs[len(cs)-1])
		sets[s] = make(map[int64]bool)
		for _, c := range cs {
			sets[s][c] = true
		}
	}

	var vs []frame.View[proto.Candle]
	for col := first; col <= last; col++ {
		complete := true
		for s, cs := range accepted {
			if len(cs) == 0 {
				continue
			}
			p := st.All[s].Period
			switch {
			case col < cs[0]: // not started
				complete = false
			case col >= cs[len(cs)-1]+p: // ended
			case !sets[s][col-col%p]:
				complete = false
			}
		}
		vs = append(vs, buf.view(col, complete))
	}
	return vs
}

/*
TestNew covers construction from the stream table and its providers by index: a nil provider, one
provider instance for two streams and a count other than the direct streams' are errors; on a
direct 1d stream, a lookback of 365 bars is accepted and 366 exceed the 365-day cap, an error naming
the stream; the table is used as given; nothing runs.
*/
func TestNew(t *testing.T) {
	st := table(testDirects())
	s5m := mustIndex(t, st, idBTC5m)

	t.Run("a nil provider", func(t *testing.T) {
		_, provs := fakes(st)
		provs[s5m] = nil
		if _, err := New(st, provs, 20, quiet()); err == nil || !strings.Contains(err.Error(), idBTC5m) {
			t.Fatalf("err = %v, want one naming %s", err, idBTC5m)
		}
	})

	t.Run("one provider instance for two streams", func(t *testing.T) {
		fs, provs := fakes(st)
		provs[s5m] = fs[mustIndex(t, st, idBTC1h)]
		if _, err := New(st, provs, 20, quiet()); err == nil ||
			!strings.Contains(err.Error(), idBTC5m) || !strings.Contains(err.Error(), idBTC1h) {
			t.Fatalf("err = %v, want one naming %s and %s", err, idBTC1h, idBTC5m)
		}
	})

	t.Run("not one provider per direct stream", func(t *testing.T) {
		_, provs := fakes(st)
		for _, ps := range [][]proto.DataProvider{provs[:st.Directs-1], append(provs, &fakeProvider{})} {
			if _, err := New(st, ps, 20, quiet()); err == nil {
				t.Errorf("%d providers for %d direct streams accepted", len(ps), st.Directs)
			}
		}
	})

	t.Run("the 365-day cap", func(t *testing.T) {
		daily := table([]directStream{direct("BTCUSDT", proto.Timeframe1d, "btc_1d")})
		id := daily.All[0].ID()
		for _, c := range []struct {
			lookback int
			ok       bool
		}{{365, true}, {366, false}} {
			_, provs := fakes(daily)
			_, err := New(daily, provs, c.lookback, quiet())
			switch {
			case c.ok && err != nil:
				t.Errorf("lookback %d: %v, want accepted", c.lookback, err)
			case !c.ok && (err == nil || !strings.Contains(err.Error(), id) || !strings.Contains(err.Error(), "365-day")):
				t.Errorf("lookback %d: %v, want the 365-day cap naming %s", c.lookback, err, id)
			}
		}
	})

	t.Run("built, not run", func(t *testing.T) {
		fs, provs := fakes(st)
		dp, err := New(st, provs, 20, quiet())
		if err != nil {
			t.Fatal(err)
		}
		if dp.Streams() != st {
			t.Error("Streams() is not the table New was given")
		}
		for s, f := range fs {
			if f.opens.Load()+f.closes.Load() != 0 {
				t.Errorf("provider of %s opened or closed", st.All[s].ID())
			}
		}
		if _, err := dp.Next(context.Background()); !errors.Is(err, ErrNotStarted) {
			t.Errorf("Next = %v, want ErrNotStarted", err)
		}
	})
}

/*
TestDataPipelineRun covers a run through Next with headroom 4: the TestPipelineRun input releases
each column once, in order, with the model's completeness, and the derived legs match the
brute-force aggregation; then Next returns nil, nil, again on the next call.
*/
func TestDataPipelineRun(t *testing.T) {
	const d = day0
	var s5m, s1h, s1d int
	var fiveMin []int64
	dp, _ := startDataPipeline(t, 4, quiet(), func(st *proto.Streams, fs []*fakeProvider) {
		s5m, s1h, s1d = mustIndex(t, st, idBTC5m), mustIndex(t, st, idBTC1h), mustIndex(t, st, idETH1d)
		fiveMin = slices.DeleteFunc(span(d+1, d+288, 1), func(c int64) bool { return c == d+50 })
		fs[s5m].candles = bars(st, s5m, fiveMin...)
		fs[s5m].candles[slices.Index(fiveMin, d+60)].Volume = -1 // invalid: dropped by normalise, then a Gap
		fs[s1h].candles = bars(st, s1h, span(d+12, d+132, 12)...)
		fs[s1d].candles = bars(st, s1d, d, d+288)
	})

	st := dp.Streams()
	accepted := map[int][]int64{
		s5m: slices.DeleteFunc(slices.Clone(fiveMin), func(c int64) bool { return c == d+60 }),
		s1h: span(d+12, d+132, 12),
		s1d: {d, d + 288},
	}
	r1h, r1d := mustIndex(t, st, idRoll1h), mustIndex(t, st, idRoll1d)
	sources := map[int]int{r1h: s5m, r1d: s1h}

	got := nextAll(t, dp, func(v frame.View[proto.Candle]) {
		if v.Status() != frame.Current {
			t.Errorf("col d+%d: status %d, want Current", v.Col()-d, v.Status())
		}
		for r, s := range sources {
			want := expect(st, r, staged{fresh: accepted[s], ended: true},
				func(x int64) proto.Candle { return bar(st, s, x) }, v.Col())
			if g := readLeg(v, r); !sameLeg(g, want) {
				t.Errorf("col d+%d, %s: %+v, want %+v", v.Col()-d, st.All[r].ID(), g, want)
			}
		}
	})
	if want := model(dp.buf, accepted); !slices.Equal(got, want) {
		t.Fatalf("%d frames, want %d", len(got), len(want))
	}
	for range 2 {
		if _, err := dp.Next(context.Background()); !errors.Is(err, ErrDone) {
			t.Fatalf("Next after the run = %v; want ErrDone", err)
		}
	}
}

// TestDataPipelineCancel covers a cancelled context: Next returns its error, and Close still
// returns.
func TestDataPipelineCancel(t *testing.T) {
	dp, _ := startDataPipeline(t, 4, quiet(), func(st *proto.Streams, fs []*fakeProvider) {
		s := mustIndex(t, st, idBTC5m)
		fs[s].candles = bars(st, s, span(day0, day0+1000, 1)...)
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := dp.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Next = %v; want context.Canceled", err)
	}
	within(t, "Close", dp.Close)
}

/*
TestDataPipelineClose covers Close mid-run after one frame: with headroom 4 the align stages wait on
the gate, with headroom 600 readiness blocks on its full channel and align on its evaluates. Close
returns with every provider closed and every channel drained; the frames left are never returned,
and a second Close is a no-op. After a run that ended on its own, Close still returns with every
provider closed once.
*/
func TestDataPipelineClose(t *testing.T) {
	const d = day0
	for _, headroom := range []int64{4, 600} {
		t.Run(strconv.FormatInt(headroom, 10), func(t *testing.T) {
			dp, fs := startDataPipeline(t, headroom, quiet(), func(st *proto.Streams, fs []*fakeProvider) {
				for s, cols := range map[string][]int64{
					idBTC5m: span(d, d+2000, 1), idBTC1h: span(d, d+2000, 12), idETH1d: span(d, d+2000, 288),
				} {
					i := mustIndex(t, st, s)
					fs[i].candles = bars(st, i, cols...)
				}
			})
			if _, err := dp.Next(context.Background()); err != nil {
				t.Fatalf("first Next = %v", err)
			}

			within(t, "Close", dp.Close)
			for s, f := range fs {
				if n := f.closes.Load(); n != 1 {
					t.Errorf("provider %d closed %d times, want 1", s, n)
				}
			}
			if _, ok := <-dp.views; ok {
				t.Error("event channel not drained")
			}
			for s, done := range dp.errsDone {
				select {
				case <-done:
				default:
					t.Errorf("provider %d: error channel not drained", s)
				}
			}
			if _, err := dp.Next(context.Background()); !errors.Is(err, ErrClosed) {
				t.Errorf("Next after Close = %v; want ErrClosed", err)
			}

			dp.Close()
			for s, f := range fs {
				if n := f.closes.Load(); n != 1 {
					t.Errorf("second Close: provider %d closed %d times, want 1", s, n)
				}
			}
		})
	}

	t.Run("after the run ends", func(t *testing.T) {
		dp, fs := startDataPipeline(t, 4, quiet(), func(st *proto.Streams, fs []*fakeProvider) {
			for s := range fs {
				fs[s].candles = bars(st, s, span(d+288, d+576, st.All[s].Period)...)
			}
		})
		if frames := nextAll(t, dp, func(frame.View[proto.Candle]) {}); len(frames) == 0 {
			t.Fatal("no frames")
		}
		dp.Close()
		for s, f := range fs {
			if n := f.closes.Load(); n != 1 {
				t.Errorf("provider %d closed %d times, want 1", s, n)
			}
		}
	})
}

/*
TestDataPipelineStart covers Start: a provider failing to start closes the layer — the lanes
already running included, even one whose align stage waits on ring capacity — and leaves nothing for
Close; a layer starts once, and not after Close.
*/
func TestDataPipelineStart(t *testing.T) {
	st := table(testDirects())
	build := func(t *testing.T, fail func([]*fakeProvider)) (*DataPipeline, []*fakeProvider) {
		fs, provs := fakes(st)
		fail(fs)
		dp, err := New(st, provs, 20, quiet())
		if err != nil {
			t.Fatal(err)
		}
		return dp, fs
	}
	// direct streams in table order: BTCUSDT 1h, BTCUSDT 5m, ETHUSDT 1d
	s1h, s5m, s1d := mustIndex(t, st, idBTC1h), mustIndex(t, st, idBTC5m), mustIndex(t, st, idETH1d)

	t.Run("an Open failure", func(t *testing.T) {
		dp, fs := build(t, func(fs []*fakeProvider) { fs[s5m].openErr = errors.New("refused") })
		if err := dp.Start(); err == nil || !strings.Contains(err.Error(), idBTC5m) {
			t.Fatalf("Start = %v, want an error naming %s", err, idBTC5m)
		}
		closes := []int32{fs[0].closes.Load(), fs[1].closes.Load(), fs[2].closes.Load()}
		want := make([]int32, 3)
		want[s1h] = 1 // running before 5m failed
		if !slices.Equal(closes, want) {
			t.Fatalf("provider closes %v, want %v", closes, want)
		}
		if n := fs[s1d].opens.Load(); n != 0 {
			t.Errorf("1d provider opened %d times, want 0", n)
		}
		if _, err := dp.Next(context.Background()); !errors.Is(err, ErrClosed) {
			t.Errorf("Next = %v, want ErrClosed", err)
		}
		if err := dp.Start(); !errors.Is(err, ErrClosed) {
			t.Errorf("Start again = %v, want ErrClosed", err)
		}
		dp.Close()
		if again := []int32{fs[0].closes.Load(), fs[1].closes.Load(), fs[2].closes.Load()}; !slices.Equal(again, closes) {
			t.Errorf("Close touched providers: closes %v, want %v", again, closes)
		}
	})

	t.Run("an Open failure after a lane fills its ring", func(t *testing.T) {
		// readiness releases nothing while a lane never started, so only Close frees the 1h lane
		dp, fs := build(t, func(fs []*fakeProvider) {
			fs[s1h].candles = bars(st, s1h, span(day0, day0+12*1000, 12)...)
			fs[s5m].openErr, fs[s5m].delay = errors.New("refused"), 100*time.Millisecond
		})
		within(t, "Start", func() {
			if err := dp.Start(); err == nil {
				t.Error("Start succeeded")
			}
		})
		if n := fs[s1h].closes.Load(); n != 1 {
			t.Errorf("1h provider closed %d times, want 1", n)
		}
	})

	t.Run("once, and not after Close", func(t *testing.T) {
		dp, _ := build(t, func([]*fakeProvider) {})
		if err := dp.Start(); err != nil {
			t.Fatal(err)
		}
		if err := dp.Start(); err == nil {
			t.Error("second Start succeeded")
		}
		dp.Close()
		if err := dp.Start(); !errors.Is(err, ErrClosed) {
			t.Errorf("Start after Close = %v, want ErrClosed", err)
		}
	})
}

// lockedBuffer is a bytes.Buffer safe for the concurrent writes of the stages' loggers.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// TestDataPipelineProviderErrors covers provider errors: more than a provider's buffer holds are
// drained and each is logged with its stream, and the run completes.
func TestDataPipelineProviderErrors(t *testing.T) {
	const n = 25
	var out lockedBuffer
	dp, _ := startDataPipeline(t, 4, logger.NewLogger(logger.LoggerConfig{Level: "debug", Output: &out}),
		func(st *proto.Streams, fs []*fakeProvider) {
			s := mustIndex(t, st, idBTC5m)
			fs[s].candles = bars(st, s, span(day0, day0+100, 1)...)
			for range n {
				fs[s].errs = append(fs[s].errs, errors.New("bad record"))
			}
		})
	if frames := nextAll(t, dp, func(frame.View[proto.Candle]) {}); len(frames) == 0 {
		t.Fatal("no frames")
	}
	dp.Close()
	if got := strings.Count(out.buf.String(), "bad record"); got != n {
		t.Errorf("logged %d provider errors, want %d", got, n)
	}
	for line := range strings.Lines(out.buf.String()) {
		if strings.Contains(line, "bad record") && !strings.Contains(line, `"stream":"`+idBTC5m+`"`) {
			t.Fatalf("provider error without its stream: %s", line)
		}
	}
}

/*
TestDataPipelineSkew covers per-stream blocking through the layer with headroom 4: ten days of 5m,
1h and 1d bars, the 5m provider throttled, then the coarse ones. Both runs return the model's
frames, and every stream's legs and history are read at each frame while the align stages stage
ahead — meaningful under -race.
*/
func TestDataPipelineSkew(t *testing.T) {
	const d = day0
	st := table(testDirects())
	cols := map[int][]int64{
		mustIndex(t, st, idBTC5m): span(d+1, d+2880, 1),
		mustIndex(t, st, idBTC1h): span(d+12, d+2880, 12),
		mustIndex(t, st, idETH1d): span(d+288, d+2880, 288),
	}

	for _, slow := range [][]string{{idBTC5m}, {idBTC1h, idETH1d}} {
		dp, _ := startDataPipeline(t, 4, quiet(), func(st *proto.Streams, fs []*fakeProvider) {
			for s, cs := range cols {
				fs[s].candles = bars(st, s, cs...)
				fs[s].throttle = slices.Contains(slow, st.All[s].ID())
			}
		})
		dst := make([]proto.Candle, 0, 20)
		got := nextAll(t, dp, func(v frame.View[proto.Candle]) {
			for s := range st.All {
				v.Latest(s)
				dst, _ = v.Data(s, 20, dst)
			}
		})
		if want := model(dp.buf, cols); !slices.Equal(got, want) {
			t.Fatalf("slow %v: %d frames, want %d", slow, len(got), len(want))
		}
	}
}

/*
TestDataPipelineLongGap covers gaps longer than the ring through the layer with headroom 4: 100 5m
columns over a 25-slot ring and 54 1h bars over a 27-slot ring, each proven by its lane's next candle
and staged slot by slot as consumption frees the ring. With either lane throttled, the run returns
the model's frames, and every leg, direct and derived, carries the last Fresh candle across the gap.
*/
func TestDataPipelineLongGap(t *testing.T) {
	const d = day0
	st := table(testDirects())
	s5m, s1h, s1d := mustIndex(t, st, idBTC5m), mustIndex(t, st, idBTC1h), mustIndex(t, st, idETH1d)
	cols := map[int][]int64{
		s5m: slices.DeleteFunc(span(d, d+1440, 1), func(c int64) bool { return c >= d+100 && c < d+200 }),
		s1h: slices.DeleteFunc(span(d, d+1440, 12), func(c int64) bool { return c >= d+600 && c <= d+1236 }),
		s1d: span(d, d+1440, 288),
	}

	for _, slow := range []string{idBTC5m, idBTC1h} {
		dp, _ := startDataPipeline(t, 4, quiet(), func(st *proto.Streams, fs []*fakeProvider) {
			for s, cs := range cols {
				fs[s].candles = bars(st, s, cs...)
				fs[s].throttle = st.All[s].ID() == slow
			}
		})
		got := nextAll(t, dp, func(v frame.View[proto.Candle]) {
			for s, stream := range st.All {
				src := s
				if stream.Kind == proto.StreamDerived {
					src = stream.Source
				}
				want := expect(st, s, staged{fresh: cols[src], ended: true},
					func(x int64) proto.Candle { return bar(st, src, x) }, v.Col())
				if g := readLeg(v, s); !sameLeg(g, want) {
					t.Fatalf("slow %s, col d+%d, %s: %+v, want %+v", slow, v.Col()-d, stream.ID(), g, want)
				}
			}
		})
		if want := model(dp.buf, cols); !slices.Equal(got, want) {
			t.Fatalf("slow %s: %d frames, want %d", slow, len(got), len(want))
		}
	}
}

/*
TestDataPipelineReference compares rolling 1h and 1d legs over BTCUSDT 5m with the direct 1h and 1d
bars of the reference dataset — all of 2024, agreeing exactly in decimal — over four months sampled
at random each run. Every hour and day of the sample is compared: timestamps and OHLC exactly,
volume within 1e-9 relative. Rolling 1d over 5m equals rolling 1d over the rolling 1h, so a 1h → 1d
derivation's match follows. Skipped without data/binance/BTCUSDT.
*/
func TestDataPipelineReference(t *testing.T) {
	sample := datatest.Reference(t, proto.Timeframe5m, proto.Timeframe1h, proto.Timeframe1d)

	directs := []directStream{
		direct("BTCUSDT", proto.Timeframe5m, "btc_5m", proto.Timeframe1h, proto.Timeframe1d),
		direct("BTCUSDT", proto.Timeframe1h, "btc_1h"),
		direct("BTCUSDT", proto.Timeframe1d, "btc_1d"),
	}
	st := table(directs)
	provs := make([]proto.DataProvider, st.Directs)
	for i := range provs {
		provs[i] = sample.Provider(t)
	}

	dp, err := New(st, provs, 1, quiet())
	if err != nil {
		t.Fatal(err)
	}
	if err := dp.Start(); err != nil {
		t.Fatal(err)
	}
	defer dp.Close()

	pairs := []struct {
		direct, rolling string
		seen            int
	}{
		{"BTCUSDT:1h:btc_1h", idRoll1h, 0},
		{"BTCUSDT:1d:btc_1d", idRoll1dOf5m, 0},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for {
		v, err := dp.Next(ctx)
		if errors.Is(err, ErrDone) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for i := range pairs {
			p := &pairs[i]
			dc, state, age := v.Latest(mustIndex(t, st, p.direct))
			if state != frame.Fresh || age != 0 {
				continue
			}
			want := leg{c: dc, state: frame.Fresh}
			if got := readLeg(v, mustIndex(t, st, p.rolling)); !sameLeg(got, want) {
				t.Fatalf("%s: %s %+v,\nwant %+v", time.UnixMilli(v.Boundary()).UTC(), p.rolling, got, want)
			}
			p.seen++
		}
	}

	days := int(sample.End.Sub(sample.Start).Hours() / 24)
	if pairs[0].seen != 24*days || pairs[1].seen != days {
		t.Errorf("compared %d hours and %d days, want %d and %d", pairs[0].seen, pairs[1].seen, 24*days, days)
	}
}
