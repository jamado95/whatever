# Strategy Layer

## Topic

Strategy modules consume featured market data, apply trading logic, and emit `Signal`s — statements of trade *intent*, not orders. Strategies may hold internal state where memory between data points is required. Multiple strategies run concurrently and their signals are merged before reaching risk management.

Objective of this discussion: define the intent/order boundary, record why strategies are allowed mutable state when features are not, and settle the input contract, reopened on the feature layer's `FeaturesView`.

## Current Understanding

### Contract

No strategy contract exists. `docs/plans/v1-retirement.md` deleted `proto.Strategy` —
`Init(<-chan *SyncEventV2) → Streams() → Start() → Close()`, reading the v1 synchronizer's output —
with `reg.Strategies`, `internal/domains/strategy` and the `strategies` config blocks (now unknown
fields). Its one implementation, `buy_the_dip`, sat behind `//go:build wip`, took
`<-chan MarketData` and never compiled against it. What remains is `Signal`
(`internal/protocol/strategy.go`):

```go
type Signal struct {
	Symbol    string
	Side      Side
	Timestamp int64
	ExpiresAt int64
	Source    string
	Metadata  map[string]any
}
```

`Signal` carries **no size, no price and no order type**. Sizing, pricing and netting are risk
management's responsibility (see [[risk-management]]). `Source` is the emitting strategy's instance ID, so downstream layers can attribute and weight signals. `Metadata` is a free-form escape hatch for strategy-specific context (`buy_the_dip` put trend maturity and pullback depth there).

### Lessons from `buy_the_dip`

It detected an uptrend, waited for a pullback of `PullbackPercent` from the recent high and emitted
a buy, grading trend maturity `NoTrend → EarlyTrend → ConfirmedTrend → MatureTrend` from
consecutive higher closes and counts of higher highs and lows. Its review found a swing-high
detection that never fired, a `Side` case mismatch (`"BUY"` against `proto.Buy == "buy"`), options
it ignored, and swing detection and indicators computed inline from `MarketData`, duplicating the
(also broken) `swing_highlow` feature. The last are symptoms of the interface gap, not of sloppiness:
with no way to receive features, a strategy recomputes them. Swing detection belongs in the feature
layer.

## Decisions

- **Signals are intent, not orders.** A strategy says "I want to be long BTCUSDT now", never how much
  or at what price. Sizing needs portfolio-wide state a strategy cannot see — see
  [[risk-management]].
- **Strategies may hold mutable state**, unlike features ([[features]]). Strategy logic is
  path-dependent, and forcing it through a shared window would push strategy state into features.
  Cost: strategies are not trivially reproducible and need reset semantics for backtesting.
- **Strategies are per-instance identified**, so concurrent instances with different parameters stay
  distinguishable in signal attribution — a prerequisite for parameter sweeps.
- **Signals carry an expiry**, letting risk discard stale intent. Nothing consumes it yet.
- **No strategy contract until one is built on the feature layer.** The v1 contract read the v1
  synchronizer's `SyncEventV2` and went with it (`docs/plans/v1-retirement.md`).

## Solution

Nothing implemented. The contract on `<-chan *SyncEventV2` ([[multi-subscription]] §5) was decided,
never implemented, and deleted with its input. A strategy now reads the feature layer:
`feature.FeaturesView`, valid until the next `Step`, holds every stream's results at the frame, read by
composed ID through `ViewOf[T]` and `PairViewOf[T]` ([[features]] § Feature buffer). The options
weighed for the v1 contract, recast on it:

- **Declared feature dependencies, like features have.** A strategy declares the composed IDs it
  reads; the engine validates them against the feature graph at construction, so a missing `ema_20_s2`
  fails before the first frame, and the strategy's inputs are self-documenting. More interface
  surface.
- **Resolved on first read.** A strategy resolves its IDs with `ViewOf[T]` itself; a missing ID or a
  wrong type is a runtime miss.
- **Typed per-strategy input structs**, built by the engine from the view. Compile-time safety, but
  codegen or heavy boilerplate, and the engine coupled to individual strategies.

**Multi-symbol** carries over: one strategy instance reads many streams and keys its state by stream;
a `FeaturesView` already holds every stream at the frame.

## Open Questions

- **The input contract on `FeaturesView`** (reopened): run synchronously after `Step`, as the exporter
  is, or on a goroutine of its own fed frames; whether a strategy declares the composed IDs it reads
  (options above); how it reads a struct result ([[features]] Open Questions).
- Should `Signal` carry a confidence / strength scalar so risk management can size proportionally, or is that leaking sizing concerns back into the strategy?
- Should `Side` be extended (close, reduce, flat) or is exit intent expressed as an opposite-side signal? Currently there is no way for a strategy to say "close my position" distinct from "open the opposite".
- Reset semantics for backtesting: walk-forward re-optimisation needs strategies re-instantiated or reset between windows. Does a strategy need `Reset()`, or is construction-per-window sufficient?
- Should strategies see fills / positions, or is the strategy strictly feed-forward? Feed-forward is cleaner but prevents position-aware logic (e.g. pyramiding, scaling out).

## WIP

- No strategy exists: the contract, `reg.Strategies`, `internal/domains/strategy` (`buy_the_dip`) and
  the `strategies` config blocks were deleted — `docs/plans/v1-retirement.md`. `Signal` stays.
- Recommended order: the input contract on `FeaturesView` → swing detection as a feature in
  [[features]] → a first strategy against it, stepped by an engine after the feature engine.

## Resources

- `internal/protocol/strategy.go` (`Signal`), `internal/protocol/feature/` (`FeaturesView`)
- `docs/Protocol.md` § Strategy layer
- Related: [[features]] (input), [[risk-management]] (consumer), [[engine]] (wiring),
  [[multi-subscription]] (the v1 input contract §5, sub declaration §3)
