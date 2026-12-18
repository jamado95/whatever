# Architecture Overview 

The core of this project is a live trading engine which is essentially a golang data processing pipeline with event-driven interactions between internal protocol modules. Protocols modules are further described at a high-level at `docs/Protocol.md`.

Processing speed and paralelization are core primitives in this project's development. It must support hundreds (or even thousands) of concurrent data streams internally so as to, for example, develop trading signals based on correlated assets, and manage multi-asset portfolios.

The project also includes a backtesting pipeline. This pipeline is comprised of statistical models and visualisation tools to assess the viability of trading strategies.

## Trading Engine

Entry Point
- /cmd/main.go

Core Architecture
- internal/domains: domain logic (execution, market, monitor, features, provider, risk)
  - internal/domains/features: the feature types on the feature contract (`sma`, `ema`, `rsi`,
    `vwap`, `engulfing_candle`, `returns`, `zscore` and `corr`), registered in `Features`
  - internal/domains/universe: universe types, registered in `Universes`; `rules` selects streams
    and pairs by filters, references and pairings
- internal/engine: orchestration (backtesting, logging); `data_logger`, the one engine, and its
  pacer block (`unpaced` or `fixed`, a `timing.Pacer`); `DataLogger.Describe`, the run manifest,
  pure, with the config it was built from (`_config`): options, stream table, universes and `Graph.Describe`
  - internal/engine/data: the data layer — `DataPipeline` is the data layer's pipeline over
    the stream table the composition root injects: FrameBuffer (a `frame.Buffer[proto.Candle]`),
    per-stream lanes (provider, normalise, align), readiness joined with pipe.FanIn, and rolling
    aggregation; API `New` (the stream table, providers initialised by the engine), `Start`, `Next`
    (frames as `frame.View`s), `Close`, as built per `docs/plans/data-layer-v2`
  - internal/engine/data/datatest: samples the reference dataset, per symbol and timeframe, for
    reference tests
  - internal/engine/features: the feature engine — `Expand`, turning the composition root's specs
    (one per configured variant) and resolved universes into the feature graph; a typed result ring
    per composed ID and coordinate, one candle copy per stream that nodes read through
    `Input.Last`, and a copy per stream of each dependency's results whose history its dependents
    read, refilled when it fires with a value and read through `Input.Data` when it has no gap;
    `New`, allocating them, building one schedule per due pattern and warning above 1 GiB; `Step`,
    running a frame serially and handing consumers its `feature.FeaturesView`, as built per
    `docs/plans/features-layer-v2`; `Graph.Describe`, each composed ID's type, value type,
    dependencies and coordinates by stream ID
- internal/flow: data-flow primitives — pipe (generic combinators, `FanIn`), timing (`Pacer`: a frame's
  release, unpaced or at a fixed interval)
- internal/protocol: the types layers exchange, each with its own invariants: domain interfaces,
  the stream table (`Streams`: one entry per direct subscription and derived window, built once by
  the composition root; a stream's index in it is its index in every layer), and universes
  (`Universe`: a set of streams and pairs over the stream table — `Streams`, the table by pointer;
  `Index`, its streams' indices; `Pairs` — filled by a universe type, checked by `Validate`), the
  exporter's contract (`Exporter`, exporting a `Row` per stream update — its subscription, candle
  and feature results, pair results keyed by the other stream's ID; `Manifest`, the run's manifest
  handed to it before the run), and the run manifest
  (`Manifest`: the config as loaded and the engine's description, plain data naming streams and
  features by ID; `docs/plans/ui/stage-0a-describe.md`)
  - internal/protocol/frame: generic rings and buffers, and the read-only views pinned at a frame
    that layers hand each other and consumers; `Data` reads history, returning the bars it walked
    beside the `Fresh` values; `Buffer.LatestAny`, the one read without the value type
  - internal/protocol/feature: the feature contract — `Feature` (what a factory configures: `ID`,
    `Lookback`, `Pair`, `Deps`, `Bind`) and `Bind[T]`, which takes a node's `Input[T]` handles from a
    `Binder` and returns the node, a function computing its value; `Cell` and `Copy`, a dependency's
    view and the engine's copies of its results, which dependents bind to; `Feature.Validate` checks
    what the contract requires of any variant; `Spec`, one configured variant the composition root
    hands the engine; `FeaturesView`, the feature layer at a frame that consumers read results through,
    valid until the next `Step`: `ViewOf` for stream results and `PairViewOf` for pair results, which
    `Results` holds apart, and `StreamResults` and `LatestAny` for readers that do not know the value
    type, as an exporter, with `PairResults`, `PairsOf` and `PairLatestAny` for pair results; the
    pair table, `PairTable`, holds each stream's pairs, each other end and the pair's ring entry.
    Holds no buffer of its own: results live in the feature engine, whose
    buffers a `FeaturesView` pins
- internal/registry: registers all internal component factories; `Runnable` is an engine: `Run`,
  `Close`, and `Describe`, its manifest; `Features` holds the feature
  contract's factories by base ID; `Universes` holds the universe types; `Exporters` the exporters

Design Rules
- Domains contain business logic only
- Dependency injection using a factory registry
  - Backtesting strat param optimisation needs many instances (how to handle TBD)
- Engine wires domains together
- Protocol holds the types layers exchange: contracts, and value types holding their own
  invariants (`Validate`, validating `UnmarshalJSON`). Implementations live in domains, which fill
  in protocol values rather than embed protocol types
- A value type is built by its constructor, `NewX`, returning the value with its `Validate` errors.
  Config parses the file; the composition root builds every block from it: value types
  (subscriptions) by their constructors, components by registry factories, validating the protocol
  value a factory returns (`feature.Feature`, `Universe`). It injects resolved instances as `_`
  options (`config.DepPrefix`): the stream table into universe factories as `_streams`, and a feature
  entry's resolved universe into its factory as `_universe`
- `cmd` and `config` reach the core only through protocol and the registry; the core imports
  `config` only for the factory helpers
- `internal/protocol` and its subpackages import nothing outside `internal/protocol`
- `flow/pipe` is the primary data/control flow mechanism
  - Pipeline stages follow `pipe.Stage`: a stage owns its goroutine and closes its output when its
    input closes. Channel hops only where parallelism or blocking needs them; steps
    within one goroutine are plain function calls.
- Factories must not perform I/O. Construction is inert; all I/O belongs in `Init()`. This is what
  makes `--validate-only` a genuine dry run.
- Each component declares a config struct beside its factory and decodes into it with
  `config.Decode`. That struct is the component's config schema: unknown keys, wrong types and
  invalid enum values are startup errors. See `docs/discussions/config.md`.

Engines
- focus on log/backtesting engines
- meant for live strategy execution

Utilities
- /scripts: helpers for data retrieval and data visualization 
- /data: data exports and downloaded historical market data

Constraints
- Prefer localized changes
- Avoid cross-domain refactors unless requested
- Do not modify protocol unless explicitly planned and asked for


## Backtesting

A rough idea of this piece can be found at `docs/Backtesting.md`

This piece is still in planning and under development.
It should live in a separate module, cleanly separated from the trading engine core.


## Exporter

An exported layer is meant to interface between the core trading engine and the backtesting pipeline. Its goal is to feed data and signals produced  by the trading engine to either visualisation scripts or the backtesting pipeline. 

Currently, this exported logic lives in `internal/domains/exporter` and was planned under `docs/plans/data-viz-exporter.md`. `data_logger` exports a `Row` per stream update through `Exporter` (`docs/plans/features-layer-v2/stage-11-pair-export.md`). The engine hands its exporter the run's manifest before `Init`; the `jsonl` exporter writes it beside the rows, under their base name (`docs/plans/ui/stage-0b-run-manifest.md`).

This layer is fully open to expansion, deep design refactoring and further development.

## UI

`ui/` is a TypeScript SPA (Vite, React, Tailwind, shadcn/ui), its own pnpm package, planned under
`docs/plans/ui/main.md`. It reads what the engine and the backtesting pipeline write — exports, run
manifests, studies — through its own read-only local server; it shares no code with them, and
nothing outside `ui/` imports from it. Three views: Data (the engine's exports), Studies (the
backtesting pipeline's results) and Config (a run's config and what the engine built from it).
The server is a Vite plugin (`ui/server`) serving `data/exports/` at `/api/runs`, for `vite dev` and
`vite preview` alike. A web worker fetches a run and parses its rows and manifest (`ui/src/parsers`)
into per-stream `Float64Array` columns (`ui/src/model`), which the views read; feature semantics
come from the manifest, presentation from the registry in `ui/src/features`
(`docs/plans/ui/stage-2-runs.md`). The Data view charts one stream at a time with
`lightweight-charts`: the view builds a chart spec from the stream's columns and the registry, and
the wrapper in `ui/src/charts` draws it. A bar is drawn at its end, its close rounded up to the
second, the boundary the engine assigns the close to (`docs/plans/ui/stage-3-chart.md`). A rolling
stream is drawn as lines of every update, or as candles of its closed bars, those ending on its
timeframe (`docs/plans/ui/stage-4-row-series.md`). Commands: `docs/Commands.md` § UI.
