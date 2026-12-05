# Stage 11 — pair export (features layer v2, iteration 3)

## Context

[main.md](main.md) stage 11, the last stage of iteration 3. `data_logger_v2` computes pair results
but does not export them. Its records come from the `Exporter` it shares with `data_logger`, one per
stream update: `symbol`, `timeframe`, the candle and the stream results, flat. A record does not name
its stream, so a rolling 1h and a direct 1h of one symbol export identical `symbol` / `timeframe`
([data-layer-v2.md](../../discussions/data-layer-v2.md) § Open Questions, *Exporter*).

Agreed on 2026-12-04:

- `data_logger_v2` exports through its own exporter. `data_logger` and its `Exporter` stay as they
  are.
- The exported unit is a **row**: one stream's update with what the engine computed for it. Today
  that is the stream, the candle and its feature results, pair results included. Strategy signals and
  other sections are added to the row later, not in this stage.
- A pair feature is a feature like any other in the row, under `features`. A stream may sit in several
  pairs of one ID, so its value is an object from each pair's other stream ID to that pair's value.
  A consumer looks the other stream up directly.
- `FeaturesView` gains untyped pair reads that mirror the stream ones. Today an exporter cannot list
  pair IDs: they sit behind the view's unexported field, and `PairViewOf` needs the ID and value type
  up front.
- `scripts/plot_market_data.py` may break on the new rows. Adapting it is separate work.

```
fe.Step ─▶ FeaturesView ─▶ data_logger_v2 fills a Row per updated stream ─▶ ExporterV2.Export(row)
             StreamResults / LatestAny                → row.Features[ID]
             PairsOf(s) / PairResults / PairLatestAny → row.Features[pair ID][other stream ID]
```

A row of `BTCUSDT:1h:btcusdt_1h` in JSONL:

```json
{"stream": "BTCUSDT:1h:btcusdt_1h", "symbol": "BTCUSDT", "timeframe": "1h",
 "timestamp": 1704423599999,
 "open": 44100.1, "high": 44210.0, "low": 44050.2, "close": 44180.5, "volume": 812.3,
 "features": {"returns_1": {"simple": 0.0018, "log": 0.0018}, "zscore_50-rsi_14": 0.81,
              "corr_100-returns_1": {"ETHUSDT:1h:ethusdt_1h": 0.87,
                                     "BTCUSDT:1h:derived_BTCUSDT:5m:btcusdt_5m": 1}}}
```

The plan, with the decisions it records in [main.md](main.md) and
[data-layer-v2.md](../../discussions/data-layer-v2.md), is committed before step 1. The stage is then
implemented in three steps, in order. Each step is a review checkpoint. Its changes stay unstaged for
review and are committed once approved, and the next step starts from that commit. Every step leaves
the tree building, tested and `make check` clean.

| Step | Adds | Commit |
|---|---|---|
| 1 | The pair table kept by stream; untyped pair reads on `FeaturesView` | `feat(feature): read pair results untyped` |
| 2 | `proto.Row`, `proto.ExporterV2`, `reg.ExportersV2`, the JSONL exporter v2, and the composition root building it | `feat(exporter): add row exporter v2` |
| 3 | `data_logger_v2` exporting rows with pair results; its config over BTCUSDT and ETHUSDT; the stage's documentation | `feat(engine): export pair results from data_logger_v2` |

## Decisions

- **A row is the export's unit, and new sections become new fields.**
  - `proto.Row{Sub, Candle, Features}`. `Sub` is the stream's subscription: the record
    writes its ID as `stream`, and keeps `symbol` and `timeframe` for consumers indexing by them. A
    derived stream's `timeframe` is its window's.
  - The engine fills the row and reuses it, so a row is valid only during `Export`, as the feature
    map is today.
  - Strategy signals and other sections are added later as fields of `Row` and sections of the
    record. Neither the interface nor the existing sections change.
- **`ExporterV2` sits beside `Exporter`.** `ID`, `Init`, `Export(Row)`, `Close`. `data_logger_v2`
  runs only an `ExporterV2`, and `data_logger` only an `Exporter`.
- **Same type name, new registry,** as with the features in `reg.Features` and `reg.FeatureTypes`.
  - `reg.ExportersV2` holds `jsonl` beside `reg.Exporters`'s.
  - The composition root builds the engine's exporter from each registry that holds its type. It
    injects `_exporter` and `_exporterv2`, and each engine reads its own. An unused exporter is never
    initialised, so it opens no file.
  - A type in neither registry is `not registered`. An option error is reported once, from the first
    build.
  - `data_logger_v2`'s factory rejects an `_exporter` without an `_exporterv2`, naming the type, so
    `--validate-only` reports an exporter with no v2 form. Today every type has both forms.
- **The JSONL exporter v2 is its own type.**
  - `JSONLExporterV2` is in `internal/domains/exporter/jsonl_exporter_v2.go`, and takes the same
    options as v1 (`output_dir`).
  - It copies v1's file lifecycle: a temp file, renamed on `Close`. v1 is not touched, and the copy
    retires with it.
  - Each row is one line. Its sections come in a fixed order: `stream`, `symbol`, `timeframe`,
    `timestamp` (the candle's `CloseTs`), `open`, `high`, `low`, `close`, `volume`, `features`.
  - `features` is always present, `{}` when empty, so every row has one shape.
  - The file is named `<engine>_<start>_<end>.jsonl`, for example
    `data_logger_v2_<start>_<end>.jsonl`. It drops v1's `multi_multi_` prefix, a leftover of
    single-subscription runs.
- **A pair result is a feature keyed by the other stream, in both ends' rows.**
  - `row.Features[id]` for a pair composed ID is a `map[string]any` from the other stream's ID to
    that pair's value `Fresh` at the column.
  - A pair steps at its ends' larger period, where both ends are due. A pair value that is `Fresh` at
    age 0 therefore lands in two rows, one per end, and nowhere else.
  - The other stream appears only when the pair's value is `Fresh` at the column, and the ID only
    with at least one pair. This is the stream results' rule: a `Gap` carries an earlier value.
  - The value's shape does not tell a pair feature from a struct value such as `returns_1`'s: both
    are objects. Consumers know which types are pair features. Composed IDs are unique across stream
    and pair results, as a type is either a pair feature or not.
- **Pair reads mirror stream reads on `FeaturesView`.**
  - `PairResults()` returns the pair composed IDs, sorted.
  - `PairLatestAny(id, entry)` reads one pair result without its type.
  - `PairsOf(s)` returns stream `s`'s pairs: each other end's stream index and the pair's ring entry,
    other ends ascending.
  - A row reads only the stream's own pairs. It does not scan every stream with `Pair(a, b)`, which
    would cost O(N²) lookups per frame.
- **The pair table is kept by stream.** `feature.PairTable`, each stream's pairs with their other end
  and ring entry, replaces the `(a, b) → entry` map in the graph and in `feature.Results`. `Pair(a, b)` and the
  graph's ring lookup search `a`'s pairs; `Len` counts the pairs. The table is built once, at
  expansion, and the engine hands the same one to consumers.
- **`data_logger_v2` builds its rows without per-row maps.**
  - It keeps one `Row`, plus one map per pair ID, cleared before each export.
  - The stream IDs are computed once, and the frame log's `updated` reads them too.
  - Allocation on the export path is not measured: `LatestAny` boxing already allocates.
- **The config runs the three types over BTCUSDT and ETHUSDT.**
  - Each symbol has 5m deriving a rolling 1h, 1h deriving a rolling 1d, and a direct 1d, from the
    2024-01 `binance_csv` files.
  - `rsi` is enabled because `zscore` reads it. `returns` (1), `zscore` (50) and `corr` (100) are
    added.
  - `corr` runs on a universe `same_bar` with two rules, `{"pairs": "*", "timeframe": ["5m"]}` and
    `{"pairs": "*", "timeframe": ["1h"]}`. That gives 1 pair at 5m and 6 at 1h, direct and rolling,
    same-symbol pairs included. Every pair shares one bar length, as `corr` requires.
  - 1d is left out of `corr`: a month's file holds 31 daily bars, fewer than `corr`'s 100.
  - BTCUSDT's direct 1h and its rolling 1h read the same hourly returns, so their `corr` is about 1.
    This gives the run a check by eye.

## Step 1 — untyped pair reads

### Changes — `internal/protocol/feature/view.go`

```go
type Results struct {
	Streams map[string]any
	Pairs   map[string]any
	IDs     []string  // Streams' keys, sorted
	PairIDs []string  // Pairs' keys, sorted
	Table   PairTable // the pair table, by stream; replaces the (a, b) → entry map
}

// Pair is one of a stream's pairs: its other end, and its ring in pair results.
type Pair struct {
	Stream    int // the other end's index in the stream table
	RingEntry int // the pair's ring in every pair result's buffer
}

// PairTable holds each stream's pairs, other ends ascending, every pair listed at both ends. Pairs are
// numbered in (a, b) order, a < b.
type PairTable [][]Pair

// RingEntry returns the pair (a, b)'s ring entry, in either order: a binary search of a's pairs.
func (t PairTable) RingEntry(a, b int) (int, bool)

// Len returns the number of pairs.
func (t PairTable) Len() int

// PairResults returns the pair composed IDs, sorted: shared, never written.
func (v FeaturesView) PairResults() []string

// PairsOf returns stream s's pairs, other ends ascending: shared, never written.
func (v FeaturesView) PairsOf(s int) []Pair

// PairLatestAny returns pair result id's Latest at pair entry i with the value as any, or false when
// id is not a pair result. For readers that do not know the value type; boxing may allocate.
func (v FeaturesView) PairLatestAny(id string, i int) (any, frame.State, int, bool)
```

- `LatestAny` and `PairLatestAny` share one unexported helper over a results map.
- `Pair(a, b)` returns `Table.RingEntry(a, b)`.

### Changes — `internal/engine/features`

- `graph.go`:
  - `Graph.pairs` is a `feature.PairTable`;
  - `pairTable` numbers the sorted pairs as before and appends each to both ends' lists, which come
    out ascending;
  - `ring` takes a pair's entry from `RingEntry`, and `shapes` sizes pair columns with `Len`.
- `engine.go`: `index` hands `g.pairs` to `Results.Table` and fills `PairIDs`, sorted.

### Tests

- **`internal/protocol/feature/view_test.go`**:
  - `TestFeaturesView` builds its `Results` with a `PairTable`; `Pair` behaves as before;
  - **`TestFeaturesViewPairs`** (new), over four streams, with pairs `(0, 1)` and `(1, 2)` and two
    pair IDs:
    - `PairResults` is the IDs, sorted;
    - `PairsOf(1)` is both pairs, ascending; `PairsOf(0)` is one;
    - `Len` is 2, and `Pair` finds a pair in either order;
  - a stream in no pair has none;
  - `PairLatestAny` equals `PairViewOf[float64]`'s `Latest` at each entry, in value, state and age;
  - an unknown ID, and a stream ID, read false. Stream and pair results stay apart.
- **`internal/engine/features/engine_test.go`**: `TestEnginePairs` also checks the view's
  `PairResults` and `PairsOf` at every stream.
- **`expand_test.go`**: `TestExpandPlacement` compares the graph's `PairTable`.
- **`step_test.go`**: pair rings found through `ring`.

### Acceptance

- `go test -race ./internal/protocol/... ./internal/engine/features/` passes; `make check` clean.
- `TestEngineAllocations` unchanged: `Step` allocates nothing.

## Step 2 — the row exporter

### Changes — `internal/protocol/exporter.go`

```go
/*
Row is one exported record: a stream's update at a frame and what the engine computed for it there.
The engine fills and reuses it, so it is valid only during Export: an exporter copies what it keeps.
New sections, as strategy signals, are added as fields.
*/
type Row struct {
	Sub      Subscription              // the stream's: its ID, symbol and timeframe
	Candle   Candle                    // its update at the frame
	Features map[string]any // its results Fresh at the column, by composed ID; a pair result's value is
	// a map[string]any from the other stream's ID to that pair's value
}

// ExporterV2 writes rows out of the engine: data_logger_v2's exporter, beside data_logger's Exporter.
type ExporterV2 interface {
	ID() string
	Init() error
	Export(row Row) error
	Close() error
}
```

### Changes — `internal/registry/registry.go`

- `ExportersV2 = &registry[proto.ExporterV2]{...}`, beside `Exporters`.

### Changes — `internal/domains/exporter/jsonl_exporter_v2.go` (new)

- `init` registers `JSONLExporterID` in `reg.ExportersV2`. The factory decodes `JSONLExporterConfig`
  and takes `_engine`.
- `JSONLExporterV2` has v1's `Init` and `Close`, the file named `<engine>_<start>_<end>.jsonl`.
- `Export` encodes the row through an unexported struct whose field order is the record's:

  ```go
  type rowRecord struct {
  	Stream    string         `json:"stream"`
  	Symbol    string         `json:"symbol"`
  	Timeframe string         `json:"timeframe"`
  	Timestamp int64          `json:"timestamp"`
  	Open      float64        `json:"open"`
  	High      float64        `json:"high"`
  	Low       float64        `json:"low"`
  	Close     float64        `json:"close"`
  	Volume    float64        `json:"volume"`
  	Features  map[string]any `json:"features"`
  }
  ```

  - A nil `Features` is written `{}`.
  - `stream` is `Sub.ID()`; the candle fields' types follow `proto.Candle`.

### Changes — `cmd`

- `instantiate.go`:
  - `components.exporterV2 proto.ExporterV2`, nil when absent or disabled;
  - `addExporter` builds from each registry holding the type, `reg.Exporters` first, and returns the
    first error;
  - `not registered` is returned only when neither registry holds the type.
- `wire.go`: `_exporterv2` is injected when built.

### Tests

- **`internal/domains/exporter/jsonl_exporter_v2_test.go`** (new), **`TestJSONLExporterV2`**:
  - after `Init`, two `Export`s and `Close`, the output directory holds one file,
    `<engine>_<first close>_<last close>.jsonl`;
  - each line decodes to its row: the sections in order, a `Returns`-like struct value encoded as an
    object, and a pair feature's object keyed by the other stream;
  - a row with nil `Features` writes `features` as `{}`;
  - clearing a row's maps after `Export` leaves the file unchanged;
  - `Export` before `Init` is an error.
- **`cmd/instantiate_test.go`**:
  - **`TestInstantiateExporters`** (new): `jsonl` builds both exporters, and a disabled block builds
    neither;
  - `TestInstantiateExporterFailure`: an option error is reported once.
- **`cmd/wire_test.go`**: `_exporterv2` is injected beside `_exporter`.

### Acceptance

- `go test -race ./internal/domains/exporter/ ./cmd/` passes; `make check` clean.
- Behaviour unchanged: no engine reads `_exporterv2` yet.

## Step 3 — `data_logger_v2` rows

### Changes — `internal/engine/data_logger_v2.go`

- The factory:
  - reads `_exporterv2` (`config.OptDep[proto.ExporterV2]`);
  - when `_exporter` is set and `_exporterv2` is not, returns
    `exporter %q has no v2 form, which data_logger_v2 runs`;
  - `DataLoggerV2.exporter` is a `proto.ExporterV2`.
- `consume`:
  - computes the stream IDs once, for the pair keys;
  - keeps one `proto.Row` with its `Features` map, and one map per pair ID, allocated at first
    use;
  - for each stream updated at its column, fills `Sub`, `Candle` and the stream results in
    `Features` as today;
  - clears each pair ID's map, then, for each `Pair` of `fv.PairsOf(s)` and each pair ID `Fresh` at
    age 0 at its `RingEntry`, sets the value under the other stream's ID;
  - sets each non-empty map in `Features` under its pair ID;
  - `updated` takes the precomputed IDs.
- Comments: the type's and `consume`'s comments describe rows with pair results.

### Changes — `configs/data_logger_v2.json`

- Providers and subscriptions for ETHUSDT, the same shape as BTCUSDT's, from
  `./data/binance/ETHUSDT/ETHUSDT-<tf>-2024-01.csv`.
- `rsi` enabled; `returns` (`period` 1), `zscore` (`period` 50) and `corr` (`period` 100,
  `"universe": "same_bar"`) added.
- `universes`: `same_bar`, as in the Decisions.

### Changes — comments only

- `internal/engine/features/bench_test.go`: `benchVariants` are the enabled variants of stage 7's
  `configs/data_logger_v2.json`, which the stage 7 and stage 9 numbers measured.

### Tests

- **`internal/engine/data_logger_v2_test.go`**:
  - `recordingExporter` implements `ExporterV2` and keeps a copy of each row, nested maps included.
    `newTestDataLoggerV2` takes an `ExporterV2`;
  - `TestDataLoggerV2Factory`: an `_exporter` without an `_exporterv2` is an error naming the type;
  - `TestDataLoggerV2Exports`, changed. It asserted that no record carries the pair feature, and pair
    results are now exported by design:
    - rows are found by `row.Sub.ID()`;
    - every `spread` value fired appears in exactly two rows, its ends', under `features["spread"]`
      keyed by each other's ID. The rows' `spread` entries number twice `fired`;
    - each entry equals the spread of the two ends' closes at that row's column;
    - the 5m stream's rows carry the rolling 1h stream at every column both update, and the direct
      1h stream only at hour closes;
    - rows of the 10:00 gap column carry no 5m stream under `spread`;
    - rows carry `sma_3`, `returns_1` and `spread` only, with stream results unchanged.
  - The other `data_logger_v2` tests take the new exporter unchanged in intent.

### Documentation

- [main.md](main.md):
  - stage 11 marked implemented; Structure likewise;
  - iteration 3 complete;
  - Targeted updates: the stage 11 items done.
- [features.md](../../discussions/features.md):
  - § Feature layer, *Untyped reads for exporters*: `PairResults`, `PairsOf` and `PairLatestAny`;
  - Implementations: pair results exported by `data_logger_v2`;
  - WIP: stage 11, iteration 3 complete;
  - Solution: this stage.
- [data-layer-v2.md](../../discussions/data-layer-v2.md): WIP, rows carry the stream ID (stage 11).
- `docs/Architecture.md`:
  - `internal/protocol`: `Row` and `ExporterV2`;
  - `internal/protocol/feature`: the pair reads;
  - `internal/registry`: `ExportersV2`;
  - § Exporter: `data_logger_v2` exports rows through `ExporterV2`; `data_logger` keeps `Exporter`.
- `docs/Commands.md`, § Data layer v2 run:
  - both symbols and the three new types;
  - the row shape;
  - the file name `data_logger_v2_<start>_<end>.jsonl`;
  - the ambiguity note dropped;
  - `scripts/plot_market_data.py` does not read v2 rows yet.
- `configs/README.md`:
  - `data_logger_v2`'s export, its row, and pair features keyed by the other stream;
  - the `same_bar` universe as an example of pairing by bar length.

### Acceptance

- `go test -race ./internal/protocol/... ./internal/domains/featuresv2/ ./internal/engine/... ./cmd/`
  passes; `make check` clean.
- `make validate` valid for `configs/data_logger_v2.json` and `configs/data_logger.json`.
- `make run` writes `data/exports/data_logger_v2_<start>_<end>.jsonl`:
  - every row has `stream`, `symbol`, `timeframe`, the candle and `features`;
  - after warm-up, rows of the 7 pairs' streams carry `corr_100-returns_1` keyed by each other stream's
    ID, the same value in both ends' rows at a column;
  - `BTCUSDT:1h:btcusdt_1h` and its rolling 1h correlate at about 1;
  - `data_logger` behaves as before.
- Stage acceptance ([main.md](main.md)): `data_logger_v2` exports pair results, and its config runs
  `returns`, `zscore` and `corr` over BTCUSDT and ETHUSDT.

## Documentation recorded at planning

Committed with this plan, before step 1:

- [main.md](main.md):
  - Structure: `stage-11-pair-export.md` planned;
  - Decisions taken by this plan, *`data_logger_v2` only*: stage 11 adds `ExporterV2` beside
    `Exporter`; `data_logger` keeps its `Exporter`;
  - iteration 3's decisions: `data_logger_v2` exports rows through its own exporter, pair results
    under `features` keyed by the other stream;
  - stage 11's section: touches, acceptance and this plan;
  - Open items: the pair record's shape, and whether every record carries its stream ID, resolved;
  - Targeted updates: `docs/Architecture.md`'s `Row`, `ExporterV2`, `ExportersV2` and pair reads.
- [data-layer-v2.md](../../discussions/data-layer-v2.md): § Open Questions, *Exporter*, removed. The
  engine fills rows from the views, and each row names its stream.

## Out of scope

- Adapting `scripts/plot_market_data.py` to v2 rows.
- Strategy signals and other row sections.
- `data_logger`, `Exporter` and the JSONL exporter v1; retiring them is the follow-up that retires
  `data_logger`.
- A shared file lifecycle for the two JSONL exporters.
- A v1-only exporter type on `data_logger`'s side: none exists.
- Allocation on the export path.
- Pair features over pair features, and asymmetric pair order
  ([features.md](../../discussions/features.md) § Open Questions).

## Verification

```bash
# every step
go test -race ./internal/protocol/... ./internal/domains/... ./internal/engine/... ./cmd/
make check
# step 3
make validate
make validate CONFIG=configs/data_logger.json
make run
```
