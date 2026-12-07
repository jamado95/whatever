# Stage 0a — the description and `--describe` (UI, iteration 0)

## Context

[main.md](main.md) stage 0a. The engine builds its feature graph in `data_logger`'s factory
(`features.Expand`) and keeps it unexported; `cmd` holds the config as written. Nothing records
either. This stage has the engine describe what it built, and `--describe <path>` write that
description with the config, as the run manifest, without running anything. Stage 0b writes the same
manifest beside every run's rows.

```
config.Load ─▶ cfg (+ Raw)
build ─▶ eng ─▶ m := eng.Describe()      // Version, Engine
                m.Config = cfg.Raw
                --describe <path> ─▶ write m, exit
```

Decided on 2026-12-07, closing [ui.md](../../discussions/ui.md) Open Questions 5, 6 and 7:

- **`Describe` is declared on `reg.Runnable`, and returns `proto.Manifest`.** The engine fills
  `Version` and `Engine`; `main` adds `Config`, which only it holds. *Assumption:* the engine is not
  given the config (the discussion rejects injecting it); confirm if `Describe` was meant to fill
  `Config` too.
- **`--describe <path>` writes the manifest to a file.** An invalid config leaves no file. The logger
  is unchanged (it writes to stdout). `make describe` writes
  `data/manifests/<config stem>.manifest.json`.
- **The manifest embeds the config, not its path.** `Manifest{Version, Config, Engine}`, as the main
  plan has it.

## Decisions

- **The types**, plain data at the root of `internal/protocol` (`manifest.go`):

  ```go
  const ManifestVersion = 1

  type Manifest struct {
      Version int               `json:"version"`
      Config  json.RawMessage   `json:"config"` // the config file as loaded
      Engine  EngineDescription `json:"engine"`
  }

  type EngineDescription struct {
      Type      string                         `json:"type"`
      Options   any                            `json:"options"` // the engine's parsed options
      Lookback  int                            `json:"lookback"`
      StrideMs  int64                          `json:"stride_ms"`
      Streams   []StreamDescription            `json:"streams"`   // in table order
      Universes map[string]UniverseDescription `json:"universes"` // by name
      Features  map[string]FeatureDescription  `json:"features"`  // by composed ID
  }

  type StreamDescription struct {
      ID        string     `json:"id"`
      Symbol    string     `json:"symbol"`
      Timeframe Timeframe  `json:"timeframe"`
      Provider  string     `json:"provider"` // the instance feeding it: its source's when derived
      Kind      StreamKind `json:"kind"`
      Source    string     `json:"source"` // the source's stream ID; "" when direct
      Period    int64      `json:"period"`
      Window    int64      `json:"window"`
  }

  type UniverseDescription struct {
      Name    string      `json:"name"`
      Streams []string    `json:"streams"`
      Pairs   [][2]string `json:"pairs"`
  }

  type FeatureDescription struct {
      ID       string            `json:"id"`      // composed
      Type     string            `json:"type"`
      Variant  string            `json:"variant"`
      Universe string            `json:"universe"` // its spec's; "" for every stream
      Pair     bool              `json:"pair"`
      Lookback int               `json:"lookback"`
      Value    ValueDescription  `json:"value"`
      Deps     map[string]string `json:"deps,omitempty"`    // type → composed ID
      Streams  []string          `json:"streams,omitempty"` // where it runs, in table order
      Pairs    [][2]string       `json:"pairs,omitempty"`   // likewise, a pair feature's
  }

  type ValueDescription struct {
      Kind   string   `json:"kind"`             // "float", "int" or "struct"
      Fields []string `json:"fields,omitempty"` // a struct's json field names, in field order
  }
  ```

  Stream and feature IDs throughout, never indices. Every list is ordered by the stream table, so a
  config's manifest is deterministic; maps marshal sorted. The engine's instance ID is left out.
- **Versioning** (Open Questions 9): `Version` is bumped when a v1 reader would misread a manifest —
  a field removed, renamed, or changing meaning. Added fields do not bump it.
- **`Config` is a `json.RawMessage`**, so it embeds as JSON. Written indented, it is the loaded config
  re-indented, equal as JSON; `Config.Raw` keeps the bytes unchanged.
- **`Graph` keeps its bound instances** (`fit`) instead of a separate description per composed ID;
  `Describe` derives one from them and the columns. An instance carries its spec's type and universe,
  from its composition.
- **`main` becomes `run(args, log) int`**, with its own `flag.FlagSet`, so `--describe` is tested
  through its flags. `main` is `os.Exit(run(os.Args[1:], log))`.
- **`--describe` takes precedence over `--validate-only`**: both validate; `--describe` also writes.
  It creates the file's directory.

## Step 1 — the types and `Config.Raw`

### Changes — `internal/protocol/manifest.go` (new)

The types above, with brief doc comments. No methods.

### Changes — `internal/config/config.go`

`Config` gains `Raw []byte` (`json:"-"`), the bytes `Load` read, set after a successful decode and
validation.

### Tests

- `internal/config`: `Load` keeps the file's bytes unchanged (`Raw` equals the written file,
  whitespace and key order included).
- `internal/protocol`: a `Manifest` marshals with the field names above, and its `Config` embeds as
  JSON, not base64.

### Acceptance

`go build ./...`, `go test ./internal/config ./internal/protocol` clean.

## Step 2 — `Graph.Describe`

### Changes — `internal/engine/features/expand.go`

- `composition` gains `typ`, `universe`: its spec's, set in `compose` from `x.variants[typ]`.
- `place` copies them onto each `instance`.

### Changes — `internal/engine/features/graph.go`

- `instance` gains `typ`, `universe string`.
- `Graph` gains `instances []instance`: `fit`, kept by `newGraph` after binding.
- `(*Graph).Describe(st *proto.Streams) map[string]proto.FeatureDescription`: per composed ID, its
  type, variant (`feature.ID`), universe, pair flag, lookback, value (from its column), deps, and the
  streams or pairs it runs on, sorted by table index, as stream IDs.

### Changes — `internal/engine/features/results.go`

- `column` gains `value() proto.ValueDescription`; `results[T]` implements it (`copied` inherits):
  reflection on `T` — `float64` → `float`, `int` → `int`, a struct → `struct` with its fields' `json`
  names (the tag's name, else the field name; `-` and unexported fields skipped). Any other kind
  reports its `reflect.Kind` name; `newColumn` admits none today.

### Tests — `internal/engine/features/graph_test.go`

`TestGraphDescribe`, over the test table and universes (`expand_test.go`), with:

- a dependency chain (`ddiff` → `diff` → `last`);
- a pair feature on `pairs`;
- a struct value (`feat.Returns`: `simple`, `log`) and an `int` value;
- a dependency placed beyond its own universe (`last` on `btc`, `diff` on every stream).

Every composed ID with its type, variant, universe, pair flag, lookback, value kind and fields, deps,
and coordinates; the pulled dependency keeps its own spec's universe and lists every stream it runs on.

### Acceptance

`go test ./internal/engine/features` clean; existing tests unchanged.

## Step 3 — `DataLogger.Describe` and `reg.Runnable`

### Changes — `internal/registry/registry.go`

`Runnable` gains `Describe() proto.Manifest`: what the engine built, without its config.

### Changes — `internal/engine/data_logger.go`

- `DataLogger` gains `universes map[string]proto.Universe`, the `_universes` its factory receives.
- `Describe()` returns `Manifest{Version: ManifestVersion, Engine: …}`: type `data_logger`, options
  `e.cfg`, `e.graph.Lookback()`, `e.streams.Stride`; the streams from `Streams.All` (provider
  `Streams.Provider(i)`, source by ID); the universes by name, from `Index` and `Pairs`; and
  `e.graph.Describe(e.streams)`. `Config` is left nil.

### Tests — `internal/engine/data_logger_test.go`

- `newTestDataLogger` sets `universes` (`"all"`).
- `TestDataLoggerDescribe`: a stream table with direct and derived streams (`sub5mDerive1h`,
  `sub1d`), universe `all` with pairs, `returns1` and `spread`: version, options, lookback, stride;
  each stream's kind, provider, source by ID, period and window; `all`'s streams and pairs by ID;
  `returns_1` and `spread` by ID, with their streams or pairs. `Config` nil.

### Acceptance

`go test ./internal/engine/...` clean.

## Step 4 — `--describe`

### Changes — `cmd/main.go`

- `run(args []string, log *logger.Logger) int`, holding today's `main` body: a `flag.FlagSet`
  (`ContinueOnError`), returning 0, 1 on config or run errors, 2 on a flag error. `main` calls it.
- `--describe <path>`: after `build` succeeds, `m := eng.Describe()`, `m.Config = cfg.Raw`, then
  `writeManifest(path, m)`; logs `<config>: manifest written to <path>` and returns 0. Errors from
  `build` are reported as today, before anything is written.
- `writeManifest(path string, m proto.Manifest) error`: `MkdirAll` of its directory, then the manifest
  indented, two spaces, with a trailing newline.

### Changes — `cmd/testdata/` (new)

- `describe.json`: a fixture config built without I/O (providers name files that need not exist):
  BTCUSDT 5m deriving 1h, ETHUSDT 5m, BTCUSDT 1d; a `rules` universe pairing the 5m streams; a
  disabled feature; `engulfing_candle`, `returns_1`, `rsi_14` on a one-stream universe, `zscore_50`
  over `rsi` on every stream, and `corr_100` over `returns` on the pairs.
- `describe.manifest.json`: its golden manifest.

### Tests — `cmd/main_test.go`

- `TestDescribe`: `run` with `--config testdata/describe.json --describe <tmp>/m.json` returns 0, and
  the file equals the golden. `-update` rewrites the golden.
- `TestDescribeInvalidConfig`: a config with an unknown provider reference returns 1, reports the
  error as `--validate-only` does, and leaves no file.

### Changes — `Makefile`

`describe`: `$(GO) run ./cmd --config $(CONFIG) --describe data/manifests/$(basename $(notdir $(CONFIG))).manifest.json`.

### Acceptance

- `go test ./cmd` clean; `make describe` writes `data/manifests/data_logger.manifest.json`, its
  composed IDs those of the config (`ema_20_s2`, `zscore_50-rsi_14`, `corr_100-returns_1`, …);
- `make validate` unchanged;
- `make check` clean.

## Documentation (step 4)

- `docs/Commands.md`: `--describe <path>` in the flag table; `make describe`; the golden's update
  command, `go test ./cmd -run TestDescribe -update`.
- `configs/README.md` § Engine: the manifest — what `--describe` writes, its sections.
- `docs/Architecture.md`: `internal/protocol`, `Manifest` and the description types;
  `internal/engine`, `DataLogger.Describe` and `Graph.Describe`; `internal/registry`, `Runnable`'s
  `Describe`.
- [engine.md](../../discussions/engine.md): the engine describes itself; `--describe`.
- [features.md](../../discussions/features.md): `Graph.Describe`.
- [ui.md](../../discussions/ui.md): Decisions — `Describe` on `Runnable` returning `Manifest`,
  `--describe <path>`, no config path, the versioning rule; Open Questions 5, 6, 7 and 9 closed;
  Solution references this doc; WIP.
- [main.md](main.md): Decisions carried in — `Describe` returns `Manifest`; Open items 5, 6, 7 and 9
  resolved; Structure, 0a planned.

## Out of scope

- Writing the manifest beside a run's rows (stage 0b); `Exporter` unchanged.
- Credentials in the embedded config ([ui.md](../../discussions/ui.md) Open Questions 8).
- Providers and the exporter describing themselves; universes' rules (the config holds them).

## Verification

```bash
# steps 1–3
go test ./internal/config ./internal/protocol ./internal/engine/...
# step 4
go test ./cmd
make describe
make validate
# every step
make check
```
