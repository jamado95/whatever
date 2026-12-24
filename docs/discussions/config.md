# Config

## Topic

`config.json` is the single input that determines what the program runs: which providers, universes
and features are constructed, which engine wires them together, and how each is parameterised.
Every component receives its slice of that file as `map[string]any` through the registry factory
signature.

Objective of this discussion: record how config reaches components, why the untyped map produced a
family of silent failures, and the decoding contract that replaced it.

Implemented 2026-07-26 — see Solution for the executed plan.

## Current Understanding

### Path from file to component

`internal/config.Load` decodes the file with `DisallowUnknownFields`, then `cmd/main.go` walks the
blocks, expands each data entry into direct streams, builds the stream table from them and each
entry's `derive`, then one provider instance per direct stream, constructs each enabled component
from its registry, and injects the resolved instances into the engine's option map under
`_`-prefixed keys. Each factory decodes its own slice of the map into
a struct it declares itself.

```
config.json ──Load──▶ config.Config ──main.go──▶ registry factories ──config.Decode──▶ typed struct
                                          └── resolved instances injected as _provider, _features, …
```

### The decoding contract

`config.Decode(opts, dst)` strips `_`-prefixed keys, re-marshals what remains, and decodes it with
unknown fields rejected, then runs `dst.Validate()` if implemented.

Round-tripping through `encoding/json` is what does the work. The map originated as JSON, so the
trip is lossless, and the decoder handles number widening, type mismatches and unknown keys in one
pass — the three things hand-written assertions got wrong. Stripping `_*` keys first is what keeps
injected interface values (holding mutexes, `*os.File`, channels) away from the decoder, which is
why dependency injection and strict decoding can share one map.

Source of truth sits at two levels:

- **File shape** — which blocks exist, that features carry `variants[]` — is central, in
  `config.Config`.
- **Component fields** — the struct declared beside each factory. Its json tags are the accepted
  keys, its field types the accepted value types, an enum's `UnmarshalJSON` the accepted value set,
  the factory's literal the defaults, `Validate()` the cross-field rules.

The validator and the factory decode into the same struct, so validation can neither describe a
shape the code does not consume nor miss a key it does.

### Requiredness

Requiredness does not fall out of decoding. An absent field keeps whatever the defaults literal
held, so "user omitted it" and "zero value" are indistinguishable. It must be stated explicitly,
either as a pointer field (nil means absent — used for the pacer block, where a missing block and
an incomplete one mean different things) or in `Validate()`.

### Two readers of the engine block

The composition root resolves `exporter` into an instance; the engine factory reads
its own tuning. Nesting the latter under `options` keeps the two key sets disjoint so each is
validated strictly by exactly one reader. This mirrors the feature block, where `type`/`disabled`/
`variants` belong to `config` and the variant maps belong to the factory.

`data` sits at top level rather than in the engine block because it declares the streams every
layer shares, and is not engine tuning. It reaches the engine as the injected `_streams` and
`_providers`.

### Dry run

`--validate-only` constructs every enabled component and exits before `Run`. It needs no separate
validation machinery because `main.go` already builds everything before running anything. Factories
are inert; building also lists each data entry's assets and asks the exporter for its `Check`, which do
I/O but write nothing ([[sources]]), so a dry run, `--describe` and a run make the same checks. Errors
are accumulated rather than fatal, so one pass reports every independent problem: `Load` collects its
validation errors, and `build` collects construction errors, data entries and every universe error
among them: shape, options and resolution over the stream table. `Load`'s errors stop the run, so
`build`'s surface on the next one. An error in a data entry holds back the stream table, and with it
the universes and the engine: a table missing its streams would make references to them errors too.
Feature expansion, in the engine's factory, works the same way in stages: the first check stage with
errors stops it ([[features]] § Feature layer).

## Decisions

- **Unknown config keys are a hard startup error**, not a warning. Silent failure was the defect
  class this layer exists to close.
- **Config enums accept only known values**, via validating `UnmarshalJSON` (`proto.Timeframe`,
  `PacerType`). Enum types are strings, not iota — an integer zero value is a legal selection, so
  "absent" and "explicitly chosen" become indistinguishable.
- **Schemas live with their component, not in a central table.** Preserves locality and avoids a
  table that can drift out of agreement with the factory. Rules out validating a component's options
  without constructing it.
- **Factories must not perform I/O.** The composition root does the I/O a build needs, through
  `ProviderAssetIndex.List` and `Exporter.Check`, which write nothing, so a component can be built
  without touching its data, as tests do.
- **Channel capacity is not config.** Capacity belongs to whoever owns the channel, so each owner
  carries its own default rather than exposing `bufferSize`.
- **Feature IDs encode every identity-bearing field**, defaults included (`ema_20_s2`), built from
  the config struct ([[features]]). A duplicate ID is therefore an error, not a deduplication.
- **A feature type may appear in several entries**, each with its own universe ([[features]]
  § Universes); an ID configured twice, in one entry or across entries, is still an error.
- **Disabled blocks are not validated**, keeping them usable as scratch space.
- **Config parses; the composition root builds** (agreed 2026-11-18, executed by
  [`docs/plans/config-instances.md`](../plans/config-instances.md)). Every block decodes into a
  config type, and `cmd/instantiate` builds what reaches the code from it:
  - Each data entry's direct streams, its provider's assets that its filters match, its name as
    provider. The filter is config's, pure (`DataConfig.Directs`).
  - A component by its registry factory, returning a protocol value: providers, one per direct
    stream, features, the exporter, the engine, and now universes. A value with a `Validate` is
    validated on return (`feature.Feature`, `proto.Universe`).
  - The stream table from the direct streams and each entry's `derive`: it is derived, not a
    block.

  Config checks the file's own keys: required fields it reads, names given in the file unique,
  references between blocks by name. Identity derived from a built value is checked where it is
  built: a provider declared twice in `addData`, as a duplicate feature variant in `Expand`.
- **A `data` block replaces `providers` and `subscriptions`** ([[sources]]): an entry is a unique
  `name`, a provider block, `symbol` and `timeframe` filters and `derive` per direct timeframe. `Load`
  checks names, the provider's type, the lists, globs and `derive`; the composition root builds one
  provider instance per direct stream from the block.
- **Universes are components.** An entry is `name`, `type` and the type's options: `name` required,
  unique, referenced by features; `type` required, `rules` the one registered. Config checks names,
  the type's presence and feature references. The factory decodes its options strictly, validates
  them and resolves them over the injected `_streams`, so every universe error, shape included, is a
  construction error prefixed `universe "name":`.
- **An engine with an unresolved dependency is skipped, not constructed.** Constructing it would
  only restate an error already reported. Accepted cost: errors inside that engine's own options
  surface on the next run. A failed optional dependency, the exporter, does not skip it: the engine
  is built without it, so its own errors are reported in the same pass.

## Solution

Executed implementation plans:

- [`docs/plans/config-strict-parsing.md`](../plans/config-strict-parsing.md) — strict config parsing
  and validation. Executed 2026-07-26.
- [`docs/plans/features-layer-v2/stage-2-universes.md`](../plans/features-layer-v2/stage-2-universes.md)
  — universes, their resolver over the stream table, and collected validation errors. Executed
  2026-11-02.
- [`docs/plans/protocol-types.md`](../plans/protocol-types.md) — universes and a subscription's own
  checks moved into protocol; config keeps the checks that span entries. Executed 2026-11-17.
- [`docs/plans/config-instances.md`](../plans/config-instances.md) — subscriptions decoded into
  `SubscriptionConfig` and built by the composition root with `proto.NewSubscription`; universes as
  `reg.Universes` components, the `rules` type in `internal/domains/universe`, returning a
  `proto.Universe` that `addUniverse` validates. Executed 2026-11-18.
- [`docs/plans/sources/stage-1-data.md`](../plans/sources/stage-1-data.md) — the `data` block in place
  of `providers` and `subscriptions`; one provider instance per stream. Executed 2026-12-22.
- [`docs/plans/sources/stage-2-identity.md`](../plans/sources/stage-2-identity.md) — direct streams
  built from each data entry, without subscriptions, and the stream table from them and each entry's
  `derive`; `Load`'s checks the only ones on a data entry. Executed 2026-12-23.
- [`docs/plans/sources/stage-3-assets.md`](../plans/sources/stage-3-assets.md) — each data entry's
  streams from its provider's assets, symbol globs included; the exporter checked when built.
  Executed 2026-12-24.
- [`docs/plans/sources/stage-3b-asset-index.md`](../plans/sources/stage-3b-asset-index.md) — a data
  entry's assets listed by its provider type's `ProviderAssetIndex`, which decodes the same options as
  the provider. Executed 2026-12-24.

As implemented:

| Piece | Location |
|---|---|
| `Decode`, `DecodeOptions`, `Dep`, `OptDep`, `CheckGlob`, `Duration`, `Validator` | `internal/config/decode.go` |
| File shape (`DataConfig` and `UniverseConfig` among it), strict `Load`, `EngineConfig.Opts()` | `internal/config/config.go` |
| The `rules` universe type: `RulesConfig`, `Rule`, `Pairs`, their `Validate` and `resolve`, `newRules` | `internal/domains/universe/rules.go` |
| Universe names, a universe's type present, feature → universe references, `universePath` | `internal/config/config.go` |
| Data entries' names, lists and `derive`, their streams from a provider's assets (`DataConfig.Directs`), `DataPath`, the path prefixes | `internal/config/config.go` |
| Listing each data entry's assets, the stream table and the providers, a provider declared twice, `addData` | `cmd/instantiate.go` |
| Building each universe from `reg.Universes` over the stream table, `addUniverse`; `parts` | `cmd/instantiate.go`, `cmd/main.go` |
| `Timeframe.UnmarshalJSON` | `internal/protocol/timeframe.go` |
| `PacerType`, `PacerConfig`, `newPacer` | `internal/engine/pacer.go` |
| Per-component config structs | beside each factory |
| `--config`, `--validate-only`, error accumulation | `cmd/main.go` |

Resolved by this work: silent ticker fallback, triplicated engine parsers, untyped config
([[engine]] defects 1, 4, 6), and the `binance_historical` time window ([[data-layer]]).

### Failure modes this closed

| Mode | Was | Now |
|---|---|---|
| A. Enum falls back | `tickerType, _ := ticker["type"].(string)`, else realtime — in all three engines | `UnmarshalJSON` rejects any unrecognised token (`PacerType` since `docs/plans/v1-retirement.md`); no fallback path exists |
| B. Discarded assertion → zero | `symbol, _ := sub["symbol"].(string)`; `file`; `output_dir` | Required fields error at `Load` or in their component's config struct; `Timeframe` validates its value set |
| C. Assertion that can never succeed | `opts["startTime"].(int64)` against a `float64` — the window was *always* 0 | `encoding/json` widens into the declared `int64`; regression test in `binance_historical_test.go` |
| D. Optional block skipped whole | misspelling `ticker` skipped every field inside it | A misspelt block (`pacers`) is an unknown key and errors |
| E. Unknown key accepted | `ema.smoothing` did nothing; `bufferSize` was parsed and never read | Unknown keys error; `smoothing` is now a real field, `bufferSize` removed from config entirely |

## Open Questions

- Generating a config reference from the component structs. Would need that same registry. Cheap
  once it exists; not worth it on its own.
- Should `exporter` become a top-level component block referenced by name, like providers and
  features? More consistent and would allow several exporters. Deferred as a separate format
  change.
- `disabled` on a universe. Not reserved: a universe entry carrying it is rejected by the `rules`
  factory as an unknown option. Add it with the first use for a scratch universe.
- Secrets. `config.json` is checked in, so credentials cannot live there — unresolved and needed
  before any live provider or executor ([[execution-layer]]).

## WIP

- Implemented and verified: all five failure modes fail at startup naming the path; `make run`
  behaviour unchanged (120 candles in 12s at the configured 100ms, export written); tests in
  `internal/config`, `internal/engine`, `internal/domains/provider`.
- `buy_the_dip`, which ignored its options, and `swing_highlow` were deleted with the strategy
  contract and the original features; `strategies` blocks are unknown fields —
  `docs/plans/v1-retirement.md`. The `ticker` block became `pacer` (`unpaced` or `fixed`), and
  `ticker` is an unknown field.
- **Universes implemented**, agreed in [[features]] —
  `docs/plans/features-layer-v2/stage-2-universes.md`; consumed by `data_logger`'s factory,
  whose `features.Expand` places each feature on its universe
  (`docs/plans/features-layer-v2/stage-5-expansion.md`):
  - **`universes` block, and `universe` per feature** — named components of a universe type; the
    `rules` type builds stream and pair sets from self-contained rules (references, explicit pairs,
    `*`) with filters on symbol, timeframe, data entry and kind. See [features § Universes](features.md#universes); example config in
    [features § Solution — Universes](features.md#universes-1).
  - **Universes are components** — `Load` checks their names, each type's presence and feature
    references (`universes[i] (name):`); the composition root builds the table once in
    `instantiate` and each universe from `reg.Universes` over it (`addUniverse`, injecting
    `_streams`), keeping only those built without error. The `rules` factory decodes its options
    strictly, checks their shape and resolves them, a pure function of rules over the stream table.
    A used universe selecting no stream is an error there. Every error there is prefixed
    `universe "name":`. `docs/plans/config-instances.md` step 2 ([[protocol]]). See
    [features § Feature layer](features.md#feature-layer).
  - **Rules name streams by their stream IDs**, derived ones included, so a name matches at most one
    stream and derived streams need no new rule. Lookup is the only check on a name. See
    [features § Universes](features.md#universes).
  - **`validate()` collects every error**; `Load` returns them joined and `main` logs one per line,
    as it does `build`'s.
- **Config instances implemented** — [`docs/plans/config-instances.md`](../plans/config-instances.md):
  subscriptions built by the composition root with `proto.NewSubscription`; universes as
  `reg.Universes` components, returning a `proto.Universe` that holds its stream table and that
  `addUniverse` validates. See § Decisions and [[protocol]] § Decisions. Subscriptions went in
  sources stage 2 ([[sources]]).
- **Composition is never in config**, agreed in [[features]] and planned in
  `docs/plans/features-layer-v2/main.md`. Dependencies come from each configured variant's `Deps`,
  which validation reads without binding; a dependency type with no configured variant is an error.
  Factories keep building variant IDs. See
  [features § Feature graph](features.md#feature-graph).

## Resources

- `internal/config/`, `cmd/main.go`, `cmd/instantiate.go`, `configs/data_logger.json`
- `docs/Commands.md` § Config validation, `docs/Architecture.md` § Design Rules
- Related: [[engine]], [[data-layer]], [[features]], [[strategy-layer]], [[sources]]
