# Stage 4 — rules on feature entries (sources, iteration 3)

## Context

[main.md](main.md) stage 4, after [stage-3b-asset-index.md](stage-3b-asset-index.md) is committed: both
change `cmd/instantiate.go`.

Today a feature entry names a universe, declared in a block of its own, built by a registered component
into a `proto.Universe`, handed to the engine in a map and looked up again by `Expand`. In both
checked-in configs only `corr` names one.

This stage removes universes. A feature entry carries `rules`; the composition root evaluates them over
the stream table, and each feature spec holds the streams or pairs it runs on. The engine knows streams
and features only.

```
features[i].rules ──Load: decoded and checked, one by one──▶ []config.Rule
[]config.Rule ──FeatureConfig.Select, pure, over the stream table──▶ streams, pairs
streams or pairs, as the feature's Pair says ──▶ feature.Spec.At ──features.Expand──▶ graph
```

## Decisions

- **No type replaces the universe.** `proto.Universe`, `reg.Universes`, `config.UniverseConfig` and
  `internal/domains/universe` go. What rules select is two plain values, stream indices and pairs, and
  lives only in the composition root, between `Select` and the specs.
- **`feature.Spec` says where it runs**, in the coordinates the feature engine already uses:

  ```go
  // Spec is one configured variant: what the composition root builds from a feature entry.
  type Spec struct {
  	Type    string   // the entry's type: the base ID other types' Deps name
  	Feature Feature  // the variant reg.Features built from the entry's options
  	At      [][2]int // where it runs: {stream, -1} each, or a pair a < b each for a pair feature
  }
  ```

  - `Expand(st, specs)` places each spec at its `At`, and has no placement error of its own. `newGraph`
    still rejects a coordinate outside the table or at odds with the feature's `Pair`.
  - Dependencies are pulled onto their dependents' streams, as today.
- **Rules are evaluated by `FeatureConfig.Select`**, in `internal/config`, pure, as `DataConfig.Directs`
  is:

  ```go
  // Select evaluates f's rules over st: the streams they select and the pairs they make, a < b, both
  // ascending, each once. Without rules, every stream and no pair. Errors are prefixed at.
  func (f FeatureConfig) Select(at string, st *proto.Streams) (streams []int, pairs [][2]int, errs []error)
  ```

  The rules language is unchanged: filters, `references`, `pairs`.
- **`Load` decodes and checks each rule on its own**, so every bad rule of every entry is reported in one
  pass, naming it: `features[7] (corr).rules[0]: json: unknown field "refrences"`. `"rules": []` is an
  error, `at least one rule is required`; absent or `null` is no rules.
- **A disabled entry's rules are not read.**
- **A rule that matches nothing is an error**, found by `Select`:
  - a `symbol` or `data` pattern matching no stream of the table:
    `features[2] (vwap).rules[0].symbol[0]: "BTCUSD" matches no stream`;
  - otherwise, filters that together match none: `features[2] (vwap).rules[0]: matches no stream`. This
    covers a `references` rule without partners;
  - a `timeframe` or `kind` value matching nothing beside one that does is not reported: `Load` already
    rejects unknown ones.

  So an entry always selects a stream, and the check on an empty universe goes.
- **A pair feature whose entry makes no pair is an error**, once per entry, from the composition root, the
  first to know both: `features[7] (corr): a pair feature, but no pair is selected`. One pairing rule
  making no pair beside another that does is not reported.
- **A rule's lists follow a data entry's**: `checkList`, for the lists given. A repeated value becomes an
  error.
- **Feature errors name their entry**: `features[i] (type)`, then `.rules[j]` or `.variants[j]`. Two
  entries of one type report the same prefix today. Errors spanning entries, as `rsi_14 is configured
  twice`, stay the engine's and name the ID.
- **`corr`'s factory keeps its bar-length check.** A factory gets the stream table as `_streams` and its
  entry's pairs as `_pairs`, in place of `_universe`; neither when the rules could not be evaluated.
- **The manifest loses `engine.universes` and a feature's `universe`; its version stays 1.** A reader
  needing a removed field fails on it, naming it, so the rule becomes: a field renamed or changing meaning
  bumps the version; one added or removed does not.
  - A feature's `streams` and `pairs` still say where it runs, streams pulled by its dependents included.
    Its rules are in the embedded config.
- **`ui/` is not changed here.** Its parser requires both removed fields, so until it is adapted, it does
  not open a run exported from step 2 on: `manifest: engine.universes: expected an object`. Earlier runs
  still open.

## Before step 1

Set aside, for the comparisons below:

- `make run`'s export, its rows;
- `make describe` for both checked-in configs.

## Step 1 — feature errors name their entry

### Changes

- `internal/config/config.go`: `FeaturePath(i, type)`, as `DataPath`, used by `validate` too. The prefixes
  share one helper.
- `cmd/instantiate.go`, `addFeature`: takes the entry's index.
  - `features[2] (macd): type not registered`;
  - `features[0] (rsi).variants[0]: json: unknown field "periodd"`;
  - an entry without `variants`: `features[0] (rsi): 'period' is required and must be positive`.

### Tests

- `cmd/instantiate_test.go`, `cmd/main_test.go`: the messages; in `TestInstantiateSpecs`, two entries of
  one type, each failing under its own index, and an entry without variants failing.

### Acceptance

- `go test ./...` and `make check` clean; the golden manifest untouched.

## Step 2 — specs carry where they run

Configs do not change: the composition root still builds the universes, and reads each spec's `At` from
its entry's.

### Changes

- `internal/protocol/feature/feature.go`: `Spec`, as above.
- `internal/engine/features/expand.go`: `Expand(st, specs)`; `place` reads `At`; `coordinates` goes, with
  its errors, and `universe` on `composition`. `graph.go`: `universe` on `instance`, and in `Describe`.
- `internal/protocol/manifest.go`: `EngineDescription.Universes`, `UniverseDescription` and
  `FeatureDescription.Universe` go; `ManifestVersion`'s comment, as decided above.
- `internal/engine/data_logger.go`: `_universes`, its field and its description go. `cmd/wire.go`:
  `_universes` goes.
- `cmd/instantiate.go`, `addFeature`: each spec's `At` from its universe's pairs or streams, every stream
  without one; a pair feature without pairs is the error above, and adds no spec.

### Tests

- `internal/engine/features`:
  - `spec` takes coordinates, every stream of the test table without any; `testUniverses` becomes the
    coordinates its names stood for;
  - `TestExpandErrors` and `TestExpandStages` lose their placement cases, and
    `TestExpandUniverseOverAnotherTable` goes: `graph_test.go` covers coordinates outside the table or at
    odds with `Pair`;
  - `bench_test.go`, `reference_test.go`, `step_test.go`: the same coordinates, on the specs.
- `internal/engine/data_logger_test.go`: `newTestDataLogger` places its specs on every stream, or every
  pair; `no universes` goes from `TestDataLoggerFactory`.
- `internal/protocol/manifest_test.go`, `cmd/wire_test.go`: without universes.
- `cmd/instantiate_test.go`: specs' `At`, on a universe, on none, and on a universe's pairs; a pair
  feature of two variants without pairs, one error.
- The golden manifest: `engine.universes` and each `universe` go, and nothing else changes.

### Acceptance

- `go test ./...` clean, the reference tests run, not skipped.
- Both configs' `engine`, without those fields, equals the set-aside one.
- `make run`'s rows equal the set-aside ones.
- `make check` clean.

## Step 3 — `rules` in place of `universes`

One commit: the block, its component and its consumers change together.

### Changes — `internal/config`

- `rules.go`, moved from `internal/domains/universe`: `Rule`, `Pairs`, the shape check, and the resolver as
  `Select`. `RulesConfig`, its factory, `emptyList` and the reflection over `Rule`'s fields go;
  `checkList` checks each list given, and each explicit pair's two names.
- `config.go`:
  - `FeatureConfig`: `Universe` goes; `RawRules []json.RawMessage`, the `rules` key as written, and
    `Rules []Rule`, which `Load` decodes from it;
  - `Config.Universes`, `UniverseConfig`, `universePath` and the universe checks go.
- `decode.go`: the strict decoding `Decode` does, as a helper, for a rule too.

### Changes — the composition root and the core

- `cmd/instantiate.go`: `addFeature` calls `Select`, given a stream table.
  - Its errors are reported beside an unregistered type's and the variants', which are still built, to
    check their options. The entry adds no spec.
  - Each variant's options are a copy carrying `_streams` and `_pairs`.
  - `addUniverse`, `withUniverse` and `components.universes` go.
- `cmd/main.go`: the `universe` import goes.
- `internal/domains/features/features.go`: `sameBars` reads `_pairs`, and `_streams` with them.
- `internal/domains/universe`, `internal/protocol/universe.go` and `reg.Universes` go; the comments naming
  universes in `stream.go`, `corr.go` and the tests.

### Changes — configs and fixtures

- `configs/data_logger.json`: `same_bar`'s two rules on `corr`.
- `configs/all_features_1h.json`: `usdt_vs_btcusdt`'s rule on `corr`; the unused `binance_usdt` goes.
- `cmd/testdata/describe.json`: `btc_5m`'s rule on `rsi`, `pairs_5m`'s on `corr`. The golden's diff is the
  embedded config.

### Tests

- `internal/config/rules_test.go`, moved: the resolver's cases, over `Select`, with ascending and unique
  streams and pairs; the guide's examples.
  - The four cases selecting nothing become errors.
  - New: a pattern matching nothing beside one that matches; one in the second of two rules; `data`
    matching no entry; two patterns each matching, their conjunction not; a pattern error not repeated for
    its rule; every error of an entry in one pass; no rules, every stream and no pair.
  - Shape: a repeated value; an explicit pair naming one stream twice.
- `internal/config/config_test.go`: the universe tests go. New: rules decoded; bad rules in two entries,
  both reported, by path; an empty list; `null`; a disabled entry's bad rule not read; `universes` and a
  feature's `universe` unknown fields.
- `internal/domains/features/features_test.go`, `TestSameBars`: over `_streams` and `_pairs`.
- `cmd/instantiate_test.go`:
  - `TestInstantiateUniverses` goes; `TestInstantiateUniverseDep` covers `_streams` and `_pairs`, the
    configured options left as they are;
  - an entry's rule error beside its variant's; a data entry's error, with neither the features' rule
    errors nor missing pairs.
- `internal/engine/features/reference_test.go`: `corr`'s options, as the composition root gives them.
- `internal/protocol/universe_test.go` goes.

### Acceptance

- `go test ./...` clean, the reference tests run, not skipped.
- Both configs' `engine` equals step 2's; `make run`'s rows equal the set-aside ones.
- With `BTCUSD` in one of two rules, `make validate` fails, naming the pattern.
- `grep -rniE universe cmd internal configs --include=*.go --include=*.json` finds nothing.
- `make check` clean.

## Step 4 — documentation

- `docs/Architecture.md`: `internal/domains/universe` and the registry's `Universes` go;
  `internal/protocol` without `Universe`; `Expand` over specs; the manifest; § Design Rules: rules
  evaluated by the composition root (`config.FeatureConfig.Select`), and a feature factory's `_streams` and
  `_pairs`.
- `docs/Commands.md`: the `--describe` row, the pointer to the config guide, § Data logger run, and
  § Config validation: a feature error's example, and that a data entry's error holds back the features'
  rules.
- `configs/README.md`: § Start here; § Blocks; § Features, with `rules`; § Universes becomes § Rules, with
  the errors for rules matching nothing; § Manifest; § Common errors.
- [sources.md](../../discussions/sources.md): Decisions (rules matching nothing, `Spec.At`, the rules'
  errors); Solution; the open question on the selection's type goes; WIP.
- [config.md](../../discussions/config.md): § Dry run; universes as components goes; the rules in config;
  the locations table; Solution.
- [features.md](../../discussions/features.md): § Universes becomes § Rules; § Feature layer; the
  `_universe` dependency.
- [protocol.md](../../discussions/protocol.md): `Universe` goes; `Spec`; the manifest; Solution.
- [ui.md](../../discussions/ui.md): what the manifest holds; its versioning; under Open Questions, the
  parser and the Config view to adapt.
- [engine.md](../../discussions/engine.md), [data-layer-v2.md](../../discussions/data-layer-v2.md),
  [multi-subscription.md](../../discussions/multi-subscription.md): where they name universes as current.
- [main.md](main.md): stage 4 implemented, with this doc linked, and its section as built: `Universe`
  removed rather than unnamed, the manifest's version, the UI set apart; the target diagram; the open item
  on the selection type goes.
- [README.md](../../discussions/README.md): the config, protocol and sources rows.

Executed plans, and a discussion's record of past decisions, stay as written.

## Out of scope

- `ui/`: its parser, model and fixtures, `ConfigPage.tsx`, and the Config view in
  [the UI plan](../ui/main.md) stage 6, which expects universes.
- An error a failed entry causes in its dependents, reported beside its own as today: `zscore: no variant
  of dependency type "rsi" is configured`, when `rsi`'s rules fail.
- One rule set shared by several entries; `exclude` patterns.
- Rules on strategies.

## Verification

```bash
# before step 1: set the export and both manifests aside
make run
make describe
make describe CONFIG=configs/all_features_1h.json
# steps 2 and 3: the same three again, compared
go test ./...
go test ./cmd -run TestDescribe -update
make run
make describe
make describe CONFIG=configs/all_features_1h.json
make validate
make validate CONFIG=configs/all_features_1h.json
# every step
make check
```
