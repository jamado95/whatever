# Stage 3b — provider asset indices (sources, iteration 2)

## Context

Follows [stage-3-assets.md](stage-3-assets.md). There, `addData` builds a full provider per data entry,
asks it for its `Assets()` and drops it: listing assets needs the entry's options, not a provider's
lifecycle. The method also sits on every `DataProvider`, where the data layer never calls it, and three
test fakes return nothing from it.

This stage moves listing to a protocol type of its own, registered with the provider. Streams, manifests,
rows and error messages do not change.

```
data[i].provider ──index factory, inert──▶ ProviderAssetIndex ──List(), I/O──▶ assets ──Directs──▶ direct streams
direct stream ──provider factory, inert──▶ DataProvider ──Open, by its lane──▶ data and error channels
```

## Decisions

- **`proto.ProviderAssetIndex` lists assets; `DataProvider` is `ID`, `Open` and `Close`:**

  ```go
  // ProviderAssetIndex indexes what a provider type can serve under a data entry's provider options.
  type ProviderAssetIndex interface {
  	// List returns the assets, each once, in a stable order. It may do I/O, but writes nothing.
  	List() ([]Asset, error)
  }
  ```

- **A provider type registers both factories in one call**, and each is called on its own:

  ```go
  reg.Providers.Register(name, provider, index) // panics if either is nil
  reg.Providers.Create(name, opts)              // a DataProvider
  reg.Providers.CreateAssetIndex(name, opts)    // its ProviderAssetIndex, no provider built
  ```

  - Leaving the index out does not compile; a `nil` one panics in the package's `init`, so any run or
    test importing the provider fails.
  - Two methods, since the two results differ in type. `Create` and `Has` keep their signatures.
  - Only `Providers` changes: the generic registry and the others stay as they are.
- **Both factories are inert** and decode the same config struct, so an option is declared and validated
  once. `List` does the I/O.
- **One index per data entry**, built from the entry's provider options: `binance_csv`'s assets depend on
  its `file`.
- **`binance_historical` registers an index whose `List` is an error**, `listing assets is not supported
  yet`, as its `Assets` is today, until it lists them from its API.
- **Removed:**
  - `DataProvider.Assets` and the fakes' methods;
  - `newProvider`: `addData` checks once per entry that the type is registered, for its index and for the
    instances per stream, which come straight from `reg.Providers.Create`.

## Step 1 — indices in place of `Assets`

One commit: the interface, the registration, its implementations and its caller change together.

### Changes

- `internal/protocol/provider.go`: `ProviderAssetIndex`, as above; `DataProvider` loses `Assets`.
- `internal/registry/registry.go`: `Providers` becomes a `providerRegistry`, built by
  `newProviderRegistry()`: the generic registry of providers, embedded, and one of indices beside it, with
  `Register` and `CreateAssetIndex` as above.
- `internal/domains/provider/binance_csv.go`:
  - `BinanceCSVAssetIndex{file string}`, its factory the second argument of `Register`, decoding
    `BinanceCSVConfig`;
  - `BinanceCSVProvider.Assets` becomes its `List`, the body unchanged. `fill` stays shared with `Open`.
- `internal/domains/provider/binance_historical.go`: `BinanceHistoricalAssetIndex{}`, its factory decoding
  `BinanceHistoricalConfig`; `Assets` becomes its `List`.
- `cmd/instantiate.go`, `addData`, in place of `newProvider`:
  - per entry, the type checked registered, its index built from a copy of the options, then listed; an
    error at any of them is the entry's only one;
  - each stream's instance built with `reg.Providers.Create`, from a copy of the options;
  - its comment says the entry's assets are listed from its provider type's index.

### Tests

- `internal/registry/registry_test.go`, new, `TestProvidersRegister`: a `nil` provider or index factory
  panics and registers nothing; `CreateAssetIndex` builds no provider, and `Create` no index.
- `internal/domains/provider/binance_csv_test.go`: `TestAssets` lists through `CreateAssetIndex`, its cases
  unchanged; each asset still opens on a provider.
- `cmd/instantiate_test.go`, `TestInstantiateData`, "providers failing": a third entry, on
  `binance_historical`, is `data[2] (c).provider: listing assets is not supported yet`, beside the two
  there.
- `Assets` goes from `stubProvider` (`cmd/wire_test.go`), `fakeProvider`
  (`internal/engine/data/data_test.go`) and `barProvider` (`internal/engine/data_logger_test.go`).

### Acceptance

- `go test ./...` clean, the golden manifest untouched.
- `make describe`, for both checked-in configs, gives the manifest it gave before.
- `make validate` clean on both.
- `make check` clean.

## Step 2 — documentation

Executed stage docs, and main.md's section on stage 3, stay as written; every other doc describes the
index only.

- `docs/Architecture.md`:
  - § Core Architecture, `internal/registry`: `Providers` holds each provider type's factory and its asset
    index's, both required;
  - § Design Rules: a data entry's assets come from its provider type's `ProviderAssetIndex`, in the rule
    on building blocks and in the one on factories and I/O.
- `docs/Commands.md` § Checks: `internal/registry` among the packages `make test` covers.
- [sources.md](../../discussions/sources.md):
  - Current Understanding § Code: stage 3's assets, now an index;
  - Decisions: how a provider type declares its assets; which calls do I/O; `DataProvider`'s methods;
  - Solution: this doc; the build diagram;
  - WIP.
- [data-layer.md](../../discussions/data-layer.md): § Contract, with `ProviderAssetIndex` apart from
  `DataProvider`, and what a new provider type registers; § Implementations, `binance_historical`'s index.
- [protocol.md](../../discussions/protocol.md): the interfaces; how a data entry's streams are built; the
  row on what a provider can serve; Solution and WIP.
- [config.md](../../discussions/config.md): § Dry run; the decision that factories do no I/O; the
  locations table, without `newProvider`; Solution.
- [engine.md](../../discussions/engine.md): what `instantiate` does with a data entry.
- [README.md](../../discussions/README.md): the sources row.
- [main.md](main.md): the decisions on assets and on `DataProvider`; `ProviderAssetIndex` among the
  protocol changes; this doc under § Structure and iteration 2; the target diagram.

`configs/README.md` needs no change: options, streams and error messages stay.

## Out of scope

- `binance_historical`'s assets, from its API.
- One provider instance per data entry, opening several assets.
- Rules on feature entries (stage 4).

## Verification

```bash
# before step 1, set both manifests aside
make describe
make describe CONFIG=configs/all_features_1h.json
# step 1: the manifests again, compared with those set aside
go test ./...
make describe
make describe CONFIG=configs/all_features_1h.json
make validate
make validate CONFIG=configs/all_features_1h.json
# every step
make check
# step 2: only the sources plans still name the method: this doc, stages 2 and 3, main.md's stage 3
grep -rnE "DataProvider\.Assets|\bAssets\(\)|newProvider\b" cmd internal docs configs --include=*.go --include=*.md
```
