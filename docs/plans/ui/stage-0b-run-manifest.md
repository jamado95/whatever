# Stage 0b — the run's manifest (UI, iteration 0)

## Context

[main.md](main.md) stage 0b, on [stage 0a](stage-0a-describe.md). After 0a, `main` builds the
manifest for `--describe` only, adding the config to `eng.Describe()`. This stage has the engine hold
the config and hand its manifest to its exporter, and the JSONL exporter write it beside the rows
when it names them on `Close`.

```
wire: _config = cfg.Raw ─▶ data_logger keeps it
eng.Run: exp.Manifest(eng.Describe()) ─▶ exp.Init ─▶ … ─▶ exp.Close:
             data_logger_<first>_<last>.jsonl
             data_logger_<first>_<last>.manifest.json
```

## Decisions

- **`Exporter.Manifest(m Manifest)` stores the manifest; no I/O.** Any exporter may ignore it.
- **Written on `Close`, after the rows are renamed**, under their base name, as
  `Manifest.Encode()` returns it. A run that reaches `Close` leaves both files; one killed hard leaves
  neither. No manifest file without `Manifest`, nor without `Init` (`Close` is then a no-op).
- **The engine holds the config and hands out its manifest** (revised during step 2; first planned as
  `build` returning the exporter and `main` handing it the manifest):
  - `wire` injects the config as loaded as `_config` (`json.RawMessage`), required; the engine keeps
    it.
  - `Describe()` is pure and returns the whole manifest, `Config` included; `--describe` writes it
    as is.
  - `Run` hands its exporter `Describe()` before `Init`. `cmd` does not touch the exporter; `build`
    is unchanged. The rows are unchanged.
- **One encoding, two writers.** `Manifest.Encode()` (`internal/protocol`, no I/O) holds the file
  form: indented by two spaces, newline-terminated. `cmd`'s `writeManifest` and the exporter each
  write its bytes. `--describe` does not go through the exporter: the exporter is optional, names its
  files by the run's closes, and writes into its `output_dir`.

## Step 1 — `Exporter.Manifest`

### Changes — `internal/protocol/exporter.go`

`Exporter` gains `Manifest(m Manifest)`: the run's manifest, stored for the exporter to write beside
its rows; called before `Init`.

### Changes — `internal/domains/exporter/jsonl_exporter.go`

- `JSONLExporter` gains `manifest *proto.Manifest`; `Manifest` stores it under `mu`.
- `Close`, after the rename, when a manifest is stored: writes
  `<engine>_<first>_<last>.manifest.json` into `outputDir`, `Manifest.Encode()`'s bytes. Its error is returned, wrapped.
- The type's doc comment names the manifest file.

### Changes — `internal/engine/data_logger_test.go`

`recordingExporter.Manifest`: a no-op until step 2.

### Tests — `internal/domains/exporter/jsonl_exporter_test.go`

- After `Manifest`, `Init`, `Export`s and `Close`: the manifest sits beside the rows under their base
  name and decodes to what was stored (`Config` compared as JSON, since it is re-indented).
- No manifest file without `Manifest`; none after `Manifest` and `Close` without `Init`.

### Acceptance

`go test ./internal/domains/exporter ./internal/engine` clean.

## Step 2 — the engine hands its manifest to the exporter

### Changes — `cmd`

- `wire.go`: `engineOpts["_config"] = json.RawMessage(cfg.Raw)`.
- `main.go`: `--describe` writes `eng.Describe()`; `m.Config = cfg.Raw` goes.

### Changes — `internal/engine/data_logger.go`

- The factory requires `_config`; `DataLogger` gains `config json.RawMessage`.
- `Describe` sets `Config` from it.
- `Run`, before the exporter's `Init`: `e.exporter.Manifest(e.Describe())`.

### Changes — `internal/registry/registry.go`

`Runnable.Describe`'s comment: the manifest with the config the engine was built from.

### Tests — `internal/engine/data_logger_test.go`

- `recordingExporter.Manifest` keeps the manifest and whether it came before `Init`.
- `newTestDataLogger` sets a test config; `TestDataLoggerDescribe` expects it.
- `TestDataLoggerFactory`: `_config` in the options; without it, an error.
- `TestDataLoggerExports`: the exporter is handed `Describe()` before `Init`.

`cmd`'s golden manifest is unchanged: its config now comes through the engine.

### Documentation

- `docs/Commands.md` § Data logger run: the manifest beside the export.
- `configs/README.md` § Engine: every run writes its manifest beside its rows.
- `docs/Architecture.md`: `Exporter.Manifest`; § Exporter, the manifest beside the rows.
- [engine.md](../../discussions/engine.md): the manifest beside the export.
- [ui.md](../../discussions/ui.md): Decisions, the engine holding the config and handing out its
  manifest, and the alternatives rejected; Solution references this doc; WIP.
- [main.md](main.md): Decisions carried in, the iteration 0 diagram and stage 0b's touches; Structure,
  0b executed.

### Acceptance

- `go test ./cmd ./internal/engine` clean;
- `make run` writes `data_logger_<first>_<last>.jsonl` and `.manifest.json` into `data/exports/`; the
  manifest's composed IDs are those the rows carry;
- `make check` clean.

## Out of scope

- Per-run directories; manifests for exporters other than `jsonl` (there are none).
- Writing the manifest at `Init` or atomically: a hard kill leaves neither file, as for the rows.

## Verification

```bash
# step 1
go test ./internal/domains/exporter ./internal/engine
# step 2
go test ./cmd ./internal/engine
make run
# then compare the newest manifest's .engine.features keys with the rows' .features keys
# every step
make check
```
