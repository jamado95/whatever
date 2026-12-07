# Stage 0b — the run's manifest (UI, iteration 0)

## Context

[main.md](main.md) stage 0b, on [stage 0a](stage-0a-describe.md). After 0a, `main` builds the
manifest for `--describe` only. This stage hands it to the exporter before `Run`, and the JSONL
exporter writes it beside the rows when it names them on `Close`.

```
main: m := eng.Describe(); m.Config = cfg.Raw
      exp.Manifest(m) ─▶ eng.Run ─▶ … ─▶ exp.Close:
          data_logger_<first>_<last>.jsonl
          data_logger_<first>_<last>.manifest.json
```

## Decisions

- **`Exporter.Manifest(m Manifest)` stores the manifest; no I/O.** Any exporter may ignore it.
- **Written on `Close`, after the rows are renamed**, under their base name, as
  `Manifest.Encode()` returns it. A run that reaches `Close` leaves both files; one killed hard leaves
  neither. No manifest file without `Manifest`, nor without `Init` (`Close` is then a no-op).
- **`build` returns the exporter** with the engine; `main` hands it the manifest when it is not nil.
  `DataLogger.Run` and the rows are unchanged.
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

`recordingExporter.Manifest`: stores it; unused by the engine's tests.

### Tests — `internal/domains/exporter/jsonl_exporter_test.go`

- After `Manifest`, `Init`, `Export`s and `Close`: the manifest sits beside the rows under their base
  name and decodes to what was stored (`Config` compared as JSON, since it is re-indented).
- No manifest file without `Manifest`; none after `Manifest` and `Close` without `Init`.

### Acceptance

`go test ./internal/domains/exporter ./internal/engine` clean.

## Step 2 — the manifest handed to the exporter

### Changes — `cmd/main.go`

- `build` returns `(reg.Runnable, proto.Exporter, []error)`: `c.exporter`, nil when absent or
  disabled.
- `run`: the manifest is built once after `build`, for `--describe` and for a run alike; before
  `eng.Run`, `exp.Manifest(m)` when `exp` is not nil.

### Changes — `cmd/main_test.go`

`build`'s callers take the exporter. `TestBuildExporter`: a config with a `jsonl` exporter returns it;
without one, nil.

### Documentation

- `docs/Commands.md` § Data logger run: the manifest beside the export.
- `configs/README.md` § Engine: every run writes its manifest beside its rows.
- `docs/Architecture.md`: `Exporter.Manifest`; § Exporter, the manifest beside the rows.
- [engine.md](../../discussions/engine.md): the manifest beside the export.
- [ui.md](../../discussions/ui.md): Solution references this doc; WIP.
- [main.md](main.md): Structure, 0b planned; Iteration 0 done.

### Acceptance

- `go test ./cmd` clean;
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
go test ./cmd
make run
# the manifest's composed IDs against the rows' (newest run)
m=$(ls -t data/exports/data_logger_*.manifest.json | head -1)
diff <(jq -r '.engine.features | keys[]' "$m" | sort) \
     <(jq -r '.features | keys[]' "${m%.manifest.json}.jsonl" | sort -u)
# every step
make check
```
