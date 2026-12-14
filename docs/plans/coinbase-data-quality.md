# Coinbase data quality

## Context

`data/coinbase/` holds raw Coinbase candles for 499 markets: 1d, 1h, 5m and 1m, 8,197 `.jsonl` year-files, ~49 GB (see `data/coinbase/README.md`). The Binance data in `data/binance/` was assessed with `scripts/csv_quality.py` on every file plus one-off scratch analyses, written up in `data/binance/quality-report.md`. This plan runs the same checks over the Coinbase data.

The two providers disagree on quiet intervals:
- **Binance** archives have a row for every interval; intervals without trades are zero-volume rows.
- **Coinbase Exchange** pads quiet intervals with flat zero-volume candles, but only between trades inside one response. Its 2026 files miss single candles where the gap fill (`-fill`) came back empty: 1m 58,301, 5m 24,734, 1h 440, 1d 0.
- **Coinbase Advanced Trade** omits quiet intervals entirely. It also returns some zero-volume candles with only `open` set and `low`, `high`, `close` as `""`.

Missing Coinbase candles were verified to be intervals without trades (spot checks against both APIs; see `data/coinbase/README.md`).

## Decisions

- **Standard: zero-volume candles are always present.** Every interval between a series' first and last candle has a candle, as in Binance archives.
- **Padding is its own script, scoped to `data/coinbase/`.** It pads both Coinbase APIs: mostly Advanced Trade, plus Exchange's 2026 gaps. Binance data needs none.
- **Raw files stay untouched.** Padding writes `{ID}-{INTERVAL}-{YYYY}-01_{API}_padded.jsonl` beside the raw file, in that API's own body format, only for files with at least one gap. Readers use the `_padded` file when it exists, else the raw one.
- **Padded candle:** open = high = low = close = the close of the nearest older candle (its open if the close is empty), volume 0. Values are copied as their raw text.
- **Ingestion layer in `csv_quality.py`.** One parser per provider/API turns a file into standard candles; the checks (completeness, continuity, report) are shared and unchanged for every provider. The script keeps its name and `make csv-quality` target.
- **Reusable folder report:** `scripts/quality_report.py` runs the standard checks over a provider folder and writes the folder-wide markdown tables. It produces `data/coinbase/quality-report.md` and works on `data/binance/` too.
- **Zero-volume share** uses `volume == 0` for every provider. Binance's report used `trades == 0`, but Coinbase has no trade count.
- Python, standard library only, like `csv_quality.py`. New logic gets stdlib `unittest` tests under `scripts/tests/`. This is the first Python test suite, so its command is added to `docs/Commands.md`.
- Untouched: the earlier `_parsed.csv`, `_exchange.csv` and `_advtrade.csv` files. Only `.jsonl` is read.

## Stage 1: `scripts/coinbase_pad.py`

CLI: `coinbase_pad.py [--dir ./data/coinbase] [--product ID,...|all] [--interval 1d,1h,5m,1m] [--jobs N]`

- **Series** = one market and interval, across all its year files and both APIs. The grid runs from the series' oldest candle to its newest. Nothing is padded before the first candle or after the last.
- **Padding goes in the page that holds the gap's newer side.** Each raw page is copied in order. The candles missing between a page's oldest candle and the next non-empty page's newest candle are spliced into that page's body, newest first. Raw candle bytes are kept: the body is cut before its closing `]` / `]}` and the padding is appended. At a year boundary, padding for year Y's slots goes in year Y's file. Empty pages are copied as they are.
- Each gap is filled from the nearest older candle, which may be in the previous year's file or come from the other API.
- Files with no gap in their year get no `_padded` copy, and a stale one is removed. Output is written atomically and is rebuilt from raw on every run, so the script is idempotent.
- It prints padded candles per API, interval and year, plus a total.
- **Tests:**
  - Exchange and Advanced Trade bodies, with a gap inside a page, between pages and across a year boundary.
  - An empty page.
  - An empty-field candle as the previous close.
  - Raw candles kept byte for byte.
  - No `_padded` file when there is no gap.
  - Re-running gives identical files.
- Run it over all of `data/coinbase/` and report the totals.

## Stage 2: Ingestion layer in `csv_quality.py`

- `load(path) -> Candles` returns the provider's column names, rows of cell values in time order (file order for Binance; reversed for Coinbase, whose files are newest first), normalised `open_time`s in ms, the timestamp units seen, and the header row if any. It picks the parser from the file name and extension:
  - **Binance CSV:** the 12 columns as today, µs scaled to ms, optional header.
  - **Coinbase Exchange `.jsonl`:** columns `open_time, low, high, open, close, volume`. Rows come from every page in order; time in s is converted to ms.
  - **Coinbase Advanced Trade `.jsonl`:** columns `open_time, open, high, low, close, volume`. Empty strings and missing keys are missing cells; unknown keys become extra cells, so the row is malformed.
- `scan_file` is replaced by a `completeness(candles)` that does the same counting over any column set. *Malformed* means a row whose cell count differs from the provider's columns.
- `check_continuity`, `detect_interval` and `print_report` stay as they are, apart from taking the column set from `Candles`. The interval token in Coinbase file names (`-1h-`) already matches the filename rule.
- **Tests:**
  - Each parser on a small fixture.
  - The same candles from all three formats give identical completeness and continuity results.
  - The existing Binance behaviour (µs, header, short rows) still holds.
- Docs: the `docs/Commands.md` data-quality section and the `Makefile` usage line say it reads Coinbase `.jsonl` too.

## Stage 3: `scripts/quality_report.py`

CLI: `quality_report.py <dir> [--interval ...] [--jobs N] [--out report.md]`

The provider comes from the file layout. Each year-file is checked with the Stage 2 loader and checks, using the `_padded` file when it exists. The tables are rebuilt in the format of `data/binance/quality-report.md`:
- Scope: symbols, intervals, datasets, files, bytes, and first and last candle per symbol.
- Aggregate by interval and year, with the same columns as the Binance report, and by quote asset. Quote parsing is provider-specific: Coinbase uses the id suffix; Binance uses the longest match from the quote list.
- Recurring gaps: 1m windows missing in ≥5 symbols at once, with the matching 5m and 1h windows. Gaps not shared are listed.
- The 20 lowest-continuity files.
- Anomalies: duplicates, out-of-order rows, misaligned rows, missing cells and malformed rows, with examples.
- Year seams: the last candle of each year-file against the first of the next.
- Per-symbol coverage, with the minimum continuity per interval.
- Zero-volume share by interval and year.

Provider-specific sections (Binance's months-vs-archive-listing check, download history) stay manual. Worker processes (`--jobs`) split files.

**Tests:** the aggregation and gap-window grouping, on small synthetic folders.

**Check:** run it on `data/binance/`. The aggregate continuity table must match the existing report's numbers; any difference is explained before going on.

## Stage 4: Run and document

- Run `quality_report.py data/coinbase` to write `data/coinbase/quality-report.md`, then add the Coinbase notes by hand (padding counts, the empty-field candles, API split).
- **`Makefile`:** add `coinbase-pad` and `quality-report` targets.
- **`docs/Commands.md`:** add rows for both, and for the Python test command.
- **`data/coinbase/README.md`:** add the `_padded` kind to the layout table, and note the standard (zero-volume candles present) and its source.
- `docs/discussions/data-layer.md` is not changed. There is no data-quality discussion doc; this plan is the reference.

Each stage stops for review before it is committed.
