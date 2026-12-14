#!/usr/bin/env python3
"""
Candle Data Quality Script

Checks a candle file for completeness (missing column values per row) and
continuity (missing candles between the first and last open_time), and prints
a report to the terminal.

An ingestion layer parses each provider's format into standard candles: rows of
cells in time order with ms open_times. The checks are the same for every
provider. Formats: Binance kline CSVs, and Coinbase Exchange and Advanced Trade
.jsonl files (raw or _padded).
"""

import argparse
import csv
import json
import math
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

# Binance kline CSV layout (12 columns, no header)
BINANCE_COLUMNS = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_volume",
    "trades",
    "taker_buy_base",
    "taker_buy_quote",
    "ignore",
]

# Coinbase Exchange candle: [time, low, high, open, close, volume], time in s
EXCHANGE_COLUMNS = ["open_time", "low", "high", "open", "close", "volume"]

# Coinbase Advanced Trade candle: {"start", "low", "high", "open", "close", "volume"}, start in s
ADVTRADE_COLUMNS = ["open_time", "open", "high", "low", "close", "volume"]
ADVTRADE_KEYS = ["start", "open", "high", "low", "close", "volume"]

# {ID}-{INTERVAL}-{YYYY}-01_{API}.jsonl, or its _padded copy
COINBASE_NAME = re.compile(r"_(exchange|advtrade)(?:_padded)?\.jsonl$")

# Timestamps at or above this are microseconds (Binance spot archives from 2025-01)
MICROS_THRESHOLD = 10**14

UNIT_MS = {"s": 1_000, "m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}

# Interval token as used by Binance, e.g. 5m, 1h, 1d, 1M (calendar month)
INTERVAL_TOKEN = re.compile(r"\d+[smhdwM]")
INTERVAL_IN_NAME = re.compile(r"-(\d+[smhdwM])-")

MAX_GAPS_SHOWN = 10


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Report completeness and continuity of a candle file: a Binance kline CSV or a Coinbase .jsonl"
    )
    parser.add_argument("input_file", help="Path to a kline CSV or Coinbase _exchange/_advtrade .jsonl file")
    parser.add_argument(
        "--interval",
        help="Candle interval (e.g. 1m, 5m, 1h, 1d); defaults to the filename token, then inferred",
        default=None,
    )
    return parser.parse_args()


def interval_ms(token: str) -> int | None:
    """Convert an interval token to ms. Returns None for calendar months (1M) or zero."""
    m = re.fullmatch(r"(\d+)([smhdw])", token)
    if not m or int(m.group(1)) == 0:
        return None
    return int(m.group(1)) * UNIT_MS[m.group(2)]


def format_duration(ms: int) -> str:
    """Format a duration as e.g. '365d 23h', omitting zero parts."""
    secs = ms // 1000
    parts = []
    for unit, size in (("d", 86_400), ("h", 3_600), ("m", 60), ("s", 1)):
        n, secs = divmod(secs, size)
        if n:
            parts.append(f"{n}{unit}")
    return " ".join(parts) or "0s"


def format_ts(ms: int) -> str:
    """Format a ms epoch timestamp as UTC; falls back to the raw value if out of range."""
    try:
        return datetime.fromtimestamp(ms // 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    except (OverflowError, OSError, ValueError):
        return str(ms)


def parse_number(cell) -> float | None:
    """Parse a numeric cell; absent, empty, non-numeric and non-finite values are None."""
    try:
        value = float(cell)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def normalise_ts(value: int) -> tuple[int, str]:
    """Return (ms timestamp, source unit), scaling microsecond values down to ms."""
    if value >= MICROS_THRESHOLD:
        return value // 1000, "µs"
    return value, "ms"


def detect_interval(path: Path, timestamps: list[int], override: str | None) -> tuple[str, int | None, str]:
    """
    Resolve the candle interval: the --interval override, then the filename
    token ({SYMBOL}-{INTERVAL}-{YYYY-MM}.csv, {ID}-{INTERVAL}-{YYYY}-01_{API}.jsonl),
    then the most common positive delta between sorted unique timestamps.

    Returns (label, step in ms or None when unsupported, source).
    """
    if override:
        return override, interval_ms(override), "--interval"

    m = INTERVAL_IN_NAME.search(path.name)
    if m:
        return m.group(1), interval_ms(m.group(1)), "filename"

    unique = sorted(set(timestamps))
    deltas = Counter(b - a for a, b in zip(unique, unique[1:]))
    if deltas:
        step = deltas.most_common(1)[0][0]
        return format_duration(step), step, "inferred"

    return "unknown", None, "none"


@dataclass
class Candles:
    """
    A candle file in standard form. Rows are lists of cells in time order (the
    provider's order, reversed for Coinbase's newest-first files); a row's cells
    follow columns, open_time first, and its length is the source's cell count.
    Times are the parseable open_times in ms, in row order; units are the source
    timestamp units seen.
    """

    columns: list[str]
    rows: list[list]
    times: list[int]
    units: set[str]
    header: list[str] | None = None


def load(path: Path) -> Candles:
    """Parse a candle file with the parser its name selects."""
    if path.suffix == ".csv":
        return load_binance(path)
    m = COINBASE_NAME.search(path.name)
    if m is None:
        raise ValueError(f"unknown format: want a .csv or an _exchange/_advtrade .jsonl, got {path.name}")
    return load_exchange(path) if m.group(1) == "exchange" else load_advtrade(path)


def load_binance(path: Path) -> Candles:
    """
    Parse a Binance kline CSV. Blank lines are ignored, and a leading row with
    no numeric cells is treated as a header and skipped. µs open_times are
    scaled to ms.
    """
    width = len(BINANCE_COLUMNS)
    rows, times, units, header = [], [], set(), None

    with open(path, newline="") as f:
        for row in csv.reader(f):
            if not any(cell.strip() for cell in row):
                continue
            if not rows and header is None and all(parse_number(cell) is None for cell in row[:width]):
                header = row
                continue

            rows.append(row)
            t = parse_number(row[0]) if row else None
            if t is not None:
                ts, unit = normalise_ts(int(t))
                times.append(ts)
                units.add(unit)

    return Candles(BINANCE_COLUMNS, rows, times, units, header)


def coinbase_pages(path: Path):
    """Yield (line number, parsed body) for each non-blank line of a Coinbase .jsonl."""
    with open(path) as f:
        for n, line in enumerate(f, 1):
            if line.strip():
                yield n, json.loads(line)


def load_exchange(path: Path) -> Candles:
    """Parse a Coinbase Exchange .jsonl: one [[time, low, high, open, close, volume], ...] body per line."""
    rows = []
    for n, page in coinbase_pages(path):
        if not isinstance(page, list) or not all(isinstance(c, list) for c in page):
            raise ValueError(f"line {n}: want an array of candle arrays")
        rows.extend(page)
    return coinbase_candles(EXCHANGE_COLUMNS, rows)


def load_advtrade(path: Path) -> Candles:
    """
    Parse a Coinbase Advanced Trade .jsonl: one {"candles": [{...}, ...]} body
    per line. A missing key is a missing cell; unknown keys are appended as
    extra cells, so the row counts as malformed.
    """
    keys = set(ADVTRADE_KEYS)
    rows = []
    for n, page in coinbase_pages(path):
        candles = page.get("candles") if isinstance(page, dict) else None
        if not isinstance(candles, list) or not all(isinstance(c, dict) for c in candles):
            raise ValueError(f'line {n}: want {{"candles": [candle objects]}}')
        for c in candles:
            row = [c.get(k) for k in ADVTRADE_KEYS]
            if c.keys() != keys:
                row += [v for k, v in c.items() if k not in keys]
            rows.append(row)
    return coinbase_candles(ADVTRADE_COLUMNS, rows)


def coinbase_candles(columns: list[str], rows: list[list]) -> Candles:
    """Build Candles from newest-first Coinbase rows with open_times in s."""
    rows.reverse()
    times = []
    for row in rows:
        t = parse_number(row[0]) if row else None
        if t is not None:
            times.append(int(t) * 1000)
    return Candles(columns, rows, times, {"s"} if times else set())


def completeness(candles: Candles) -> dict:
    """
    Count missing cells per column, rows with any missing cell, and malformed
    rows. A cell is missing if absent (short row), empty, non-numeric or
    non-finite; a row is malformed if its cell count differs from the columns.
    """
    width = len(candles.columns)
    missing = [0] * width
    rows_missing = malformed = 0

    for row in candles.rows:
        if len(row) != width:
            malformed += 1
        row_missing = False
        for i in range(width):
            if i >= len(row) or parse_number(row[i]) is None:
                missing[i] += 1
                row_missing = True
        rows_missing += row_missing

    return {
        "rows": len(candles.rows),
        "missing": missing,
        "rows_missing": rows_missing,
        "malformed": malformed,
    }


def check_continuity(timestamps: list[int], step: int) -> dict:
    """
    Measure continuity of open_times over [first, last] at a fixed step.

    The score is present / expected, where present counts unique timestamps on
    the step grid anchored at the first candle. Duplicates, out-of-order rows
    and misaligned timestamps are reported but do not affect the score.
    Gaps are (first missing, last missing, missing candles) tuples.
    """
    unique = sorted(set(timestamps))
    first, last = unique[0], unique[-1]
    aligned = [t for t in unique if (t - first) % step == 0]
    expected = (last - first) // step + 1

    # Sentinel one step past the last grid slot so trailing missing slots form a gap
    end_slot = first + (expected - 1) * step
    bounds = aligned + ([end_slot + step] if aligned[-1] != end_slot else [])

    gaps = [
        (a + step, b - step, (b - a) // step - 1)
        for a, b in zip(bounds, bounds[1:])
        if b - a > step
    ]

    return {
        "expected": expected,
        "present": len(aligned),
        "missing": expected - len(aligned),
        "gaps": gaps,
        "duplicates": len(timestamps) - len(unique),
        "out_of_order": sum(1 for a, b in zip(timestamps, timestamps[1:]) if b < a),
        "misaligned": len(unique) - len(aligned),
        "score": len(aligned) / expected * 100,
    }


def pct(n: int, total: int) -> str:
    """Format n / total as a percentage."""
    return f"{n / total * 100:.2f}%" if total else "N/A"


def candles(n: int) -> str:
    """Format a candle count, e.g. '1 candle', '3 candles'."""
    return f"{n} candle{'s' if n != 1 else ''}"


def ratio(n: int, total: int) -> str:
    """Format 'n / total   pct'."""
    return f"{f'{n} / {total}':<20}{pct(n, total)}"


def print_report(
    path: Path,
    data: Candles,
    complete: dict,
    interval: tuple[str, int | None, str],
    continuity: dict | None,
):
    """Print the completeness and continuity report."""
    label, step, source = interval
    timestamps = data.times
    columns = data.columns
    rows = complete["rows"]
    first = min(timestamps) if timestamps else None
    last = max(timestamps) if timestamps else None

    units = sorted(data.units)
    unit_text = " + ".join(units) + (" (mixed)" if len(units) > 1 else "") if units else "N/A"

    print(f"Data quality: {path}")
    print(f"  {'Interval':<11}{label} ({source})")
    print(f"  {'Start':<11}{format_ts(first) if first is not None else 'N/A'}")
    print(f"  {'End':<11}{format_ts(last) if last is not None else 'N/A'}")
    print(f"  {'Span':<11}{format_duration(last - first) if first is not None else 'N/A'}")
    print(
        f"  {'Rows':<11}{rows}   header: {'yes' if data.header else 'none'}"
        f"   timestamp unit: {unit_text}"
    )

    cells = rows * len(columns)
    print()
    print("Completeness")
    print(f"  {'Rows with missing data':<28}{ratio(complete['rows_missing'], rows)}")
    print(f"  {'Missing cells':<28}{ratio(sum(complete['missing']), cells)}")
    print(f"  {f'Malformed rows (≠{len(columns)} cols)':<28}{ratio(complete['malformed'], rows)}")
    print()
    print(f"  {'column':<18}{'missing':>10}{'%':>10}")
    for name, n in zip(columns, complete["missing"]):
        print(f"  {name:<18}{n:>10}{pct(n, rows):>10}")

    print()
    print("Continuity")
    if step is None:
        print(f"  skipped: unsupported interval '{label}' (fixed-length intervals only)")
        print(f"  {'Continuity score':<19}N/A")
        return
    if continuity is None:
        print("  skipped: fewer than 2 parseable open_time values")
        print(f"  {'Continuity score':<19}N/A")
        return

    c = continuity
    largest = max(c["gaps"], key=lambda g: g[2]) if c["gaps"] else None
    print(f"  {'Expected candles':<19}{c['expected']}")
    print(f"  {'Present':<19}{c['present']}")
    print(f"  {'Missing':<19}{c['missing']:<11}{pct(c['missing'], c['expected'])}")
    print(
        f"  {'Gaps':<19}{len(c['gaps']):<11}largest: "
        f"{candles(largest[2]) if largest else '—'}"
    )
    print(f"  {'Duplicates':<19}{c['duplicates']}")
    print(f"  {'Out of order':<19}{c['out_of_order']}")
    print(f"  {'Misaligned':<19}{c['misaligned']}")
    print(f"  {'Continuity score':<19}{c['score']:.2f}%")

    if c["gaps"]:
        top = sorted(c["gaps"], key=lambda g: (-g[2], g[0]))[:MAX_GAPS_SHOWN]
        print()
        print(f"  Largest gaps (top {len(top)} of {len(c['gaps'])})")
        for start, end, n in top:
            print(f"  {format_ts(start)} → {format_ts(end)}   {candles(n)}")


def main():
    args = parse_args()

    path = Path(args.input_file)
    if not path.is_file():
        print(f"Error: File not found: {path}")
        return 1

    if args.interval and not INTERVAL_TOKEN.fullmatch(args.interval):
        print(f"Error: Invalid interval '{args.interval}', want e.g. 1m, 5m, 1h, 1d")
        return 1

    try:
        data = load(path)
    except (OSError, UnicodeDecodeError, csv.Error, ValueError) as e:
        print(f"Error: Failed to read {path}: {e}")
        return 1

    if not data.rows:
        print(f"Error: No data rows in {path}")
        return 1

    interval = detect_interval(path, data.times, args.interval)
    step = interval[1]

    continuity = None
    if step is not None and len(data.times) >= 2:
        continuity = check_continuity(data.times, step)

    print_report(path, data, completeness(data), interval, continuity)
    return 0


if __name__ == "__main__":
    exit(main())
