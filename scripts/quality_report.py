#!/usr/bin/env python3
"""
Folder Data Quality Report

Runs the csv_quality.py checks over every candle year-file in a provider folder
(data/binance, data/coinbase) and writes the folder-wide tables as markdown:
scope, aggregate continuity by interval and year and by quote asset, recurring
gap windows, the lowest-continuity files, anomalies, year seams, per-symbol
coverage and zero-volume share. A Coinbase year-file is read from its _padded
copy when one exists.
"""

import argparse
import os
import re
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import csv_quality as cq

BINANCE_NAME = re.compile(r"(?P<symbol>[A-Z0-9]+)-(?P<interval>\d+[smhdw])-(?P<year>\d{4})-\d{2}\.csv")
COINBASE_NAME = re.compile(
    r"(?P<symbol>.+)-(?P<interval>\d+[smhdw])-(?P<year>\d{4})-01_(?P<api>exchange|advtrade)(?P<padded>_padded)?\.jsonl"
)

# Binance quote assets; a symbol's quote is the longest one it ends with
BINANCE_QUOTES = sorted(
    ["USDT", "USDC", "FDUSD", "BUSD", "TUSD", "BTC", "ETH", "BNB", "SOL", "EUR", "TRY", "BRL", "JPY"],
    key=len,
    reverse=True,
)

API_LABELS = {"csv": "Binance CSV", "exchange": "Coinbase Exchange", "advtrade": "Coinbase Advanced Trade"}

SHARED_MIN_SYMBOLS = 5
LOWEST_FILES = 20
ILLIQUID_FILES = 15
EXAMPLES = 5
MAX_ROWS = 100


@dataclass(frozen=True)
class YearFile:
    """One symbol's candles for one interval and year, as found on disk."""

    provider: str  # binance or coinbase
    symbol: str
    interval: str
    year: int
    path: Path
    api: str  # csv, exchange or advtrade
    padded: bool = False

    @property
    def label(self) -> str:
        return self.path.stem

    @property
    def step(self) -> int | None:
        return cq.interval_ms(self.interval)


def parse_name(path: Path) -> YearFile | None:
    """Parse a year-file name; None for any other file."""
    m = BINANCE_NAME.fullmatch(path.name)
    if m:
        return YearFile("binance", m["symbol"], m["interval"], int(m["year"]), path, "csv")
    m = COINBASE_NAME.fullmatch(path.name)
    if m:
        return YearFile("coinbase", m["symbol"], m["interval"], int(m["year"]), path, m["api"], bool(m["padded"]))
    return None


def quote(yf: YearFile) -> str:
    """The quote asset: the id suffix on Coinbase, the longest known suffix on Binance."""
    if yf.provider == "coinbase":
        return yf.symbol.rsplit("-", 1)[-1]
    return next((q for q in BINANCE_QUOTES if yf.symbol.endswith(q) and yf.symbol != q), "?")


def discover(root: Path, intervals: set[str] | None) -> tuple[list[YearFile], Counter]:
    """
    Find the year-files under root/<SYMBOL>/, one per symbol, interval and year;
    a Coinbase file's _padded copy replaces it. Returns the files and a count
    of the other files by kind (suffix), which are not assessed.
    """
    chosen: dict[tuple, YearFile] = {}
    ignored = Counter()
    for path in sorted(root.glob("*/*")):
        if not path.is_file():
            continue
        yf = parse_name(path)
        if yf is None:
            m = re.search(r"(_[a-z]+)?\.[A-Za-z0-9]+$", path.name)
            ignored[m.group(0) if m else path.name] += 1
            continue
        if intervals and yf.interval not in intervals:
            continue
        key = (yf.symbol, yf.interval, yf.year)
        prev = chosen.get(key)
        if prev is None:
            chosen[key] = yf
        elif prev.api == yf.api and prev.padded != yf.padded:
            chosen[key] = prev if prev.padded else yf
        else:
            raise ValueError(f"two year-files for {key}: {prev.path.name}, {yf.path.name}")
    return sorted(chosen.values(), key=lambda f: (f.symbol, f.step or 0, f.year)), ignored


def check_file(yf: YearFile) -> dict:
    """Run the csv_quality checks on one year-file and keep what the report needs."""
    try:
        data = cq.load(yf.path)
    except (OSError, UnicodeDecodeError, ValueError) as e:
        return {"file": yf, "error": str(e)}

    complete = cq.completeness(data)
    times, rows = data.times, data.rows
    # Row times are known when every row has a parseable open_time
    at = (lambda i: times[i]) if len(times) == len(rows) else (lambda i: f"row {i + 1}")
    vol = data.columns.index("volume")
    width = len(data.columns)

    r = {
        "file": yf,
        "bytes": yf.path.stat().st_size,
        "columns": data.columns,
        "rows": complete["rows"],
        "missing": complete["missing"],
        "rows_missing": complete["rows_missing"],
        "malformed": complete["malformed"],
        "units": data.units,
        "first": min(times) if times else None,
        "last": max(times) if times else None,
        "zero_volume": sum(1 for row in rows if vol < len(row) and cq.parse_number(row[vol]) == 0),
        "continuity": None,
        "gaps": [],
        "missing_examples": [],
        "malformed_examples": [],
    }

    if complete["rows_missing"]:
        bad = (i for i, row in enumerate(rows) if any(j >= len(row) or cq.parse_number(row[j]) is None for j in range(width)))
        r["missing_examples"] = [at(i) for _, i in zip(range(EXAMPLES), bad)]
    if complete["malformed"]:
        bad = (i for i, row in enumerate(rows) if len(row) != width)
        r["malformed_examples"] = [at(i) for _, i in zip(range(EXAMPLES), bad)]

    step = yf.step
    if step and times:
        c = cq.check_continuity(times, step)
        r["continuity"] = {k: c[k] for k in ("expected", "present", "missing", "duplicates", "out_of_order", "misaligned", "score")}
        r["gaps"] = c["gaps"]
        if c["duplicates"]:
            r["duplicate_times"] = sorted(t for t, n in Counter(times).items() if n > 1)[:EXAMPLES]
        if c["out_of_order"]:
            r["out_of_order_times"] = [b for a, b in zip(times, times[1:]) if b < a][:EXAMPLES]
        if c["misaligned"]:
            first = min(times)
            off = [t for t in sorted(set(times)) if (t - first) % step]
            r["misaligned_span"] = (off[0], off[-1])
    return r


def run_checks(files: list[YearFile], jobs: int) -> list[dict]:
    """Check every file in worker processes, largest first, reporting progress on stderr."""
    order = sorted(files, key=lambda f: f.path.stat().st_size, reverse=True)
    results = []
    with ProcessPoolExecutor(max_workers=jobs) as pool:
        futures = [pool.submit(check_file, f) for f in order]
        for done, future in enumerate(as_completed(futures), 1):
            results.append(future.result())
            if done % 250 == 0 or done == len(futures):
                print(f"checked {done}/{len(futures)} files", file=sys.stderr)
    return sorted(results, key=lambda r: (r["file"].symbol, r["file"].step or 0, r["file"].year))


# ------------------------
# Aggregation
# ------------------------


def tally(results: list[dict]) -> dict:
    """Sum the checks over a group of files."""
    t = {
        "files": len(results), "full": 0, "with_gaps": 0, "expected": 0, "present": 0, "missing": 0,
        "min_score": None, "cells": 0, "malformed": 0, "duplicates": 0, "out_of_order": 0, "misaligned": 0,
        "units": set(), "rows": 0, "zero_volume": 0, "symbols": set(),
    }
    for r in results:
        t["symbols"].add(r["file"].symbol)
        t["units"] |= r["units"]
        t["rows"] += r["rows"]
        t["zero_volume"] += r["zero_volume"]
        t["cells"] += sum(r["missing"])
        t["malformed"] += r["malformed"]
        c = r["continuity"]
        if c is None:
            continue
        t["full"] += c["missing"] == 0
        t["with_gaps"] += bool(r["gaps"])
        for k in ("expected", "present", "missing", "duplicates", "out_of_order", "misaligned"):
            t[k] += c[k]
        t["min_score"] = c["score"] if t["min_score"] is None else min(t["min_score"], c["score"])
    return t


def group_gaps(results: list[dict]) -> dict[str, dict[tuple[int, int, int], set[str]]]:
    """Map interval -> (first missing, last missing, candles) -> symbols with that exact gap."""
    groups: dict = defaultdict(lambda: defaultdict(set))
    for r in results:
        for gap in r["gaps"]:
            groups[r["file"].interval][gap].add(r["file"].symbol)
    return groups


def shared_windows(groups: dict, base: str) -> list[tuple[tuple[int, int, int], int, dict[str, list[int]]]]:
    """
    The base interval's gap windows missing in at least SHARED_MIN_SYMBOLS
    symbols, each with the candle counts of the other intervals' gaps that
    overlap it: [(window, symbols, {interval: counts})].
    """
    base_step = cq.interval_ms(base)
    out = []
    for (first, last, n), symbols in sorted(groups.get(base, {}).items()):
        if len(symbols) < SHARED_MIN_SYMBOLS:
            continue
        overlaps = {}
        for iv, gaps in groups.items():
            if iv == base:
                continue
            step = cq.interval_ms(iv)
            overlaps[iv] = sorted({m for f, l, m in gaps if f < last + base_step and l + step > first})
        out.append(((first, last, n), len(symbols), overlaps))
    return out


def unshared_gaps(results: list[dict], groups: dict) -> list[tuple[YearFile, tuple[int, int, int]]]:
    """Every gap whose exact window is missing in fewer than SHARED_MIN_SYMBOLS symbols."""
    return [
        (r["file"], gap)
        for r in results
        for gap in r["gaps"]
        if len(groups[r["file"].interval][gap]) < SHARED_MIN_SYMBOLS
    ]


def seams(results: list[dict]) -> list[tuple[YearFile, int, YearFile, int]]:
    """Consecutive year-files of a dataset: (file, its last candle, next file, its first candle)."""
    by_dataset = defaultdict(list)
    for r in results:
        if r["first"] is not None:
            by_dataset[(r["file"].symbol, r["file"].interval)].append(r)
    out = []
    for rs in by_dataset.values():
        rs.sort(key=lambda r: r["file"].year)
        out.extend((a["file"], a["last"], b["file"], b["first"]) for a, b in zip(rs, rs[1:]))
    return out


# ------------------------
# Formatting
# ------------------------


def num(n: int) -> str:
    return f"{n:,}"


def minute(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")


def instant(ms: int) -> str:
    """UTC time with seconds, and ms when not whole."""
    dt = datetime.fromtimestamp(ms / 1000, timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S") + (f".{ms % 1000:03d}" if ms % 1000 else "")


def day(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d")


def example(v) -> str:
    return minute(v) if isinstance(v, int) else str(v)


def table(header: list[str], rows: list[list]) -> list[str]:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return lines


def capped(rows: list, what: str) -> tuple[list, list[str]]:
    """Keep the first MAX_ROWS rows, with a note when more were dropped."""
    if len(rows) <= MAX_ROWS:
        return rows, []
    return rows[:MAX_ROWS], ["", f"First {MAX_ROWS} of {num(len(rows))} {what}."]


def interval_order(intervals) -> list[str]:
    return sorted(intervals, key=lambda iv: (cq.interval_ms(iv) or 0, iv))


# ------------------------
# Report sections
# ------------------------


def section_scope(results: list[dict], ignored: Counter) -> list[str]:
    files = [r["file"] for r in results]
    symbols = {f.symbol for f in files}
    quotes = Counter(quote(f) for f in {f.symbol: f for f in files}.values())
    intervals = interval_order({f.interval for f in files})
    datasets = {(f.symbol, f.interval) for f in files}
    size = sum(r.get("bytes", 0) for r in results)
    formats = Counter((f.api, f.padded) for f in files)

    lines = ["## Scope", ""]
    lines.append(f"- Symbols: **{num(len(symbols))}**. " + " · ".join(f"{q} {n}" for q, n in quotes.most_common()) + ".")
    lines.append(
        f"- Intervals: {', '.join(intervals)}. That makes **{num(len(datasets))} datasets** in "
        f"**{num(len(files))} files**, {size / 1e9:.1f} GB."
    )
    parts = []
    for api in ("csv", "exchange", "advtrade"):
        total = formats[(api, False)] + formats[(api, True)]
        if total:
            padded = f" ({num(formats[(api, True)])} from their `_padded` copy)" if formats[(api, True)] else ""
            parts.append(f"{API_LABELS[api]} {num(total)}{padded}")
    lines.append("- Formats: " + " · ".join(parts) + ".")
    units = sorted(set().union(*(r["units"] for r in results)) if results else set())
    lines.append(f"- Timestamp units: {', '.join(units) or 'none'}.")
    if ignored:
        lines.append(
            f"- Not assessed: {num(sum(ignored.values()))} other files in the symbol folders ("
            + " · ".join(f"`{k}` {num(n)}" for k, n in sorted(ignored.items())) + ")."
        )

    firsts, lasts = {}, {}
    for r in results:
        if r["first"] is None:
            continue
        s = r["file"].symbol
        firsts[s] = min(firsts.get(s, r["first"]), r["first"])
        lasts[s] = max(lasts.get(s, r["last"]), r["last"])
    if firsts:
        by_year = Counter(day(t)[:4] for t in firsts.values())
        years = sorted(by_year)
        lines += ["", "Symbols by first year of data:", ""]
        lines += table(["First year", *years], [["Symbols", *(by_year[y] for y in years)]])
        by_day = Counter(day(t) for t in lasts.values())
        top = by_day.most_common(5)
        lines += ["", "Symbols by date of last candle (top 5):", ""]
        lines += table(["Last candle", *(d for d, _ in top)], [["Symbols", *(n for _, n in top)]])
        if len(by_day) > len(top):
            lines += ["", f"{num(sum(by_day.values()) - sum(n for _, n in top))} other symbols end on {len(by_day) - len(top)} other dates."]
    return lines


def section_aggregate(results: list[dict]) -> list[str]:
    lines = [
        "## Data quality: aggregate",
        "",
        "*Continuity* = present ÷ expected candles between a file's first and last candle, as `csv_quality.py` "
        "defines it. Off-grid candles (*misaligned*) do not count as present.",
        "",
    ]
    header = [
        "Interval", "Year", "Files", "100% continuity", "Files w/ gaps", "Expected", "Present", "Missing",
        "Agg. continuity", "Min continuity", "Missing cells", "Malformed", "Dups", "Out-of-order", "Misaligned", "ts unit",
    ]

    def row(iv, year, t, bold=False):
        cells = [
            iv, year, t["files"], t["full"], t["with_gaps"], num(t["expected"]), num(t["present"]), num(t["missing"]),
            f"{t['present'] / t['expected'] * 100:.4f}%" if t["expected"] else "N/A",
            f"{t['min_score']:.2f}%" if t["min_score"] is not None else "N/A",
            num(t["cells"]), num(t["malformed"]), num(t["duplicates"]), num(t["out_of_order"]), num(t["misaligned"]),
        ]
        if bold:
            return [f"**{c}**" for c in cells] + [""]
        return cells + [" + ".join(sorted(t["units"]))]

    by_iv = defaultdict(lambda: defaultdict(list))
    for r in results:
        by_iv[r["file"].interval][r["file"].year].append(r)
    rows = []
    for iv in interval_order(by_iv):
        years = by_iv[iv]
        rows += [row(iv, y, tally(years[y])) for y in sorted(years)]
        rows.append(row(iv, "all", tally([r for y in years.values() for r in y]), bold=True))
    lines += table(header, rows)

    by_quote = defaultdict(list)
    for r in results:
        by_quote[quote(r["file"])].append(r)
    tallies = sorted(((q, tally(rs)) for q, rs in by_quote.items()), key=lambda qt: (-len(qt[1]["symbols"]), qt[0]))
    lines += ["", "### By quote asset (all intervals and years)", ""]
    lines += table(
        ["Quote", "Symbols", "Files", "Files w/ gaps", "Expected", "Missing", "Agg. continuity"],
        [
            [q, len(t["symbols"]), t["files"], t["with_gaps"], num(t["expected"]), num(t["missing"]),
             f"{t['present'] / t['expected'] * 100:.4f}%" if t["expected"] else "N/A"]
            for q, t in tallies
        ],
    )
    return lines


def section_gaps(results: list[dict]) -> list[str]:
    groups = group_gaps(results)
    lines = ["## Recurring gaps", ""]
    if not groups:
        return lines + ["No file has a gap."]

    base = interval_order(groups)[0]
    others = [iv for iv in interval_order({r["file"].interval for r in results}) if iv != base]
    windows = shared_windows(groups, base)
    lines.append(
        f"Windows missing from ≥{SHARED_MIN_SYMBOLS} symbols at the same time, from every file's full gap list, "
        f"which points to an exchange-side outage rather than a problem with one market. Each row is one {base} window, "
        f"with the candle counts of the {', '.join(others) or 'other'} gaps that overlap it."
    )
    lines.append("")
    if windows:
        lines += table(
            [f"Window (UTC, first → last missing {base} candle)", f"{base} candles", f"{base} symbols", *(f"{iv} candles" for iv in others)],
            [
                [f"{minute(f)} → {minute(l)}", num(n), symbols, *(", ".join(num(m) for m in ov.get(iv, [])) or "—" for iv in others)]
                for (f, l, n), symbols, ov in windows
            ],
        )
    else:
        lines.append(f"No {base} window is missing from ≥{SHARED_MIN_SYMBOLS} symbols.")

    alone = unshared_gaps(results, groups)
    lines += ["", f"**Gaps not shared by ≥{SHARED_MIN_SYMBOLS} symbols:** {num(len(alone))}."]
    if alone:
        rows, note = capped(
            sorted(([f.label, minute(g[0]), minute(g[1]), num(g[2])] for f, g in alone), key=lambda row: row[0]),
            "gaps, by file",
        )
        lines += [""] + table(["File", "First missing", "Last missing", "Candles"], rows) + note
    return lines


def section_lowest(results: list[dict]) -> list[str]:
    lines = [f"## Lowest-continuity files (top {LOWEST_FILES})", ""]
    low = sorted(
        (r for r in results if r["continuity"] and r["continuity"]["missing"]),
        key=lambda r: (r["continuity"]["score"], r["file"].label),
    )[:LOWEST_FILES]
    if not low:
        return lines + ["Every file has 100% continuity."]
    rows = []
    for r in low:
        c = r["continuity"]
        g = max(r["gaps"], key=lambda g: (g[2], -g[0]))
        rows.append([
            r["file"].label, f"{c['score']:.2f}%", num(len(r["gaps"])), num(c["missing"]), num(c["misaligned"]),
            f"{minute(g[0])} → {minute(g[1])} ({num(g[2])})",
        ])
    return lines + table(["File", "Continuity", "Gaps", "Missing", "Misaligned", "Largest gap"], rows)


def section_anomalies(results: list[dict], errors: list[dict]) -> list[str]:
    lines = ["## Anomalies", ""]

    off = [r for r in results if r.get("misaligned_span")]
    lines.append(f"**Off-grid candles ({num(len(off))} files).** Open times that are not a whole number of intervals after the file's first candle. They do not count as present.")
    if off:
        rows, note = capped(
            [[r["file"].label, num(r["continuity"]["misaligned"]), instant(r["misaligned_span"][0]), instant(r["misaligned_span"][1])] for r in off],
            "files",
        )
        lines += [""] + table(["File", "Off-grid rows", "First", "Last"], rows) + note

    dup = [r for r in results if r["continuity"] and (r["continuity"]["duplicates"] or r["continuity"]["out_of_order"])]
    lines += ["", f"**Duplicate and out-of-order rows ({num(len(dup))} files).** Duplicates do not lower continuity, but a loader reads the candle twice; an out-of-order row is a timestamp step backwards."]
    if dup:
        rows, note = capped(
            [[
                r["file"].label, num(r["continuity"]["duplicates"]), num(r["continuity"]["out_of_order"]),
                ", ".join(minute(t) for t in r.get("duplicate_times", [])) or "—",
                ", ".join(minute(t) for t in r.get("out_of_order_times", [])) or "—",
            ] for r in dup],
            "files",
        )
        lines += [""] + table(["File", "Duplicates", "Out-of-order", "Duplicated open_time (UTC)", "Out-of-order open_time (UTC)"], rows) + note

    holes = [r for r in results if r["rows_missing"]]
    lines += ["", f"**Missing cells ({num(len(holes))} files).** Cells that are absent, empty, non-numeric or non-finite."]
    if holes:
        by_iv = defaultdict(list)
        for r in holes:
            by_iv[r["file"].interval].append(r)
        summary = []
        for iv in interval_order(by_iv):
            per_column = Counter()
            for r in by_iv[iv]:
                per_column.update({c: n for c, n in zip(r["columns"], r["missing"]) if n})
            summary.append([
                iv, num(len(by_iv[iv])), num(sum(r["rows_missing"] for r in by_iv[iv])),
                num(sum(per_column.values())), " · ".join(f"{c} {num(n)}" for c, n in per_column.most_common()),
            ])
        lines += [""] + table(["Interval", "Files", "Rows with missing cells", "Missing cells", "By column"], summary)
        rows, note = capped(
            [[
                r["file"].label, num(r["rows_missing"]),
                " · ".join(f"{c} {num(n)}" for c, n in zip(r["columns"], r["missing"]) if n),
                ", ".join(example(v) for v in r["missing_examples"]),
            ] for r in sorted(holes, key=lambda r: (-r["rows_missing"], r["file"].label))],
            "files, most rows first",
        )
        lines += [""] + table(["File", "Rows with missing cells", "By column", f"First {EXAMPLES} (UTC)"], rows) + note

    bad = [r for r in results if r["malformed"]]
    lines += ["", f"**Malformed rows ({num(len(bad))} files).** Rows whose cell count differs from the format's columns."]
    if bad:
        rows, note = capped(
            [[r["file"].label, num(r["malformed"]), ", ".join(example(v) for v in r["malformed_examples"])] for r in bad],
            "files",
        )
        lines += [""] + table(["File", "Malformed rows", f"First {EXAMPLES}"], rows) + note

    if errors:
        lines += ["", f"**Unreadable files ({num(len(errors))}).**", ""]
        lines += table(["File", "Error"], [[r["file"].path.name, r["error"]] for r in errors])
    return lines


def section_seams(results: list[dict]) -> list[str]:
    all_seams = seams(results)
    off = []
    for a, last, b, first in all_seams:
        step = a.step
        if step and first - last != step:
            missing = (first - last) // step - 1 if first > last else None
            off.append([
                f"{a.symbol} {a.interval}", f"{a.year} → {b.year}", minute(last), minute(first),
                num(missing) if missing is not None else "overlap",
            ])
    lines = [
        "## Year seams",
        "",
        f"The last candle of each year-file against the first candle of the dataset's next year-file: "
        f"{num(len(all_seams))} seams, {num(len(all_seams) - len(off))} exactly one interval apart.",
    ]
    if off:
        rows, note = capped(off, "seams")
        lines += [""] + table(["Dataset", "Years", "Last candle", "Next first candle", "Missing candles"], rows) + note
    return lines


def section_symbols(results: list[dict]) -> list[str]:
    intervals = interval_order({r["file"].interval for r in results})
    finest = intervals[0] if intervals else None
    by_symbol = defaultdict(list)
    for r in results:
        by_symbol[r["file"].symbol].append(r)
    quotes = Counter(quote(rs[0]["file"]) for rs in by_symbol.values())

    rows = []
    for symbol, rs in by_symbol.items():
        timed = [r for r in rs if r["first"] is not None]
        cells = []
        for iv in intervals:
            scored = [(r["continuity"]["score"], r["file"].year) for r in rs if r["file"].interval == iv and r["continuity"]]
            if not scored:
                cells.append("—")
                continue
            score, year = min(scored)
            cells.append("100%" if score == 100 else f"{score:.2f}% ({year})")
        fine = tally([r for r in rs if r["file"].interval == finest])
        q = quote(rs[0]["file"])
        first = min(r["first"] for r in timed) if timed else None
        rows.append((
            (-quotes[q], q, first or 0, symbol),
            [symbol, q, day(first) if timed else "—", day(max(r["last"] for r in timed)) if timed else "—", len(rs), *cells,
             f"{fine['zero_volume'] / fine['rows'] * 100:.1f}%" if fine["rows"] else "—"],
        ))
    lines = [
        "## Per-symbol coverage and continuity",
        "",
        "*From / To* = first and last candle, any interval. Interval columns = the lowest continuity of that dataset "
        f"across its years, with the year when it is below 100%. *{finest} zero-volume* = share of {finest} candles with "
        "volume 0, all years.",
        "",
    ]
    return lines + table(
        ["Symbol", "Quote", "From", "To", "Files", *intervals, f"{finest} zero-volume"],
        [row for _, row in sorted(rows)],
    )


def section_zero_volume(results: list[dict]) -> list[str]:
    lines = [
        "## Zero-volume candles",
        "",
        "Candles with volume 0. Continuity counts them as present, but they have no trades, so they matter for "
        "illiquid markets. *Rows* includes off-grid and duplicate rows.",
    ]
    if any(r["file"].padded for r in results):
        lines[-1] += " Padded candles (from `_padded` copies) have volume 0 and are counted here."
    by_iv = defaultdict(lambda: defaultdict(list))
    for r in results:
        by_iv[r["file"].interval][r["file"].year].append(r)

    def share(r):
        return r["zero_volume"] / r["rows"] if r["rows"] else 0

    rows = []
    for iv in interval_order(by_iv):
        for year in sorted(by_iv[iv]):
            rs = by_iv[iv][year]
            t = tally(rs)
            rows.append([
                iv, year, num(t["rows"]), num(t["zero_volume"]),
                f"{t['zero_volume'] / t['rows'] * 100:.3f}%" if t["rows"] else "N/A",
                sum(share(r) > 0.01 for r in rs), sum(share(r) > 0.10 for r in rs),
            ])
    lines += [""] + table(["Interval", "Year", "Rows", "Zero-volume candles", "Share", "Files >1%", "Files >10%"], rows)

    finest = interval_order(by_iv)[0] if by_iv else None
    top = sorted(
        (r for r in results if r["file"].interval == finest and r["zero_volume"]),
        key=lambda r: (-share(r), r["file"].label),
    )[:ILLIQUID_FILES]
    if top:
        lines += ["", f"Most illiquid {finest} files (by zero-volume share):", ""]
        lines += table(
            ["File", "Zero-volume candles", "Share"],
            [[r["file"].label, f"{num(r['zero_volume'])} / {num(r['rows'])}", f"{share(r) * 100:.2f}%"] for r in top],
        )
    return lines


def report(root: Path, results: list[dict], ignored: Counter, now: datetime) -> str:
    """Build the markdown report."""
    providers = sorted({r["file"].provider for r in results})
    name = " and ".join(p.capitalize() for p in providers) or "No"
    ok = [r for r in results if "error" not in r]
    errors = [r for r in results if "error" in r]
    intro = (
        f"Generated {now:%Y-%m-%d %H:%M} UTC by `scripts/quality_report.py` from every year-file under "
        f"`{root}/<SYMBOL>/`, using the checks of `scripts/csv_quality.py`."
    )
    if any(r["file"].padded for r in results):
        intro += " A Coinbase year-file is read from its `_padded` copy when one exists."
    sections = [
        [f"# {name} candles in `{root}`: quality report", "", intro],
        section_scope(ok, ignored),
        section_aggregate(ok),
        section_gaps(ok),
        section_lowest(ok),
        section_anomalies(ok, errors),
        section_seams(ok),
        section_symbols(ok),
        section_zero_volume(ok),
    ]
    return "\n\n".join("\n".join(s) for s in sections) + "\n"


def parse_args():
    parser = argparse.ArgumentParser(description="Write the data quality report of a provider's candle folder")
    parser.add_argument("dir", help="Provider folder, e.g. data/binance or data/coinbase")
    parser.add_argument("--interval", help="Comma-separated intervals to include (default: all found)")
    parser.add_argument("--jobs", type=int, default=min(os.cpu_count() or 1, 8), help="Worker processes (default: min(CPUs, 8))")
    parser.add_argument("--out", help="Markdown file to write (default: stdout)")
    return parser.parse_args()


def main():
    args = parse_args()
    root = Path(args.dir)
    if not root.is_dir():
        print(f"Error: Not a directory: {root}", file=sys.stderr)
        return 1
    intervals = set(args.interval.split(",")) if args.interval else None
    try:
        files, ignored = discover(root, intervals)
    except ValueError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    if not files:
        print(f"Error: No year-files under {root}", file=sys.stderr)
        return 1

    print(f"checking {len(files)} files with {args.jobs} jobs", file=sys.stderr)
    results = run_checks(files, args.jobs)
    text = report(root, results, ignored, datetime.now(timezone.utc))
    if args.out:
        Path(args.out).write_text(text)
        print(f"wrote {args.out}", file=sys.stderr)
    else:
        sys.stdout.write(text)
    return 1 if any("error" in r for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
