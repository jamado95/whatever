#!/usr/bin/env python3
"""
Coinbase Padding Script

Pads the raw Coinbase candles in data/coinbase/ so that every interval between a series' first and
last candle has a candle, as in Binance archives. Coinbase returns no candle for an interval without
trades (Advanced Trade never, Exchange only outside one response's trades), so each missing
interval gets a flat zero-volume candle at the previous close.

Raw files are never changed. A year-file with at least one gap gets a padded copy beside it,
{ID}-{INTERVAL}-{YYYY}-01_{API}_padded.jsonl, in that API's body format: the raw pages in order, raw
candles byte for byte, with each padded candle inserted, newest first, into the page holding the
candle above its gap. Padding above a year's newest candle goes in an extra first page. Copies are
rebuilt from the raw files on every run, and a stale copy of a year that no longer has a gap is
removed.
"""

import argparse
import json
import os
import re
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

STEPS = {"1m": 60, "5m": 300, "1h": 3600, "1d": 86400}

RAW_NAME = re.compile(r"(?P<id>.+)-(?P<interval>1m|5m|1h|1d)-(?P<year>\d{4})-01_(?P<api>exchange|advtrade)\.jsonl")


class Exchange:
    """Exchange bodies: [[time, low, high, open, close, volume], ...], numbers as JSON numbers."""

    name = "exchange"
    element = re.compile(r"\[\d[^\[\]]*\]")

    @staticmethod
    def candles(line: str) -> list[tuple[int, str]]:
        """(open time in s, raw close text) per candle, in body order."""
        rows = json.loads(line, parse_float=str, parse_int=str)
        return [(int(r[0]), r[4]) for r in rows]

    @staticmethod
    def padded(t: int, price: str) -> str:
        return f"[{t},{price},{price},{price},{price},0]"

    @staticmethod
    def body(elements: list[str]) -> str:
        return "[" + ",".join(elements) + "]"


class Advtrade:
    """Advanced Trade bodies: {"candles": [{"start", "low", "high", "open", "close", "volume"}, ...]}, all strings."""

    name = "advtrade"
    element = re.compile(r"\{\"start\":[^{}]*\}")

    @staticmethod
    def candles(line: str) -> list[tuple[int, str]]:
        """(open time in s, raw close text) per candle, in body order; open when close is empty."""
        return [(int(c["start"]), c["close"] or c["open"]) for c in json.loads(line)["candles"]]

    @staticmethod
    def padded(t: int, price: str) -> str:
        return f'{{"start":"{t}","low":"{price}","high":"{price}","open":"{price}","close":"{price}","volume":"0"}}'

    @staticmethod
    def body(elements: list[str]) -> str:
        return '{"candles":[' + ",".join(elements) + "]}"


APIS = {Exchange.name: Exchange, Advtrade.name: Advtrade}


def year_start(year: int) -> int:
    return int(datetime(year, 1, 1, tzinfo=timezone.utc).timestamp())


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Pad raw Coinbase candles with zero-volume candles")
    parser.add_argument("--dir", default="./data/coinbase", help="Coinbase data directory (default: ./data/coinbase)")
    parser.add_argument("--product", default="all", help="Comma-separated product ids, or 'all' (default)")
    parser.add_argument("--interval", default="1d,1h,5m,1m", help="Comma-separated intervals (default: 1d,1h,5m,1m)")
    parser.add_argument("--jobs", type=int, default=os.cpu_count(), help="Series padded in parallel (default: CPU count)")
    return parser.parse_args()


class YearFile:
    """One raw year-file while its series is padded: raw lines plus the padding each page receives."""

    def __init__(self, year: int, api: type, path: Path):
        self.year = year
        self.start = year_start(year)
        self.end = year_start(year + 1)
        self.api = api
        self.path = path
        self.lines = path.read_text().splitlines()
        self.pads = [[] for _ in self.lines]  # (time, text) per page, newest first
        self.top = []  # padding above the year's newest candle, newest first

    def padded_count(self) -> int:
        return len(self.top) + sum(len(p) for p in self.pads)

    def render(self) -> list[str] | None:
        """The padded file's lines, or None when the year has no gap."""
        if not self.padded_count():
            return None
        out = [self.api.body([text for _, text in self.top])] if self.top else []
        for line, pad in zip(self.lines, self.pads):
            out.append(self.splice(line, pad) if pad else line)
        return out

    def splice(self, line: str, pad: list[tuple[int, str]]) -> str:
        """Insert padded candles into a raw page, keeping its candles and their bytes."""
        matches = list(self.api.element.finditer(line))
        times = [t for t, _ in self.api.candles(line)]
        if len(matches) != len(times):
            raise ValueError(f"{self.path}: cannot split a page into its {len(times)} candles")
        merged = sorted([(t, m.group()) for t, m in zip(times, matches)] + pad, key=lambda e: -e[0])
        return line[: matches[0].start()] + ",".join(text for _, text in merged) + line[matches[-1].end() :]


def pad_series(files: list[tuple[int, str, Path]], step: int):
    """
    Pad one series (a product and interval) given its raw year-files as (year, api, path).

    Walks the candles newest first across the year-files; every interval missing between two
    candles becomes a padded candle at the older candle's close. A padded candle goes in the page
    of the candle above it when both are in the same year, else in the extra first page of its own
    year. Yields (year-file, padded lines or None) per year, newest first, each as soon as no more
    padding can reach it.
    """
    files = sorted(files, key=lambda f: f[0], reverse=True)
    years = [y for y, _, _ in files]
    if years != list(range(years[0], years[0] - len(years), -1)):
        raise ValueError(f"years not one per calendar year without holes: {sorted(years)}")

    prev = None  # (time, year-file, page index) of the last candle seen
    pending = []  # year-files not yielded yet, newest first
    for year, api, path in files:
        cur = YearFile(year, APIS[api], path)
        pending.append(cur)
        for i, line in enumerate(cur.lines):
            for t, price in cur.api.candles(line):
                if prev is not None:
                    pt, pfile, pi = prev
                    if t >= pt:
                        raise ValueError(f"{path}: candle at {t} not older than {pt}")
                    if pt - t > step:
                        pad(pfile, pi, cur, range(pt - step, t, -step), price)
                prev = (t, cur, i)
                while pending[0] is not cur:
                    done = pending.pop(0)
                    yield done, done.render()
    for done in pending:
        yield done, done.render()


def pad(pfile: YearFile, pi: int, cur: YearFile, slots: range, price: str):
    """Add padded candles for slots, newest first: those in the upper candle's year to its page, the rest to the top of cur."""
    upper = [s for s in slots if s >= pfile.start]
    pfile.pads[pi].extend((s, pfile.api.padded(s, price)) for s in upper)
    if len(upper) == len(slots):
        return
    lower = slots[len(upper) :]
    if pfile is cur or lower[0] >= cur.end:
        raise ValueError(f"{cur.path}: gap from {slots[0]} to {slots[-1]} crosses a year without candles")
    cur.top.extend((s, cur.api.padded(s, price)) for s in lower)


def padded_path(raw: Path) -> Path:
    return raw.with_name(raw.stem + "_padded.jsonl")


def write_atomic(path: Path, lines: list[str]):
    """Write through a hidden temp file, so a partial write never looks like a padded file."""
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text("".join(line + "\n" for line in lines))
    os.replace(tmp, path)


def pad_and_write(series: tuple[str, str], files: list[tuple[int, str, Path]]) -> tuple[Counter, str | None]:
    """Pad one series and write or remove its padded copies. Returns padded candles per (api, interval, year) and an error."""
    interval = series[1]
    counts = Counter()
    try:
        for f, lines in pad_series(files, STEPS[interval]):
            out = padded_path(f.path)
            if lines is None:
                out.unlink(missing_ok=True)
                continue
            write_atomic(out, lines)
            counts[f.api.name, interval, f.year] += f.padded_count()
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as e:
        return counts, f"{series[0]} {interval}: {e}"
    return counts, None


def find_series(root: Path, products: set[str] | None, intervals: set[str]) -> dict[tuple[str, str], list]:
    """Raw year-files under root grouped by (product, interval)."""
    series = defaultdict(list)
    for path in sorted(root.glob("*/*.jsonl")):
        m = RAW_NAME.fullmatch(path.name)
        if not m or m["interval"] not in intervals or (products and m["id"] not in products):
            continue
        series[m["id"], m["interval"]].append((int(m["year"]), m["api"], path))
    return series


def main():
    args = parse_args()
    root = Path(args.dir)
    if not root.is_dir():
        print(f"Error: Directory not found: {root}")
        return 1
    intervals = set(args.interval.split(","))
    if not intervals <= STEPS.keys():
        print(f"Error: Unsupported interval in '{args.interval}', want {', '.join(STEPS)}")
        return 1
    products = None if args.product == "all" else set(args.product.split(","))

    series = find_series(root, products, intervals)
    print(f"Padding {len(series)} series under {root}")
    totals = Counter()
    files = Counter()
    errors = []
    with ProcessPoolExecutor(max_workers=args.jobs) as pool:
        for counts, err in pool.map(pad_and_write, series.keys(), series.values()):
            totals.update(counts)
            files.update(counts.keys())
            if err:
                errors.append(err)
                print(f"Error: {err}")

    print(f"\n{'api':<10}{'interval':<10}{'year':<6}{'files':>7}{'padded':>14}")
    for key in sorted(totals, key=lambda k: (k[0], STEPS[k[1]], k[2])):
        print(f"{key[0]:<10}{key[1]:<10}{key[2]:<6}{files[key]:>7,}{totals[key]:>14,}")
    print(f"{'total':<26}{sum(files.values()):>7,}{sum(totals.values()):>14,}")
    if errors:
        print(f"\n{len(errors)} series failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
