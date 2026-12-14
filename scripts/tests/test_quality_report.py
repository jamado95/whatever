import contextlib
import io
import json
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import quality_report as qr  # noqa: E402

T0 = 1704067200  # 2024-01-01 00:00 UTC, in s
STEPS = {"1m": 60, "5m": 300, "1h": 3600}


def kline_csv(start: int, count: int, step: int, holes=(), zero=()) -> str:
    """Binance CSV of count candles from start (s), without the slot indexes in holes; zero volume at zero."""
    return "".join(
        f"{(start + i * step) * 1000},1,2,0.5,1.5,{0 if i in zero else 3},{(start + (i + 1) * step) * 1000 - 1},1,2,0.5,0.6,0\n"
        for i in range(count)
        if i not in holes
    )


def advtrade_body(times) -> str:
    """One Advanced Trade page, newest first."""
    return json.dumps({"candles": [
        {"start": str(t), "low": "1", "high": "2", "open": "1", "close": "1.5", "volume": "3"} for t in sorted(times, reverse=True)
    ]}) + "\n"


class Folder:
    def __init__(self):
        self.root = Path(tempfile.mkdtemp())

    def write(self, name: str, text: str) -> Path:
        symbol = name.split("-")[0] if name.endswith(".csv") else "-".join(name.split("-")[:2])
        path = self.root / symbol / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(text)
        return path

    def results(self) -> list[dict]:
        files, _ = qr.discover(self.root, None)
        return [qr.check_file(f) for f in files]


def binance_outage_folder() -> Folder:
    """Five USDT symbols missing 1m slots 10-14 (and the 5m slot over them), one BTC symbol missing slot 30 alone."""
    d = Folder()
    for s in ("AUSDT", "BUSDT", "CUSDT", "DUSDT", "EUSDT"):
        d.write(f"{s}-1m-2024-01.csv", kline_csv(T0, 60, 60, holes=range(10, 15), zero={0, 1}))
        d.write(f"{s}-5m-2024-01.csv", kline_csv(T0, 12, 300, holes={2}))
    d.write("FBTC-1m-2024-01.csv", kline_csv(T0, 60, 60, holes={30}))
    d.write("FBTC-5m-2024-01.csv", kline_csv(T0, 12, 300))
    return d


class DiscoverTest(unittest.TestCase):
    def test_padded_copy_replaces_raw_and_other_files_are_ignored(self):
        d = Folder()
        d.write("X-USD-1h-2024-01_advtrade.jsonl", advtrade_body([T0, T0 + 7200]))
        d.write("X-USD-1h-2024-01_advtrade_padded.jsonl", advtrade_body([T0, T0 + 3600, T0 + 7200]))
        d.write("X-USD-1h-2025-01_exchange.jsonl", "[]\n")
        d.write("X-USD-1h-2024-01_parsed.csv", "")

        files, ignored = qr.discover(d.root, None)

        self.assertEqual([f.path.name for f in files], ["X-USD-1h-2024-01_advtrade_padded.jsonl", "X-USD-1h-2025-01_exchange.jsonl"])
        self.assertEqual(ignored, {"_parsed.csv": 1})
        self.assertEqual(qr.discover(d.root, {"1d"})[0], [])

    def test_two_apis_for_one_year_fail(self):
        d = Folder()
        d.write("X-USD-1h-2024-01_advtrade.jsonl", advtrade_body([T0]))
        d.write("X-USD-1h-2024-01_exchange.jsonl", "[]\n")
        with self.assertRaisesRegex(ValueError, "two year-files"):
            qr.discover(d.root, None)

    def test_quote(self):
        def q(name):
            return qr.quote(qr.parse_name(Path(name)))

        self.assertEqual(q("BTC-USD-1h-2024-01_exchange.jsonl"), "USD")
        self.assertEqual(q("00-USDC-1h-2024-01_advtrade_padded.jsonl"), "USDC")
        self.assertEqual(q("ETHBTC-1h-2024-01.csv"), "BTC")
        self.assertEqual(q("BNSOLSOL-1h-2024-01.csv"), "SOL")
        self.assertEqual(q("FDUSDUSDC-1h-2024-01.csv"), "USDC")
        self.assertEqual(q("XYZ-1h-2024-01.csv"), "?")


class AggregateTest(unittest.TestCase):
    def test_tally_by_interval(self):
        results = binance_outage_folder().results()

        t = qr.tally([r for r in results if r["file"].interval == "1m"])

        self.assertEqual(t["files"], 6)
        self.assertEqual(t["with_gaps"], 6)
        self.assertEqual(t["full"], 0)
        self.assertEqual(t["expected"], 360)
        self.assertEqual(t["missing"], 26)
        self.assertEqual(t["present"], 334)
        self.assertAlmostEqual(t["min_score"], 55 / 60 * 100)
        self.assertEqual(t["zero_volume"], 10)
        self.assertEqual(t["symbols"], {"AUSDT", "BUSDT", "CUSDT", "DUSDT", "EUSDT", "FBTC"})

    def test_shared_windows_and_unshared_gaps(self):
        results = binance_outage_folder().results()
        groups = qr.group_gaps(results)

        windows = qr.shared_windows(groups, "1m")
        alone = qr.unshared_gaps(results, groups)

        window = ((T0 + 600) * 1000, (T0 + 840) * 1000, 5)
        self.assertEqual(windows, [(window, 5, {"5m": [1]})])
        self.assertEqual(
            [(f.label, gap) for f, gap in alone],
            [("FBTC-1m-2024-01", ((T0 + 1800) * 1000, (T0 + 1800) * 1000, 1))],
        )

    def test_seams_between_years(self):
        d = Folder()
        d.write("X-USD-1h-2024-01_advtrade.jsonl", advtrade_body([T0 + 365 * 86400 - 3600 * 2]))
        d.write("X-USD-1h-2025-01_exchange.jsonl", json.dumps([[T0 + 366 * 86400 + 3600, 1, 2, 1, 1.5, 3]]) + "\n")

        seams = qr.seams(d.results())

        self.assertEqual(len(seams), 1)
        a, last, b, first = seams[0]
        self.assertEqual((a.year, b.year), (2024, 2025))
        self.assertEqual((first - last) // 3_600_000 - 1, 26)


class ReportTest(unittest.TestCase):
    def test_main_writes_the_report(self):
        d = binance_outage_folder()
        out = d.root / "report.md"

        argv = ["quality_report.py", str(d.root), "--jobs", "2", "--out", str(out)]
        with unittest.mock.patch.object(sys, "argv", argv), contextlib.redirect_stderr(io.StringIO()):
            code = qr.main()

        self.assertEqual(code, 0)
        text = out.read_text()
        self.assertIn("- Symbols: **6**. USDT 5 · BTC 1.", text)
        self.assertIn("| 1m | 2024 | 6 | 0 | 6 | 360 | 334 | 26 | 92.7778% | 91.67% | 0 | 0 | 0 | 0 | 0 | ms |", text)
        self.assertIn("| 2024-01-01 00:10 → 2024-01-01 00:14 | 5 | 5 | 1 |", text)
        self.assertIn("**Gaps not shared by ≥5 symbols:** 1.", text)
        self.assertIn("| FBTC-1m-2024-01 | 98.33% | 1 | 1 | 0 | 2024-01-01 00:30 → 2024-01-01 00:30 (1) |", text)
        self.assertIn("| 1m | 2024 | 334 | 10 | 2.994% | 5 | 0 |", text)


if __name__ == "__main__":
    unittest.main()
