import contextlib
import io
import json
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import csv_quality  # noqa: E402

T0 = 1704067200  # 2024-01-01 00:00 UTC, in s

# (time in s, open, high, low, close, volume); 1h candles with a 2-candle gap and one empty close
CANDLES = [
    (T0, "10", "12", "9", "11", "5"),
    (T0 + 3600, "11", "13", "10", "", "0"),
    (T0 + 4 * 3600, "12", "14", "11", "13", "7"),
    (T0 + 5 * 3600, "13", "15", "12", "14", "8"),
]


def binance_csv(candles) -> str:
    """Binance kline CSV, oldest first, times in ms."""
    return "".join(
        f"{t * 1000},{o},{h},{lo},{c},{v},{t * 1000 + 3599999},1,2,0.5,0.6,0\n" for t, o, h, lo, c, v in candles
    )


def exchange_jsonl(pages) -> str:
    """Exchange body per page; pages and candles newest first. Numbers as JSON numbers, a missing cell as null."""
    num = lambda x: float(x) if x else None  # noqa: E731
    return "".join(
        json.dumps([[t, num(lo), num(h), num(o), num(c), num(v)] for t, o, h, lo, c, v in page]) + "\n"
        for page in pages
    )


def advtrade_jsonl(pages) -> str:
    """Advanced Trade body per page; pages and candles newest first."""
    return "".join(
        json.dumps({"candles": [
            {"start": str(t), "low": lo, "high": h, "open": o, "close": c, "volume": v} for t, o, h, lo, c, v in page
        ]}) + "\n"
        for page in pages
    )


def newest_first_pages(candles, size=2):
    """Split oldest-first candles into newest-first pages, with an empty page between them."""
    rev = candles[::-1]
    pages = [rev[i:i + size] for i in range(0, len(rev), size)]
    return [pages[0], [], *pages[1:]]


class LoadTest(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())

    def write(self, name: str, text: str) -> Path:
        path = self.dir / name
        path.write_text(text)
        return path

    def test_binance_header_micros_and_short_rows(self):
        path = self.write(
            "X-1h-2025-01.csv",
            "open_time,open,high,low,close,volume,close_time,quote_volume,trades,tbb,tbq,ignore\n"
            "1735689600000000,1,2,0.5,1.5,3,1735693199999999,1,2,0.5,0.6,0\n"
            "\n"
            "1735693200000,1,2,0.5,1.5,3\n",
        )

        data = csv_quality.load(path)
        complete = csv_quality.completeness(data)

        self.assertEqual(data.columns, csv_quality.BINANCE_COLUMNS)
        self.assertEqual(data.header[0], "open_time")
        self.assertEqual(data.times, [1735689600000, 1735693200000])
        self.assertEqual(data.units, {"µs", "ms"})
        self.assertEqual(complete["rows"], 2)
        self.assertEqual(complete["malformed"], 1)
        self.assertEqual(complete["rows_missing"], 1)
        self.assertEqual(complete["missing"], [0] * 6 + [1] * 6)

    def test_exchange_rows_in_time_order(self):
        path = self.write("X-USD-1h-2024-01_exchange.jsonl", exchange_jsonl(newest_first_pages(CANDLES)))

        data = csv_quality.load(path)

        self.assertEqual(data.columns, ["open_time", "low", "high", "open", "close", "volume"])
        self.assertEqual(data.times, [t * 1000 for t, *_ in CANDLES])
        self.assertEqual(data.units, {"s"})
        self.assertIsNone(data.header)
        self.assertEqual(data.rows[0], [T0, 9.0, 12.0, 10.0, 11.0, 5.0])

    def test_advtrade_empty_fields_missing_and_unknown_keys_malformed(self):
        body = {"candles": [
            {"start": str(T0 + 60), "low": "", "high": "", "open": "1", "close": "", "volume": "0"},
            {"start": str(T0), "low": "1", "high": "2", "open": "1", "close": "2", "volume": "3", "extra": "x"},
            {"start": str(T0 - 60), "low": "1", "high": "2", "open": "1", "volume": "3"},
        ]}
        path = self.write("X-USD-1m-2024-01_advtrade_padded.jsonl", json.dumps(body) + "\n")

        data = csv_quality.load(path)
        complete = csv_quality.completeness(data)

        self.assertEqual(data.columns, ["open_time", "open", "high", "low", "close", "volume"])
        self.assertEqual(data.times, [(T0 - 60) * 1000, T0 * 1000, (T0 + 60) * 1000])
        self.assertEqual(data.rows[1], [str(T0), "1", "2", "1", "2", "3", "x"])
        self.assertEqual(complete["rows"], 3)
        self.assertEqual(complete["malformed"], 1)
        self.assertEqual(complete["rows_missing"], 2)
        self.assertEqual(complete["missing"], [0, 0, 1, 1, 2, 0])

    def test_unknown_names_and_bodies_fail(self):
        with self.assertRaisesRegex(ValueError, "unknown format"):
            csv_quality.load(self.write("X-USD-1h-2024-01_parsed.jsonl", "[]\n"))
        with self.assertRaisesRegex(ValueError, "line 2"):
            csv_quality.load(self.write("X-USD-1h-2024-01_exchange.jsonl", "[]\n{}\n"))
        with self.assertRaisesRegex(ValueError, "line 1"):
            csv_quality.load(self.write("X-USD-1h-2024-01_advtrade.jsonl", "[[1,2,3,4,5,6]]\n"))
        with self.assertRaises(json.JSONDecodeError):
            csv_quality.load(self.write("Y-USD-1h-2024-01_advtrade.jsonl", "{\n"))


class SameCandlesTest(unittest.TestCase):
    def test_formats_give_identical_results(self):
        d = Path(tempfile.mkdtemp())
        files = {
            "binance": (d / "XUSD-1h-2024-01.csv", binance_csv(CANDLES)),
            "exchange": (d / "X-USD-1h-2024-01_exchange.jsonl", exchange_jsonl(newest_first_pages(CANDLES))),
            "advtrade": (d / "X-USD-1h-2024-01_advtrade.jsonl", advtrade_jsonl(newest_first_pages(CANDLES))),
        }
        results = {}
        for name, (path, text) in files.items():
            path.write_text(text)
            data = csv_quality.load(path)
            complete = csv_quality.completeness(data)
            label, step, _ = csv_quality.detect_interval(path, data.times, None)
            by_column = dict(zip(data.columns, complete.pop("missing")))
            results[name] = {
                "interval": (label, step),
                "times": data.times,
                "complete": complete,
                "missing": {k: by_column[k] for k in ("open_time", "open", "high", "low", "close", "volume")},
                "continuity": csv_quality.check_continuity(data.times, step),
            }

        self.assertEqual(results["binance"], results["exchange"])
        self.assertEqual(results["binance"], results["advtrade"])
        r = results["advtrade"]
        self.assertEqual(r["interval"], ("1h", 3_600_000))
        self.assertEqual(r["missing"]["close"], 1)
        self.assertEqual(r["continuity"]["gaps"], [((T0 + 2 * 3600) * 1000, (T0 + 3 * 3600) * 1000, 2)])
        self.assertEqual(r["continuity"]["out_of_order"], 0)


class MainTest(unittest.TestCase):
    def test_reports_a_coinbase_file(self):
        path = Path(tempfile.mkdtemp()) / "X-USD-1h-2024-01_advtrade.jsonl"
        path.write_text(advtrade_jsonl(newest_first_pages(CANDLES)))
        out = io.StringIO()

        with unittest.mock.patch.object(sys, "argv", ["csv_quality.py", str(path)]), contextlib.redirect_stdout(out):
            code = csv_quality.main()

        self.assertEqual(code, 0)
        text = out.getvalue()
        self.assertIn("timestamp unit: s", text)
        self.assertIn("Malformed rows (≠6 cols)", text)
        self.assertIn("Continuity score   66.67%", text)


if __name__ == "__main__":
    unittest.main()
