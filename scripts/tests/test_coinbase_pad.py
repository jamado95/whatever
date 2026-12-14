import contextlib
import io
import json
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import coinbase_pad  # noqa: E402

Y2016 = 1451606400  # 2016-01-01 00:00 UTC


def ex(*rows) -> str:
    """Exchange body from (time, close) or full raw row text."""
    return "[" + ",".join(r if isinstance(r, str) else f"[{r[0]},1,2,1.5,{r[1]},3]" for r in rows) + "]"


def at(*rows) -> str:
    """Advanced Trade body from (time, close) rows."""
    return '{"candles":[' + ",".join(
        f'{{"start":"{t}","low":"1","high":"2","open":"1.5","close":"{c}","volume":"3"}}' for t, c in rows
    ) + "]}"


def times(api: str, lines: list[str]) -> list[int]:
    return [t for line in lines for t, _ in coinbase_pad.APIS[api].candles(line)]


class PadSeriesTest(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())

    def write(self, name: str, lines: list[str]) -> tuple[int, str, Path]:
        path = self.dir / name
        path.write_text("".join(line + "\n" for line in lines))
        m = coinbase_pad.RAW_NAME.fullmatch(name)
        return int(m["year"]), m["api"], path

    def pad(self, files, step=60) -> dict:
        return {f.path.name: lines for f, lines in coinbase_pad.pad_series(files, step)}

    def test_exchange_gaps_inside_and_between_pages(self):
        t = Y2016 + 3600
        newer = ex((t + 540, "9"), (t + 480, "8"), (t + 360, "6"))
        older = ex((t + 240, "4"), (t + 180, "3"))
        f = self.write("X-USD-1m-2016-01_exchange.jsonl", [newer, older])

        lines = self.pad([f])["X-USD-1m-2016-01_exchange.jsonl"]

        self.assertEqual(len(lines), 2)
        self.assertEqual(lines[1], older)
        self.assertEqual(times("exchange", lines), [t + 540, t + 480, t + 420, t + 360, t + 300, t + 240, t + 180])
        rows = json.loads(lines[0])
        self.assertEqual(rows[2], [t + 420, 6, 6, 6, 6, 0])
        self.assertEqual(rows[4], [t + 300, 4, 4, 4, 4, 0])

    def test_advtrade_across_year_boundary_with_empty_page(self):
        f16 = self.write("X-USD-1m-2016-01_advtrade.jsonl", [at((Y2016 + 120, "5")), '{"candles":[]}'])
        f15 = self.write("X-USD-1m-2015-01_advtrade.jsonl", [at((Y2016 - 120, "7"), (Y2016 - 180, "6"))])

        out = self.pad([f15, f16])

        new = out["X-USD-1m-2016-01_advtrade.jsonl"]
        self.assertEqual(new[1], '{"candles":[]}')
        self.assertEqual(times("advtrade", new), [Y2016 + 120, Y2016 + 60, Y2016])
        old = out["X-USD-1m-2015-01_advtrade.jsonl"]
        self.assertEqual(len(old), 2)
        self.assertEqual(json.loads(old[0])["candles"], [
            {"start": str(Y2016 - 60), "low": "7", "high": "7", "open": "7", "close": "7", "volume": "0"},
        ])
        self.assertEqual(old[1], at((Y2016 - 120, "7"), (Y2016 - 180, "6")))
        for c in json.loads(new[0])["candles"][1:]:
            self.assertEqual((c["close"], c["volume"]), ("7", "0"))

    def test_empty_close_pads_at_open(self):
        older = '{"candles":[{"start":"%d","low":"","high":"","open":"0.0043","close":"","volume":"0"}]}' % Y2016
        f = self.write("X-USD-1m-2016-01_advtrade.jsonl", [at((Y2016 + 120, "5")), older])

        lines = self.pad([f])["X-USD-1m-2016-01_advtrade.jsonl"]

        self.assertEqual(json.loads(lines[0])["candles"][1]["close"], "0.0043")
        self.assertEqual(lines[1], older)

    def test_raw_candle_bytes_kept(self):
        raw = [f"[{Y2016 + 180},1e-05,0.00020,1.50,1.10,0.000]", f"[{Y2016},1,2,1.5,7.250,3]"]
        f = self.write("X-USD-1m-2016-01_exchange.jsonl", [ex(*raw)])

        lines = self.pad([f])["X-USD-1m-2016-01_exchange.jsonl"]

        self.assertEqual(lines, [ex(raw[0], f"[{Y2016 + 120},7.250,7.250,7.250,7.250,0]", f"[{Y2016 + 60},7.250,7.250,7.250,7.250,0]", raw[1])])

    def test_mixed_apis_pad_in_each_files_format(self):
        f16 = self.write("X-USD-1m-2016-01_advtrade.jsonl", [at((Y2016 + 60, "5"))])
        f15 = self.write("X-USD-1m-2015-01_exchange.jsonl", [ex((Y2016 - 180, "4"))])

        out = self.pad([f16, f15])

        self.assertEqual(json.loads(out["X-USD-1m-2016-01_advtrade.jsonl"][0])["candles"][1]["start"], str(Y2016))
        self.assertEqual(out["X-USD-1m-2015-01_exchange.jsonl"][0], f"[[{Y2016 - 60},4,4,4,4,0],[{Y2016 - 120},4,4,4,4,0]]")

    def test_no_gap_has_no_padded_lines(self):
        f = self.write("X-USD-1h-2016-01_exchange.jsonl", [ex((Y2016 + 3600, "2"), (Y2016, "1"))])

        self.assertIsNone(self.pad([f], 3600)["X-USD-1h-2016-01_exchange.jsonl"])

    def test_out_of_order_candles_fail(self):
        f = self.write("X-USD-1m-2016-01_exchange.jsonl", [ex((Y2016, "1"), (Y2016 + 60, "2"))])

        with self.assertRaises(ValueError):
            self.pad([f])

    def test_year_without_candles_fails(self):
        f17 = self.write("X-USD-1d-2017-01_exchange.jsonl", [ex((Y2016 + 366 * 86400, "2"))])
        f16 = self.write("X-USD-1d-2016-01_exchange.jsonl", ["[]"])
        f15 = self.write("X-USD-1d-2015-01_exchange.jsonl", [ex((Y2016 - 86400, "1"))])

        with self.assertRaises(ValueError):
            self.pad([f17, f16, f15], 86400)


class MainTest(unittest.TestCase):
    def test_rerun_is_identical_and_removes_stale_copies(self):
        root = Path(tempfile.mkdtemp())
        (root / "X-USD").mkdir()
        (root / "X-USD" / "X-USD-1m-2016-01_advtrade.jsonl").write_text(at((Y2016 + 120, "5"), (Y2016, "4")) + "\n")
        (root / "X-USD" / "X-USD-1h-2016-01_exchange.jsonl").write_text(ex((Y2016 + 3600, "2"), (Y2016, "1")) + "\n")
        stale = root / "X-USD" / "X-USD-1h-2016-01_exchange_padded.jsonl"
        stale.write_text("old\n")
        padded = root / "X-USD" / "X-USD-1m-2016-01_advtrade_padded.jsonl"
        argv = ["coinbase_pad.py", "--dir", str(root), "--jobs", "1"]

        runs = []
        for _ in range(2):
            with unittest.mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(coinbase_pad.main(), 0)
            runs.append(padded.read_bytes())

        self.assertEqual(runs[0], runs[1])
        self.assertEqual(times("advtrade", runs[0].decode().splitlines()), [Y2016 + 120, Y2016 + 60, Y2016])
        self.assertFalse(stale.exists())
        self.assertEqual(sorted(p.name for p in (root / "X-USD").iterdir()), [
            "X-USD-1h-2016-01_exchange.jsonl", "X-USD-1m-2016-01_advtrade.jsonl", "X-USD-1m-2016-01_advtrade_padded.jsonl",
        ])


if __name__ == "__main__":
    unittest.main()
