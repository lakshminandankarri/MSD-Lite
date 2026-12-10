"""Offline tests of formulas, validity and window sizing. Quotes are injected directly
into the Engine for testing only; the app itself never fabricates data."""
import sys, time, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import app as A

CHAIN = {"2026-12-15": {"under": "U", "strikes": {
    float(k): {"CE": f"CE{float(k)}", "PE": f"PE{float(k)}"} for k in range(100, 1300, 100)}}}


def make():
    e = A.Engine(None, chain_provider=lambda m: CHAIN, start_feed=False)
    e.select("NIFTY", "2026-12-15", 1, [])
    return e


class T(unittest.TestCase):
    def test_formula(self):
        self.assertEqual(A.pressure(10, 20, 30, 40), (50, 50, 0))
        self.assertEqual(A.pressure(100, 5, 7, 60), (160, 12, 148))

    def test_valid_and_totals(self):
        e = make()
        e.quotes["U"] = {"ltp": 620.0, "ltp_ts": time.time()}
        for k in (500.0, 600.0, 700.0):
            e.quotes[f"CE{k}"] = {"tbq": 10, "tsq": 20, "q_ts": time.time()}
            e.quotes[f"PE{k}"] = {"tbq": 30, "tsq": 40, "q_ts": time.time()}
        s = e.state()
        self.assertEqual(s["atm"], 600.0)
        self.assertEqual(s["coverage"], {"valid": 3, "total": 3})
        self.assertEqual(s["totals"]["buy"], 3 * (10 + 40))
        self.assertEqual(s["totals"]["sell"], 3 * (30 + 20))
        self.assertEqual(s["totals"]["net"], 0)

    def test_unavailable_cases(self):
        e = make()
        e.quotes["U"] = {"ltp": 600.0, "ltp_ts": time.time()}
        now = time.time()
        e.quotes["CE600.0"] = {"tbq": 1, "tsq": 1, "q_ts": now}                 # PE missing
        e.quotes["CE500.0"] = {"tbq": 1, "tsq": 1, "q_ts": now - 500}           # stale
        e.quotes["PE500.0"] = {"tbq": 1, "tsq": 1, "q_ts": now}
        e.quotes["CE700.0"] = {"tbq": 1, "tsq": 1, "q_ts": now}                 # out of sync
        e.quotes["PE700.0"] = {"tbq": 1, "tsq": 1, "q_ts": now - 45}
        s = e.state()
        self.assertEqual(s["coverage"]["valid"], 0)
        self.assertIsNone(s["totals"])
        for r in s["rows"]:
            self.assertIsNone(r["buy"]); self.assertTrue(r["reason"])

    def test_stale_underlying(self):
        e = make()
        e.quotes["U"] = {"ltp": 600.0, "ltp_ts": time.time() - 1000}
        for k in (500.0, 600.0, 700.0):
            for s in ("CE", "PE"):
                e.quotes[f"{s}{k}"] = {"tbq": 1, "tsq": 1, "q_ts": time.time()}
        self.assertEqual(e.state()["coverage"]["valid"], 0)

    def test_window_and_extra(self):
        e = make()
        e.select("NIFTY", "2026-12-15", 0, [1100, 999])
        e.quotes["U"] = {"ltp": 600.0, "ltp_ts": time.time()}
        s = e.state()
        self.assertEqual([r["strike"] for r in s["rows"]], [600.0, 1100.0])
        e.select("NIFTY", "2026-12-15", 5, [])
        self.assertEqual(len(e.state()["rows"]), 11)

    def test_window_20(self):
        big = {"2026-12-15": {"under": "U", "strikes": {
            float(k): {"CE": f"CE{float(k)}", "PE": f"PE{float(k)}"} for k in range(100, 6000, 50)}}}
        e = A.Engine(None, chain_provider=lambda m: big, start_feed=False)
        e.select("NIFTY", "2026-12-15", 99, [])           # clamped to 20
        self.assertEqual(e.sel["window"], 20)
        e.quotes["U"] = {"ltp": 3000.0, "ltp_ts": time.time()}
        self.assertEqual(len(e.state()["rows"]), 41)
        e.select("NIFTY", "2026-12-15", 20, [100.0])
        self.assertEqual(len(e.state()["rows"]), 42)

    def test_no_token_status(self):
        s = make().state()
        self.assertEqual(s["status"], "no_credentials")


if __name__ == "__main__":
    unittest.main()
