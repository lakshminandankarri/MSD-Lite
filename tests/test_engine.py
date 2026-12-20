"""Offline tests of formulas, validity, window sizing and multi-market views.
Quotes are injected directly into the Engine for testing only; the app itself
never fabricates data."""
import sys, time, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import app as A


def chain(lo, hi, step, under):
    return {"2026-12-29": {"under": under, "strikes": {
        float(k): {"CE": f"{under}|CE{float(k)}", "PE": f"{under}|PE{float(k)}"} for k in range(lo, hi, step)}}}


CHAINS = {"NIFTY": chain(100, 1300, 100, "U1"), "BANKNIFTY": chain(1000, 3000, 100, "U2"),
          "SENSEX": chain(500, 700, 10, "U3")}
EXP = "2026-12-29"


def make(views=None):
    e = A.Engine(None, chain_provider=lambda m: CHAINS[m], start_feed=False)
    e.set_views(views or [{"market": "NIFTY", "expiry": EXP, "window": 1, "extra": []}])
    return e


def feed(e, market, strikes, ce=(10, 20), pe=(30, 40), age=0.0):
    c = CHAINS[market][EXP]
    now = time.time()
    e.quotes[c["under"]] = {"ltp": 0.0, "ltp_ts": now}
    for k in strikes:
        e.quotes[c["strikes"][float(k)]["CE"]] = {"tbq": ce[0], "tsq": ce[1], "q_ts": now - age}
        e.quotes[c["strikes"][float(k)]["PE"]] = {"tbq": pe[0], "tsq": pe[1], "q_ts": now - age}


def ms(e, m="NIFTY"):
    return e.state()["markets"][m]


class T(unittest.TestCase):
    def test_formula(self):
        self.assertEqual(A.pressure(10, 20, 30, 40), (50, 50, 0))
        self.assertEqual(A.pressure(100, 5, 7, 60), (160, 12, 148))

    def test_valid_and_totals(self):
        e = make()
        feed(e, "NIFTY", (500, 600, 700))
        e.quotes["U1"]["ltp"] = 620.0
        s = ms(e)
        self.assertEqual(s["atm"], 600.0)
        self.assertEqual(s["coverage"], {"valid": 3, "total": 3})
        self.assertEqual(s["totals"]["buy"], 3 * (10 + 40))
        self.assertEqual(s["totals"]["sell"], 3 * (30 + 20))
        self.assertEqual(s["totals"]["net"], 0)
        self.assertAlmostEqual(s["totals"]["buy_share"] + s["totals"]["sell_share"], 100.0)
        self.assertEqual(s["feed"], "offline")  # no token / stream in this test

    def test_unavailable_cases(self):
        e = make()
        now = time.time()
        e.quotes["U1"] = {"ltp": 600.0, "ltp_ts": now}
        q = lambda k, ts: {"tbq": 1, "tsq": 1, "q_ts": ts}
        e.quotes["U1|CE600.0"] = q(0, now)                                  # PE missing
        e.quotes["U1|CE500.0"] = q(0, now - 500); e.quotes["U1|PE500.0"] = q(0, now)   # stale
        e.quotes["U1|CE700.0"] = q(0, now); e.quotes["U1|PE700.0"] = q(0, now - 45)    # out of sync
        s = ms(e)
        self.assertEqual(s["coverage"]["valid"], 0)
        self.assertIsNone(s["totals"])
        for r in s["rows"]:
            self.assertIsNone(r["buy"]); self.assertTrue(r["reason"])

    def test_stale_underlying(self):
        e = make()
        feed(e, "NIFTY", (500, 600, 700))
        e.quotes["U1"] = {"ltp": 600.0, "ltp_ts": time.time() - 1000}
        self.assertEqual(ms(e)["coverage"]["valid"], 0)

    def test_window_and_extra(self):
        e = make([{"market": "NIFTY", "expiry": EXP, "window": 0, "extra": [1100, 999]}])
        e.quotes["U1"] = {"ltp": 600.0, "ltp_ts": time.time()}
        self.assertEqual([r["strike"] for r in ms(e)["rows"]], [600.0, 1100.0])
        e.select("NIFTY", EXP, 5, [])
        self.assertEqual(len(ms(e)["rows"]), 11)

    def test_window_20(self):
        e = make([{"market": "BANKNIFTY", "expiry": EXP, "window": 99, "extra": []}])
        self.assertEqual(e.views["BANKNIFTY"]["window"], 20)
        e.quotes["U2"] = {"ltp": 2000.0, "ltp_ts": time.time()}
        self.assertEqual(len(ms(e, "BANKNIFTY")["rows"]), 20)  # chain only has 20 strikes: 1000..2900

    def test_three_markets_share_one_stream(self):
        e = make([{"market": m, "expiry": EXP, "window": 2, "extra": []} for m in ("NIFTY", "BANKNIFTY", "SENSEX")])
        feed(e, "NIFTY", range(100, 1300, 100), ce=(1, 2), pe=(3, 4))
        feed(e, "BANKNIFTY", range(1000, 3000, 100), ce=(10, 20), pe=(30, 40))
        feed(e, "SENSEX", range(500, 700, 10), ce=(100, 200), pe=(300, 400))
        e.quotes["U1"]["ltp"] = 600.0; e.quotes["U2"]["ltp"] = 2000.0; e.quotes["U3"]["ltp"] = 600.0
        st = e.state()["markets"]
        self.assertEqual(set(st), {"NIFTY", "BANKNIFTY", "SENSEX"})
        for m in st:
            self.assertEqual(st[m]["coverage"], {"valid": 5, "total": 5})
        # per-market totals use that market's quantities only (no cross-contamination)
        self.assertEqual(st["NIFTY"]["totals"]["buy"], 5 * (1 + 4))
        self.assertEqual(st["BANKNIFTY"]["totals"]["buy"], 5 * (10 + 40))
        self.assertEqual(st["SENSEX"]["totals"]["buy"], 5 * (100 + 400))
        # one subscription set covering all three underlyings
        want = e._desired()
        self.assertTrue({"U1", "U2", "U3"} <= want)
        self.assertEqual(len(want), 3 + 3 * 5 * 2)

    def test_views_replace_and_clear(self):
        e = make([{"market": m, "expiry": EXP, "window": 1, "extra": []} for m in ("NIFTY", "SENSEX")])
        self.assertEqual(set(e.views), {"NIFTY", "SENSEX"})
        e.set_views([{"market": "NIFTY", "expiry": EXP, "window": 1, "extra": []}])
        self.assertEqual(set(e.views), {"NIFTY"})
        e.set_views([])
        self.assertEqual(e.state()["markets"], {})
        with self.assertRaises(ValueError):
            e.set_views([{"market": "NIFTY", "expiry": "1999-01-01"}])

    def test_no_token_status(self):
        self.assertEqual(make().state()["status"], "no_credentials")


if __name__ == "__main__":
    unittest.main()
