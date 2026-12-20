"""Market Pressure Lite - live strike-wise options market pressure (Upstox).

One process, one file of logic. State lives in memory. Credentials come only
from the UPSTOX_ACCESS_TOKEN environment variable and are never logged/shown.

Pressure formulas (do not change):
    buy  = CE Total Buy Qty + PE Total Sell Qty
    sell = PE Total Buy Qty + CE Total Sell Qty
    net  = buy - sell
Quantities are broker-reported aggregate order-book quantities (tbq / tsq),
NOT executed volume and NOT summed from visible depth levels.
"""
from __future__ import annotations

import gzip
import json
import logging
import os
import threading
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional
from dotenv import load_dotenv

load_dotenv()

from pydantic import BaseModel

IST = timezone(timedelta(hours=5, minutes=30))
BASE = Path(__file__).parent
CACHE_DIR = BASE / "cache"
log = logging.getLogger("market-pressure")

HOST = os.getenv("HOST", "127.0.0.1")
PORT = int(os.getenv("PORT", "8000"))
# A leg is "fresh" if its aggregate quantities were updated within this many
# seconds. Quiet strikes tick rarely, so keep this generous (default 60s).
STALE_SECONDS = float(os.getenv("STALE_SECONDS", "60"))
# CE and PE last-update times must be within this many seconds of each other.
SYNC_SECONDS = float(os.getenv("SYNC_SECONDS", "30"))
MAX_WINDOW = 20  # ATM +/- 20 strikes = 41 strikes
DASHBOARD = ["NIFTY", "BANKNIFTY", "SENSEX"]  # shown together on the default screen

# market -> instrument-master file group
MARKETS = {
    "NIFTY": "NSE",
    "BANKNIFTY": "NSE",
    "SENSEX": "BSE",
    "CRUDEOIL": "MCX",
    "NATURALGAS": "MCX",
}
SOURCES = {  # group -> (file, segment)
    "NSE": ("NSE.json.gz", "NSE_FO"),
    "BSE": ("BSE.json.gz", "BSE_FO"),
    "MCX": ("MCX.json.gz", "MCX_FO"),
}
INSTRUMENT_URL = "https://assets.upstox.com/market-quote/instruments/exchange/{}"


# --------------------------------------------------------------------------
# Pure calculation helpers
# --------------------------------------------------------------------------
def pressure(ce_buy: float, ce_sell: float, pe_buy: float, pe_sell: float):
    buy = ce_buy + pe_sell
    sell = pe_buy + ce_sell
    return buy, sell, buy - sell


def today_ist() -> date:
    return datetime.now(IST).date()


# --------------------------------------------------------------------------
# Instrument master (option chains)
# --------------------------------------------------------------------------
_group_locks = {g: threading.Lock() for g in ("NSE", "BSE", "MCX")}
_chain_cache: dict[str, dict] = {}  # group -> {symbol -> {expiry -> chain}}


def _download(name: str) -> Path:
    CACHE_DIR.mkdir(exist_ok=True)
    path = CACHE_DIR / f"{today_ist().isoformat()}-{name}"
    if path.exists() and path.stat().st_size > 0:
        return path
    req = urllib.request.Request(INSTRUMENT_URL.format(name), headers={"User-Agent": "market-pressure-lite"})
    tmp = path.with_suffix(".part")
    with urllib.request.urlopen(req, timeout=60) as r, open(tmp, "wb") as f:
        while True:
            chunk = r.read(1 << 20)
            if not chunk:
                break
            f.write(chunk)
    tmp.replace(path)
    for old in CACHE_DIR.glob(f"*-{name}"):  # drop previous days
        if old != path:
            old.unlink(missing_ok=True)
    return path


def load_group(group: str) -> dict:
    with _group_locks[group]:
        if group in _chain_cache:
            return _chain_cache[group]
        fname, segment = SOURCES[group]
        symbols = {m for m, g in MARKETS.items() if g == group}
        with gzip.open(_download(fname), "rt", encoding="utf-8") as f:
            rows = json.load(f)
        today = today_ist()
        out: dict[str, dict] = {s: {} for s in symbols}
        for r in rows:
            if r.get("segment") != segment or r.get("instrument_type") not in ("CE", "PE"):
                continue
            sym = r.get("underlying_symbol")
            if sym not in symbols:
                continue
            try:
                exp = datetime.fromtimestamp(r["expiry"] / 1000, IST).date()
                strike = float(r["strike_price"])
            except (KeyError, TypeError, ValueError):
                continue
            if exp < today:
                continue
            ch = out[sym].setdefault(exp.isoformat(), {"under": r.get("underlying_key"), "strikes": {}})
            ch["strikes"].setdefault(strike, {})[r["instrument_type"]] = r["instrument_key"]
        # keep only strikes that have both legs
        for sym in out:
            for exp in list(out[sym]):
                st = {k: v for k, v in out[sym][exp]["strikes"].items() if "CE" in v and "PE" in v}
                if st and out[sym][exp]["under"]:
                    out[sym][exp]["strikes"] = st
                else:
                    del out[sym][exp]
        _chain_cache[group] = out
        return out


def default_chain_provider(market: str) -> dict:
    return load_group(MARKETS[market])[market]


# --------------------------------------------------------------------------
# Engine: live feed, selection, pressure
# --------------------------------------------------------------------------
class Engine:
    def __init__(self, token: Optional[str], chain_provider: Callable[[str], dict] = default_chain_provider,
                 start_feed: bool = True):
        self.token = token
        self.chains = chain_provider
        self.lock = threading.RLock()
        self.views: dict[str, dict] = {}  # market -> {expiry, window, extra}; quotes/stream are shared
        self.quotes: dict[str, dict] = {}
        self.subscribed: set[str] = set()
        self.streamer = None
        self.stream_open = False
        self.last_error: Optional[str] = None
        self._stop = False
        self._start_feed = start_feed
        if start_feed:
            threading.Thread(target=self._loop, daemon=True, name="maintenance").start()

    # ---- credentials-safe error text
    def _safe(self, msg) -> str:
        s = str(msg)
        if self.token:
            s = s.replace(self.token, "***")
        return s[:300]

    # ---- streamer
    def _ensure_streamer(self):
        if self.streamer or not self.token:
            return
        try:
            import upstox_client
            cfg = upstox_client.Configuration()
            cfg.access_token = self.token
            s = upstox_client.MarketDataStreamerV3(upstox_client.ApiClient(cfg))
        except Exception as e:  # SDK missing or incompatible
            self.last_error = self._safe(f"Upstox SDK error: {e}")
            return

        def on_open(*_):
            with self.lock:
                self.stream_open = True
                self.last_error = None
                self.subscribed.clear()  # force resubscribe -> fresh snapshots

        def on_close(*_):
            with self.lock:
                self.stream_open = False

        def on_error(err=None, *_):
            with self.lock:
                self.last_error = self._safe(err)

        s.on("open", on_open)
        s.on("close", on_close)
        s.on("error", on_error)
        s.on("message", self._on_message)
        try:
            s.auto_reconnect(True, 5, 50)
        except Exception:
            pass
        self.streamer = s

        def run():
            try:
                s.connect()
            except Exception as e:
                with self.lock:
                    self.last_error = self._safe(f"Connection failed: {e}")
                    self.stream_open = False
                    self.streamer = None  # allow retry by maintenance loop

        threading.Thread(target=run, daemon=True, name="upstox-ws").start()

    def _on_message(self, msg):
        if not isinstance(msg, dict) or not msg.get("feeds"):
            return
        now = time.time()
        with self.lock:
            for key, f in msg["feeds"].items():
                ff = f.get("fullFeed") or {}
                node = ff.get("marketFF") or ff.get("indexFF")
                ltpc = (node or f).get("ltpc") or {}
                q = self.quotes.setdefault(key, {})
                if ltpc.get("ltp") is not None:
                    q["ltp"] = float(ltpc["ltp"])
                    q["ltp_ts"] = now
                    q["ltt"] = ltpc.get("ltt")
                if "marketFF" in ff:
                    # proto3 JSON omits zero-valued fields, so an absent
                    # tbq/tsq inside a full market feed means 0 on the wire.
                    q["tbq"] = float(node.get("tbq", 0) or 0)
                    q["tsq"] = float(node.get("tsq", 0) or 0)
                    q["q_ts"] = now

    # ---- views: one per active market, all sharing a single stream
    def set_views(self, views: list[dict]):
        clean: dict[str, dict] = {}
        for v in views:
            m = v["market"]
            chain = self.chains(m).get(v["expiry"])  # may download instruments; done outside the lock
            if not chain:
                raise ValueError(f"Unknown expiry for {m}")
            window = max(0, min(MAX_WINDOW, int(v.get("window", 5))))
            extra = sorted({float(x) for x in v.get("extra", []) if float(x) in chain["strikes"]})
            clean[m] = {"expiry": v["expiry"], "window": window, "extra": extra}
        with self.lock:
            self.views = clean

    def select(self, market: str, expiry: str, window: int, extra: list[float]):
        """Single-market convenience."""
        self.set_views([{"market": market, "expiry": expiry, "window": window, "extra": extra}])

    def refresh(self):
        with self.lock:
            if self.streamer and self.stream_open and self.subscribed:
                try:
                    self.streamer.unsubscribe(list(self.subscribed))
                except Exception:
                    pass
            for k in self.subscribed:
                self.quotes.pop(k, None)
            self.subscribed.clear()

    # ---- derived structure
    def _layout(self, market: str):
        """Return (chain, ltp, atm, window_strikes, all_strikes) or None."""
        v = self.views.get(market)
        if not v:
            return None
        chain = self.chains(market).get(v["expiry"])
        if not chain:
            return None
        ltp = self.quotes.get(chain["under"], {}).get("ltp")
        strikes = sorted(chain["strikes"])
        if ltp is None:
            return chain, None, None, [], list(v["extra"])
        i = min(range(len(strikes)), key=lambda j: abs(strikes[j] - ltp))
        w = strikes[max(0, i - v["window"]): i + v["window"] + 1]
        return chain, ltp, strikes[i], w, sorted(set(w) | set(v["extra"]))

    def _market_keys(self, market: str) -> set[str]:
        lay = self._layout(market)
        if not lay:
            return set()
        chain, _, _, _, allk = lay
        keys = {chain["under"]}
        for k in allk:
            keys.update(chain["strikes"][k].values())
        return keys

    def _desired(self) -> set[str]:
        keys: set[str] = set()
        for m in self.views:
            keys |= self._market_keys(m)
        return keys

    # ---- maintenance loop
    def _loop(self):
        while not self._stop:
            try:
                self.tick()
            except Exception as e:  # never die
                log.warning("maintenance error: %s", self._safe(e))
            time.sleep(1.0)

    def tick(self):
        with self.lock:
            if not self.token:
                return
            if not self.streamer:
                self._ensure_streamer()
            if self.streamer and self.stream_open:
                want = self._desired()
                add, rem = want - self.subscribed, self.subscribed - want
                try:
                    if rem:
                        self.streamer.unsubscribe(list(rem))
                    if add:
                        self.streamer.subscribe(list(add), "full")
                    self.subscribed = set(want)
                except Exception as e:
                    self.last_error = self._safe(f"Subscribe failed: {e}")

    # ---- rows
    def _leg(self, key: str, now: float, side: str):
        q = self.quotes.get(key)
        if not q or "q_ts" not in q:
            return None, f"{side}: no data yet"
        age = now - q["q_ts"]
        if age > STALE_SECONDS:
            return None, f"{side}: stale ({age:.0f}s)"
        return q, None

    def _rows(self, market: str, now: float):
        lay = self._layout(market)
        if not lay:
            return None
        chain, ltp, atm, window, allk = lay
        extra = self.views[market]["extra"]
        u = self.quotes.get(chain["under"], {})
        under_fresh = ltp is not None and now - u.get("ltp_ts", 0) <= STALE_SECONDS
        rows = []
        for k in allk:
            keys = chain["strikes"][k]
            ce, ce_why = self._leg(keys["CE"], now, "CE")
            pe, pe_why = self._leg(keys["PE"], now, "PE")
            row = {"strike": k, "is_atm": k == atm, "in_window": k in window, "extra": k in extra,
                   "ce_buy": ce and ce["tbq"], "ce_sell": ce and ce["tsq"],
                   "pe_buy": pe and pe["tbq"], "pe_sell": pe and pe["tsq"],
                   "valid": False, "reason": None, "buy": None, "sell": None, "net": None}
            if not under_fresh:
                row["reason"] = "Underlying price stale"
            elif ce_why or pe_why:
                row["reason"] = "; ".join(x for x in (ce_why, pe_why) if x)
            elif abs(ce["q_ts"] - pe["q_ts"]) > SYNC_SECONDS:
                row["reason"] = f"CE/PE out of sync ({abs(ce['q_ts'] - pe['q_ts']):.0f}s apart)"
            else:
                row["valid"] = True
                row["buy"], row["sell"], row["net"] = pressure(ce["tbq"], ce["tsq"], pe["tbq"], pe["tsq"])
            rows.append(row)
        return {"rows": rows, "ltp": ltp, "atm": atm, "under_ts": u.get("ltt")}

    # ---- public state
    def state(self) -> dict:
        now = time.time()
        with self.lock:
            status, msg = self._status(now)
            return {"status": status, "message": msg, "server_time": now,
                    "stale_seconds": STALE_SECONDS, "sync_seconds": SYNC_SECONDS, "max_window": MAX_WINDOW,
                    "markets": {m: self._market_state(m, now) for m in self.views}}

    def _market_state(self, market: str, now: float) -> dict:
        v = self.views[market]
        out = {"market": market, "selection": dict(v), "feed": self._feed(market, now), "rows": [],
               "totals": None, "coverage": {"valid": 0, "total": 0}, "ltp": None, "atm": None,
               "oldest_age": None, "newest_age": None}
        r = self._rows(market, now)
        if r is None:
            return out
        rows = r["rows"]
        valid = [x for x in rows if x["valid"]]
        out.update(ltp=r["ltp"], atm=r["atm"], rows=rows, coverage={"valid": len(valid), "total": len(rows)})
        chain = self.chains(market)[v["expiry"]]
        ages = [now - self.quotes[kk]["q_ts"] for x in rows for kk in chain["strikes"][x["strike"]].values()
                if kk in self.quotes and "q_ts" in self.quotes[kk]]
        if ages:
            out["oldest_age"], out["newest_age"] = max(ages), min(ages)
        if valid:
            b = sum(x["buy"] for x in valid)
            s = sum(x["sell"] for x in valid)
            tot = b + s
            out["totals"] = {"buy": b, "sell": s, "net": b - s,
                             "buy_share": (b / tot * 100) if tot > 0 else None,
                             "sell_share": (s / tot * 100) if tot > 0 else None}
        return out

    def _feed(self, market: str, now: float) -> str:
        if not self.token or not self.stream_open:
            return "offline"
        ts = [self.quotes[k]["q_ts"] for k in self._market_keys(market) if k in self.quotes and "q_ts" in self.quotes[k]]
        if not ts:
            return "waiting"
        return "stale" if now - max(ts) > STALE_SECONDS else "live"

    def _status(self, now: float):
        if not self.token:
            return "no_credentials", "UPSTOX_ACCESS_TOKEN is not set. Live data is unavailable."
        if not self.stream_open:
            if self.last_error:
                return "error", self.last_error
            return "connecting", "Connecting to Upstox market data feed..."
        if not self.views:
            return "idle", "Connected."
        ts = [self.quotes[k]["q_ts"] for k in self._desired() if k in self.quotes and "q_ts" in self.quotes[k]]
        if not ts:
            return "waiting", "Connected. Waiting for first quotes..."
        if now - max(ts) > STALE_SECONDS:
            return "stale", f"No updates for {now - max(ts):.0f}s (market may be closed)."
        return "live", "Receiving live data."


# --------------------------------------------------------------------------
# Web app
# --------------------------------------------------------------------------
class View(BaseModel):  # module level so FastAPI can resolve annotations
    market: str
    expiry: str
    window: int = 5
    extra: list[float] = []


class ViewSet(BaseModel):
    views: list[View]


def create_app(engine: Optional[Engine] = None):
    from fastapi import FastAPI, HTTPException
    from fastapi.responses import FileResponse

    token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip() or None
    eng = engine or Engine(token)
    app = FastAPI(title="Market Pressure Lite")

    def chain_or_502(market: str) -> dict:
        if market not in MARKETS:
            raise HTTPException(404, "Unknown market")
        try:
            return eng.chains(market)
        except Exception as e:
            raise HTTPException(502, eng._safe(f"Could not load instrument list: {e}"))

    @app.get("/")
    def index():
        return FileResponse(BASE / "index.html")

    @app.get("/api/config")
    def config():
        return {"markets": list(MARKETS), "dashboard": DASHBOARD, "has_token": bool(eng.token),
                "max_window": MAX_WINDOW, "default_window": 5}

    @app.get("/api/expiries")
    def expiries(market: str):
        return {"expiries": sorted(chain_or_502(market))}

    @app.get("/api/strikes")
    def strikes(market: str, expiry: str):
        ch = chain_or_502(market).get(expiry)
        if not ch:
            raise HTTPException(404, "Unknown expiry")
        return {"strikes": sorted(ch["strikes"])}

    @app.post("/api/views")
    def set_views(body: ViewSet):
        """Declare which markets are on screen (and their expiry/window/extra strikes)."""
        if len(body.views) > len(MARKETS):
            raise HTTPException(400, "Too many views")
        for v in body.views:
            chain_or_502(v.market)
        try:
            eng.set_views([v.model_dump() if hasattr(v, "model_dump") else v.dict() for v in body.views])
        except ValueError as e:
            raise HTTPException(400, str(e))
        return {"ok": True, "views": eng.views}

    @app.post("/api/refresh")
    def refresh():
        eng.refresh()
        return {"ok": True}

    @app.get("/api/state")
    def state():
        return eng.state()

    return app


def main():
    import uvicorn
    logging.basicConfig(level=logging.INFO)
    if not os.getenv("UPSTOX_ACCESS_TOKEN"):
        print("WARNING: UPSTOX_ACCESS_TOKEN is not set - the UI will start but live data is unavailable.")
    print(f"Open http://{HOST}:{PORT}")
    uvicorn.run(create_app(), host=HOST, port=PORT, log_level="warning")


if __name__ == "__main__":
    main()
