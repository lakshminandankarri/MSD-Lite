# Market Pressure Lite

Live strike-wise options **Market Pressure** (NIFTY, BANKNIFTY, SENSEX, CRUDEOIL, NATURALGAS) from Upstox.
One process, in-memory state, no database. Python 3.9+.

## Start

```bash
cd market-pressure-lite
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt

export UPSTOX_ACCESS_TOKEN="your-token"   # Windows PowerShell: $env:UPSTOX_ACCESS_TOKEN="your-token"
python app.py
```

Open <http://127.0.0.1:8000>.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `UPSTOX_ACCESS_TOKEN` | – (required for live data) | Upstox access token. Never logged or shown. |
| `HOST` | `127.0.0.1` | Bind address |
| `PORT` | `8000` | Port |
| `STALE_SECONDS` | `60` | A CE/PE leg older than this is stale -> pressure unavailable |
| `SYNC_SECONDS` | `30` | Max gap between CE and PE last-update times |

Upstox access tokens expire daily; generate a fresh one each trading day.

## How it works

- Instrument lists (`NSE/BSE/MCX.json.gz`) are downloaded from Upstox's public asset URL and cached in `cache/` for the day. Expiries, strikes and the linked underlying (index, or the MCX futures contract) come from there.
- `MarketDataStreamerV3` (Upstox SDK) subscribes in `full` mode to the underlying plus CE+PE of every strike in the ATM window (ATM only up to ±20 = 41 strikes; default ±5) and extra watch list. Subscriptions follow ATM as the underlying moves.
- Uses broker aggregate `tbq` / `tsq` (Total Buy / Sell Qty), never summed depth.
- `buy = CE buy + PE sell`, `sell = PE buy + CE sell`, `net = buy − sell`. A strike is calculated only if both legs are present, fresh, and within `SYNC_SECONDS`, and the underlying price is fresh; otherwise it shows "unavailable" with a reason. Totals/shares use valid strikes only; coverage shows `valid/total`.

## Notes / caveats

- Quantities are displayed order-book contract quantities, not executed volume or value.
- Protobuf JSON omits zero-valued fields, so a missing `tbq`/`tsq` in a full market feed is read as 0.
- Quiet strikes tick rarely; if legs show stale too often, raise `STALE_SECONDS`.
- Tests: `python -m unittest discover tests` (offline; uses injected quotes, not the broker).
