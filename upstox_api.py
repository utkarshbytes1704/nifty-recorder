"""
upstox_api.py — Small Upstox client shared by the dashboard, recorder and downloaders.

* Reads the Analytics Token from upstox_token.txt (same folder). Never logs it.
* REST: option expiries, option chain, historical candles (V3), expired instruments.
* Instrument master (futures, stocks) from Upstox's public daily instrument file.
* A process-wide rate limiter kept well under Upstox's limits.
"""
from __future__ import annotations

import gzip
import io
import json
import logging
import threading
import time
from collections import deque
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parent
TOKEN_FILE = ROOT / "upstox_token.txt"
BASE = "https://api.upstox.com"
INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
NIFTY = "NSE_INDEX|Nifty 50"
VIX = "NSE_INDEX|India VIX"
# Largest NIFTY weights (approximate; used for cross-market monitoring)
HEAVYWEIGHTS = ["HDFCBANK", "RELIANCE", "ICICIBANK", "INFY", "BHARTIARTL",
                "LT", "ITC", "TCS", "AXISBANK", "SBIN", "KOTAKBANK"]

log = logging.getLogger("upstox")


def token() -> str | None:
    if not TOKEN_FILE.exists():
        return None
    t = TOKEN_FILE.read_text().strip().strip('"').strip("'")
    return t if len(t) > 100 else None


def available() -> bool:
    return token() is not None


class RateLimiter:
    """Sliding windows: per second, per minute, per 30 minutes."""

    def __init__(self, per_s=8, per_min=400, per_30min=1800):
        self.limits = [(1.0, per_s), (60.0, per_min), (1800.0, per_30min)]
        self.calls: deque[float] = deque()
        self.lock = threading.Lock()

    def wait(self):
        while True:
            with self.lock:
                now = time.time()
                while self.calls and now - self.calls[0] > 1800:
                    self.calls.popleft()
                sleep = 0.0
                for win, lim in self.limits:
                    recent = [t for t in self.calls if now - t < win]
                    if len(recent) >= lim:
                        sleep = max(sleep, win - (now - recent[0]) + 0.01)
                if sleep == 0:
                    self.calls.append(now)
                    return
            time.sleep(min(sleep, 30))


LIMITER = RateLimiter()


class UpstoxError(Exception):
    pass


class Upstox:
    def __init__(self):
        t = token()
        if not t:
            raise UpstoxError("No Upstox token: save it to upstox_token.txt")
        self.s = requests.Session()
        self.s.headers.update({"Accept": "application/json", "Authorization": f"Bearer {t}"})

    def get(self, path: str, params=None, retries=4):
        last = None
        for attempt in range(retries):
            LIMITER.wait()
            try:
                r = self.s.get(BASE + path, params=params, timeout=30)
            except requests.RequestException as e:
                last = str(e)
                time.sleep(1.5 * 2 ** attempt)
                continue
            if r.status_code == 200:
                return r.json().get("data")
            if r.status_code == 429:                   # rate limited: back off
                time.sleep(5 * 2 ** attempt)
                last = "429 rate limited"
                continue
            try:
                err = r.json().get("errors", [{}])[0]
                last = f"{r.status_code} {err.get('errorCode', '')} {err.get('message', '')}"
            except ValueError:
                last = f"{r.status_code} {r.text[:120]}"
            if r.status_code in (401, 403):
                raise UpstoxError(last)
            if r.status_code >= 500:
                time.sleep(2 * 2 ** attempt)
                continue
            raise UpstoxError(last)
        raise UpstoxError(last or "request failed")

    # ---- options (live)
    def expiries(self, key=NIFTY) -> list[str]:
        data = self.get("/v2/option/contract", {"instrument_key": key}) or []
        return sorted({c["expiry"] for c in data if c.get("expiry")})

    def option_chain(self, expiry: str, key=NIFTY) -> list[dict]:
        return self.get("/v2/option/chain", {"instrument_key": key, "expiry_date": expiry}) or []

    # ---- candles
    def candles(self, key: str, unit: str, interval: int, to_d: date, from_d: date) -> list:
        k = quote(key, safe="")
        d = self.get(f"/v3/historical-candle/{k}/{unit}/{interval}/{to_d}/{from_d}") or {}
        return d.get("candles", [])

    def intraday_candles(self, key: str, unit="minutes", interval=1) -> list:
        k = quote(key, safe="")
        d = self.get(f"/v3/historical-candle/intraday/{k}/{unit}/{interval}") or {}
        return d.get("candles", [])

    # ---- expired instruments (Upstox Plus)
    def expired_expiries(self, key=NIFTY) -> list[str]:
        return sorted(self.get("/v2/expired-instruments/expiries", {"instrument_key": key}) or [])

    def expired_option_contracts(self, expiry: str, key=NIFTY) -> list[dict]:
        return self.get("/v2/expired-instruments/option/contract",
                        {"instrument_key": key, "expiry_date": expiry}) or []

    def expired_future_contracts(self, expiry: str, key=NIFTY) -> list[dict]:
        return self.get("/v2/expired-instruments/future/contract",
                        {"instrument_key": key, "expiry_date": expiry}) or []

    def expired_candles(self, expired_key: str, interval: str, to_d: date, from_d: date) -> list:
        k = quote(expired_key, safe="")
        d = self.get(f"/v2/expired-instruments/historical-candle/{k}/{interval}/{to_d}/{from_d}") or {}
        return d.get("candles", [])


# --------------------------------------------------------------------------- #
# Instrument master (public file, refreshed daily)
# --------------------------------------------------------------------------- #
_master_cache: dict = {}


def instrument_master(cache_dir: Path = ROOT / "nse_cache") -> list[dict]:
    today = date.today().isoformat()
    if _master_cache.get("day") == today:
        return _master_cache["rows"]
    cache_dir.mkdir(parents=True, exist_ok=True)
    p = cache_dir / f"upstox_instruments_{today}.json.gz"
    if not p.exists():
        r = requests.get(INSTRUMENTS_URL, timeout=60)
        r.raise_for_status()
        p.write_bytes(r.content)
        for old in cache_dir.glob("upstox_instruments_*.json.gz"):
            if old != p:
                old.unlink(missing_ok=True)
    rows = json.loads(gzip.decompress(p.read_bytes()))
    _master_cache.update(day=today, rows=rows)
    return rows


def nifty_futures(n=2) -> list[dict]:
    """Nearest n NIFTY index futures: [{key, expiry, symbol, lot}]."""
    out = []
    for r in instrument_master():
        sym = str(r.get("trading_symbol", ""))
        if r.get("segment") == "NSE_FO" and r.get("instrument_type") == "FUT" and \
                (r.get("underlying_symbol") == "NIFTY" or sym.startswith("NIFTY FUT")):
            exp = r.get("expiry")
            exp_d = datetime.fromtimestamp(exp / 1000).date() if isinstance(exp, (int, float)) else None
            if exp_d and exp_d >= date.today():
                out.append({"key": r["instrument_key"], "expiry": exp_d.isoformat(), "symbol": sym,
                            "lot": r.get("lot_size")})
    return sorted(out, key=lambda x: x["expiry"])[:n]


def equity_keys(symbols=HEAVYWEIGHTS) -> dict[str, str]:
    want = set(symbols)
    out = {}
    for r in instrument_master():
        if r.get("segment") == "NSE_EQ" and r.get("trading_symbol") in want and r.get("instrument_type") in ("EQ", None):
            out[r["trading_symbol"]] = r["instrument_key"]
    return out
