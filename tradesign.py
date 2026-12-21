"""
tradesign.py — One trade-signing rule and one recording-day picker, shared by flow.py, micro.py and footprint.py.

Signing (Lee-Ready on ~1-second snapshots of the feed):
  * a print = rise in cumulative volume (vtt) between two updates of the same contract
  * quote test against the quote in force just before it: at/above the ask = buyer, at/below the bid = seller,
    otherwise above/below the mid
  * at the mid, or with no usable quote: tick test (last non-zero price change of that contract)
  * prints that follow a feed gap (> GAP_MS since that contract's previous update) are NOT signed: they bundle
    everything traded during the gap, and the quote they would be compared with is stale. They are counted
    separately as "gap" volume.
Before 25 Nov 2026 flow.py signed gap prints too; one 2.5-hour outage on 12 Nov then decided the whole day.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
GAP_MS = 5000
IST = pd.Timedelta(hours=5, minutes=30)


def top(s: pd.Series):
    """Best price and quantity from a 'px@qty;px@qty…' string."""
    x = s.astype("string").str.extract(r"^([\d.]+)@(\d+)")
    return pd.to_numeric(x[0], errors="coerce").to_numpy(), pd.to_numeric(x[1], errors="coerce").to_numpy()


def sign_prints(df: pd.DataFrame, gap_ms: int = GAP_MS) -> pd.DataFrame:
    """df sorted by key, exch_ts with columns key, exch_ts, ltp, vtt, bid, ask (bq, aq optional).
    Adds dv, dt, pbid, pask, pbq, paq, side (+1 buyer, -1 seller, 0 unsigned) and gap (bool)."""
    g = df.groupby("key", sort=False)
    df["dv"] = g.vtt.diff()
    df["dt"] = g.exch_ts.diff()
    df["pbid"], df["pask"] = g.bid.shift(), g.ask.shift()
    if "bq" in df:
        df["pbq"], df["paq"] = g.bq.shift(), g.aq.shift()
    pm = (df.pbid + df.pask) / 2
    ok = df.pbid.gt(0) & df.pask.gt(df.pbid)
    q = np.where(~ok, 0, np.where(df.ltp >= df.pask, 1, np.where(df.ltp <= df.pbid, -1, np.sign((df.ltp - pm).round(4)))))
    tk = np.sign((df.ltp - g.ltp.shift()).round(4)).replace(0, np.nan).groupby(df.key).ffill().fillna(0).to_numpy()
    gap = (df.dt > gap_ms).to_numpy()
    df["side"] = np.where(gap, 0, np.where(q != 0, q, tk)).astype(int)
    df["gap"] = gap
    return df


# ---------- which recording day to show
def holidays() -> dict:
    p = ROOT / "research_out" / "calendar_cache.json"
    try:
        return {d: n for d, n in json.loads(p.read_text()).get("holidays", [])}
    except Exception:
        return {}


def is_trading_day(day: str) -> bool:
    return pd.Timestamp(day).weekday() < 5 and day not in holidays()


def pick_day(ds: list, day=None):
    """ds = recorded days (sorted). Returns (day, note, trading_days). Skips weekends and NSE holidays the recorder
    may have run on: those days only hold heartbeat snapshots with no trades."""
    td = [d for d in ds if is_trading_day(d)]
    hol = holidays()
    if not td:
        return None, "No recorded trading day yet: the recorder saves the live feed during market hours.", td
    if day in (None, "live"):
        note = None
        if ds and ds[-1] != td[-1]:
            note = f"{ds[-1]} was not a trading day ({hol.get(ds[-1], 'weekend')}); showing the last trading day, {td[-1]}."
        return td[-1], note, td
    prior = [x for x in td if x <= day]
    if not prior:
        return None, f"No order-book recording for {day}: recording started on {td[0]}.", td
    note = None if prior[-1] == day else (f"{day} was a market holiday ({hol[day]}); " if day in hol else f"No recording for {day}; ") + f"showing {prior[-1]}."
    return prior[-1], note, td
