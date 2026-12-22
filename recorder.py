#!/usr/bin/env python3
"""
recorder.py — Records the live Upstox market feed (trades + order book) during market hours.

Three WebSocket connections (Upstox Plus allows 5):
  wide  mode "full" (5-level book): NIFTY, India VIX, 2 NIFTY futures, the heaviest NIFTY
        stocks, and options for 3 expiries x ATM +-15 strikes
  deep  mode "full_d30" (30-level book, max 50 instruments): front-expiry options, ATM +-12 strikes
  other mode "full": SENSEX and BANKNIFTY, their options for the 2 nearest expiries x ATM +-15 strikes, and the BANKNIFTY
        future (SENSEX futures hardly trade). Kept apart from NIFTY on purpose: own files (other_<HH>.csv.gz), own key map
        (instruments_other.json), and any failure here leaves the first two connections alone

Every message is written to recordings/YYYY-MM-DD/<conn>_<HH>.csv.gz, one row per instrument
update: exchange time, receive time, last trade (price/qty/time), cumulative volume, OI, IV,
Greeks, total bid/ask quantity, and the book as "price@qty;..." strings.
recordings/status.json reports health; recordings/YYYY-MM-DD/instruments.json maps keys.

Runs on its own (python3 recorder.py) or supervised by the dashboard server.
Outside market hours it sleeps. Needs: websocket-client, protobuf, upstox-python-sdk.
"""
from __future__ import annotations

import csv
import gzip
import json
import logging
import signal
import ssl
import sys
import threading
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import certifi
import websocket
from upstox_client.feeder.proto import MarketDataFeedV3_pb2 as pb

import upstox_api as ux

IST = ZoneInfo("Asia/Kolkata")
ROOT = Path(__file__).resolve().parent
REC = ROOT / "recordings"
STATUS = REC / "status.json"
WS_URL = "wss://api.upstox.com/v3/feed/market-data-feed"
START, STOP = (9, 0), (15, 46)          # options trade until 15:45 since 7 Dec 2026
WIDE_STRIKES, DEEP_STRIKES = 15, 12
RECENTER_PCT = 1.5
OTHERS = {"SENSEX": "BSE_INDEX|SENSEX", "BANKNIFTY": "NSE_INDEX|Nifty Bank"}
OTHER_EXPIRIES = 2

log = logging.getLogger("recorder")
websocket.setdefaulttimeout(30)          # a connect or read that hangs (dead Wi-Fi, DNS) fails in 30 s instead of never
PORTAL = ("Hostname mismatch", "did not match expected hostname", "CERTIFICATE_VERIFY_FAILED")


def notify(title: str, msg: str):
    """Mac notification (+ Telegram if set up), in the background so it can never hold up recording."""
    def go():
        try:
            sys.path.insert(0, str(ROOT / "dashboard"))
            import alerts
            alerts.notify(title, msg)
        except Exception as e:
            log.warning("notify failed: %s", e)
    threading.Thread(target=go, daemon=True).start()


def power_source() -> str:
    try:
        import subprocess
        out = subprocess.run(["pmset", "-g", "ps"], capture_output=True, text=True, timeout=5).stdout
        return "battery" if "Battery Power" in out else "mains" if "AC Power" in out else "unknown"
    except Exception:
        return "unknown"
FIELDS = ["exch_ts", "recv_ts", "key", "ltp", "ltt", "ltq", "cp", "vtt", "oi", "iv", "atp",
          "tbq", "tsq", "delta", "gamma", "vega", "theta", "bids", "asks"]


# --------------------------------------------------------------------------- #
# Subscription universe
# --------------------------------------------------------------------------- #
def build_universe(api: ux.Upstox) -> tuple[list[str], list[str], dict, float]:
    meta = {}
    exps = [e for e in api.expiries() if e >= date.today().isoformat()]
    monthly = {}
    for e in exps:
        monthly[e[:7]] = e                                  # last expiry in each month
    chosen = exps[:2] + [m for m in monthly.values() if m not in exps[:2]][:1]
    spot = None
    wide, deep = [], []
    for i, e in enumerate(chosen):
        chain = api.option_chain(e)
        if not chain:
            continue
        spot = spot or chain[0].get("underlying_spot_price")
        strikes = sorted({row["strike_price"] for row in chain})
        atm = min(strikes, key=lambda k: abs(k - spot))
        j = strikes.index(atm)
        for row in chain:
            k = row["strike_price"]
            pos = strikes.index(k) - j
            for side, typ in (("call_options", "CE"), ("put_options", "PE")):
                key = (row.get(side) or {}).get("instrument_key")
                if not key:
                    continue
                meta[key] = {"type": "option", "expiry": e, "strike": k, "option_type": typ}
                if abs(pos) <= WIDE_STRIKES:
                    wide.append(key)
                if i == 0 and abs(pos) <= DEEP_STRIKES:
                    deep.append(key)
    for k, nm in ((ux.NIFTY, "NIFTY 50"), (ux.VIX, "INDIA VIX")):
        meta[k] = {"type": "index", "symbol": nm}
        wide.insert(0, k)
    try:
        for f in ux.nifty_futures(2):
            meta[f["key"]] = {"type": "future", "expiry": f["expiry"], "symbol": f["symbol"], "lot": f["lot"]}
            wide.append(f["key"])
        for sym, k in ux.equity_keys().items():
            meta[k] = {"type": "equity", "symbol": sym}
            wide.append(k)
    except Exception as e:                                     # instrument file optional
        log.warning("instrument master unavailable: %s", e)
    return list(dict.fromkeys(wide)), deep[:50], meta, float(spot or 0)


def build_others(api: ux.Upstox) -> tuple[list[str], dict, dict]:
    """Keys, key map and spot of each other index. An index that can't be read is left out, not fatal."""
    keys, meta, spots = [], {}, {}
    for sym, index in OTHERS.items():
        try:
            got, m = [index], {index: {"type": "index", "symbol": sym}}
            exps = [e for e in api.expiries(index) if e >= date.today().isoformat()][:OTHER_EXPIRIES]
            for e in exps:
                chain = api.option_chain(e, index)
                if not chain:
                    continue
                spots.setdefault(sym, float(chain[0].get("underlying_spot_price") or 0))
                strikes = sorted({row["strike_price"] for row in chain})
                j = strikes.index(min(strikes, key=lambda k: abs(k - spots[sym])))
                near = set(strikes[max(j - WIDE_STRIKES, 0):j + WIDE_STRIKES + 1])
                for row in chain:
                    for side, typ in (("call_options", "CE"), ("put_options", "PE")):
                        key = (row.get(side) or {}).get("instrument_key")
                        if key and row["strike_price"] in near:
                            m[key] = {"type": "option", "index": sym, "expiry": e, "strike": row["strike_price"], "option_type": typ}
                            got.append(key)
            if len(got) > 1:
                keys += got
                meta.update(m)
        except Exception as e:
            log.warning("%s left out for now: %s", sym, str(e)[:200])
    try:
        fut = sorted((r["expiry"], r) for r in ux.instrument_master() if r.get("segment") == "NSE_FO" and r.get("instrument_type") == "FUT" and r.get("underlying_symbol") == "BANKNIFTY"
                     and isinstance(r.get("expiry"), (int, float)) and datetime.fromtimestamp(r["expiry"] / 1000, IST).date() >= date.today())
        if fut and "BANKNIFTY" in spots:
            r = fut[0][1]
            keys.append(r["instrument_key"])
            meta[r["instrument_key"]] = {"type": "future", "index": "BANKNIFTY", "expiry": datetime.fromtimestamp(r["expiry"] / 1000, IST).date().isoformat(), "symbol": r.get("trading_symbol"), "lot": r.get("lot_size")}
    except Exception as e:
        log.warning("BANKNIFTY future left out: %s", str(e)[:200])
    return list(dict.fromkeys(keys)), meta, spots


class Others:
    """The SENSEX and BANKNIFTY connection. Everything that calls Upstox over HTTP runs in its own thread, so it can never
    delay NIFTY's loop."""

    def __init__(self, api, day: Path):
        self.api, self.day, self.w = api, day, Writer("other")
        self.conn, self.centre, self.thread, self.last, self.box = None, {}, None, 0.0, {}

    def _look(self, box):
        try:
            box["result"] = build_others(self.api)
        except Exception as e:
            box["error"] = str(e)[:300]
        box["done"] = True

    def _map(self, meta):
        p = self.day / "instruments_other.json"
        old = json.loads(p.read_text()) if p.exists() else {}
        p.write_text(json.dumps({**old, **meta}))

    def step(self):
        """Called every few seconds from the main loop; never raises."""
        try:
            self.w.flush()
            if self.box.get("done"):
                keys, meta, spots = self.box.get("result") or ([], {}, {})
                if self.box.get("error"):
                    log.warning("other indexes: %s", self.box["error"])
                self.box = {}
                moved = [s for s, v in spots.items() if v and (not self.centre.get(s) or abs(v / self.centre[s] - 1) * 100 > RECENTER_PCT)]
                if keys and self.conn is None:
                    self._map(meta)
                    self.conn = Conn("other", "full", keys, self.w, {})
                    self.conn.day = self.day
                    self.conn.start()
                    self.centre = spots
                    log.info("other indexes: %d instruments (%s)", len(keys), ", ".join(spots))
                elif keys and moved and self.conn.connected:
                    self._map(meta)
                    self.conn.resubscribe(keys)
                    self.centre.update({s: spots[s] for s in moved})
                    log.info("other indexes: re-centred %s", ", ".join(moved))
            if time.time() - self.last > 300 and (self.thread is None or not self.thread.is_alive()):
                self.last, self.box = time.time(), {}
                self.thread = threading.Thread(target=self._look, args=(self.box,), daemon=True)
                self.thread.start()
        except Exception as e:
            log.warning("other indexes: %s", str(e)[:300])

    def conns(self) -> list:
        return [self.conn] if self.conn else []


# --------------------------------------------------------------------------- #
# Writer
# --------------------------------------------------------------------------- #
class Writer:
    def __init__(self, name: str):
        self.name = name
        self.buf: list[list] = []
        self.lock = threading.Lock()
        self.rows = 0

    def add(self, row):
        with self.lock:
            self.buf.append(row)

    def flush(self):
        with self.lock:
            rows, self.buf = self.buf, []
        if not rows:
            return
        now = datetime.now(IST)
        d = REC / now.strftime("%Y-%m-%d")
        d.mkdir(parents=True, exist_ok=True)
        p = d / f"{self.name}_{now:%H}.csv.gz"
        new = not p.exists()
        with gzip.open(p, "at", newline="") as f:              # gzip members append cleanly
            w = csv.writer(f)
            if new:
                w.writerow(FIELDS)
            w.writerows(rows)
        self.rows += len(rows)


def book(levels) -> tuple[str, str]:
    bids = ";".join(f"{q.bidP}@{q.bidQ}" for q in levels if q.bidQ)
    asks = ";".join(f"{q.askP}@{q.askQ}" for q in levels if q.askQ)
    return bids, asks


def rows_from(msg: bytes) -> list[list]:
    fr = pb.FeedResponse.FromString(msg)
    recv = int(time.time() * 1000)
    out = []
    for key, feed in fr.feeds.items():
        if feed.HasField("fullFeed"):
            ff = feed.fullFeed
            if ff.HasField("marketFF"):
                m = ff.marketFF
                l = m.ltpc
                b, a = book(m.marketLevel.bidAskQuote)
                g = m.optionGreeks
                out.append([fr.currentTs, recv, key, l.ltp, l.ltt, l.ltq, l.cp, m.vtt, m.oi, m.iv, m.atp,
                            m.tbq, m.tsq, g.delta, g.gamma, g.vega, g.theta, b, a])
            elif ff.HasField("indexFF"):
                l = ff.indexFF.ltpc
                out.append([fr.currentTs, recv, key, l.ltp, l.ltt, l.ltq, l.cp] + [""] * 12)
        elif feed.HasField("ltpc"):
            l = feed.ltpc
            out.append([fr.currentTs, recv, key, l.ltp, l.ltt, l.ltq, l.cp] + [""] * 12)
    return out


# --------------------------------------------------------------------------- #
# Connection
# --------------------------------------------------------------------------- #
class Conn:
    def __init__(self, name: str, mode: str, keys: list[str], writer: Writer, status: dict):
        self.name, self.mode, self.keys, self.w, self.st = name, mode, keys, writer, status
        self.ws = None
        self.thread = None
        self.msgs = 0
        self.last = None
        self.error = None
        self.connected = False
        self.day = None                    # recordings/<day>: outages are written there
        self.down_since = None
        self.down_reason = None
        self.notified = False

    def mark_down(self, reason: str):
        if self.down_since is None:
            self.down_since = time.time()
        if reason and (self.down_reason is None or any(k in reason for k in PORTAL)):
            self.down_reason = reason

    def _send(self, method, keys, mode=None):
        for i in range(0, len(keys), 100):
            data = {"instrumentKeys": keys[i:i + 100]}
            if mode:
                data["mode"] = mode
            self.ws.send(json.dumps({"guid": str(uuid.uuid4()), "method": method, "data": data}).encode(),
                         opcode=websocket.ABNF.OPCODE_BINARY)

    def on_open(self, ws):
        self.connected, self.error = True, None
        if self.down_since is not None:
            secs = time.time() - self.down_since
            if secs >= 5 and self.day:
                p = self.day / "outages.json"
                try:
                    old = json.loads(p.read_text()) if p.exists() else []
                except Exception:
                    old = []
                r = self.down_reason or "connection lost"
                if any(k in r for k in PORTAL):
                    r = "Wi-Fi login page intercepted the connection"
                elif not r.startswith(("feed went silent", "Mac asleep", "connection lost")):
                    r = "network dropped: " + r[:120]
                old.append({"conn": self.name, "from": datetime.fromtimestamp(self.down_since, IST).strftime("%H:%M:%S"),
                            "to": datetime.now(IST).strftime("%H:%M:%S"), "secs": round(secs), "reason": r})
                p.write_text(json.dumps(old, indent=1))
            if self.notified:
                notify("Recorder back", f"{self.name} feed reconnected after {secs / 60:.0f} min")
            log.info("%s back after %.0fs down", self.name, secs)
        self.down_since, self.down_reason, self.notified = None, None, False
        self._send("sub", self.keys, self.mode)
        log.info("%s connected, subscribed %d instruments (%s)", self.name, len(self.keys), self.mode)

    def on_message(self, ws, msg):
        try:
            for r in rows_from(msg):
                self.w.add(r)
            self.msgs += 1
            self.last = time.time()
        except Exception as e:
            self.error = f"decode: {e}"

    def on_error(self, ws, err):
        self.error = str(err)[:300]
        self.mark_down(self.error)
        log.warning("%s error: %s", self.name, self.error)

    def on_close(self, ws, code, reason):
        self.connected = False
        self.mark_down(None)
        log.info("%s closed (%s %s)", self.name, code, reason)

    def start(self):
        tok = ux.token()
        self.ws = websocket.WebSocketApp(WS_URL, header={"Authorization": f"Bearer {tok}"},
                                         on_open=self.on_open, on_message=self.on_message,
                                         on_error=self.on_error, on_close=self.on_close)
        sslopt = {"cert_reqs": ssl.CERT_REQUIRED, "ca_certs": certifi.where()}   # verify TLS
        self.thread = threading.Thread(target=self.ws.run_forever,
                                       kwargs={"sslopt": sslopt, "ping_interval": 20, "ping_timeout": 10},
                                       daemon=True)
        self.thread.start()

    def stop(self):
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass
        self.connected = False

    def resubscribe(self, keys):
        new = [k for k in keys if k not in self.keys]
        if new and self.connected:
            self._send("sub", new, self.mode)
            self.keys += new


def in_hours(now: datetime) -> bool:
    if not (now.weekday() < 5 and START <= (now.hour, now.minute) < STOP):
        return False
    try:                                   # NSE holidays (research_out/calendar_cache.json, from Upstox): nothing trades
        from tradesign import is_trading_day
        return is_trading_day(now.strftime("%Y-%m-%d"))
    except Exception:
        return True


def write_status(state: str, conns: list[Conn], extra: dict):
    REC.mkdir(exist_ok=True)
    st = {"state": state, "updated": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"), **extra,
          "connections": [{"name": c.name, "mode": c.mode, "instruments": len(c.keys), "connected": c.connected,
                           "messages": c.msgs, "rows": c.w.rows, "error": c.error,
                           "last_message": datetime.fromtimestamp(c.last, IST).strftime("%H:%M:%S") if c.last else None}
                          for c in conns]}
    tmp = STATUS.with_suffix(".tmp")
    tmp.write_text(json.dumps(st, indent=1))
    tmp.replace(STATUS)


def run(force=False):
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *a: stop.set())
    while not stop.is_set():
        if not ux.available():
            write_status("no Upstox token", [], {})
            stop.wait(300)
            continue
        now = datetime.now(IST)
        if not (force or in_hours(now)):
            write_status("waiting for market hours (09:00-15:46 IST, Mon-Fri, NSE holidays skipped)", [], {})
            stop.wait(60)
            continue
        try:
            api = ux.Upstox()
            wide_keys, deep_keys, meta, spot = build_universe(api)
        except Exception as e:
            write_status(f"setup failed: {e}", [], {})
            log.warning("setup failed: %s", e)
            stop.wait(120)
            continue
        day = REC / now.strftime("%Y-%m-%d")
        day.mkdir(parents=True, exist_ok=True)
        old = json.loads((day / "instruments.json").read_text()) if (day / "instruments.json").exists() else {}
        (day / "instruments.json").write_text(json.dumps({**old, **meta}))
        writers = {"wide": Writer("wide"), "deep": Writer("deep")}
        conns = [Conn("wide", "full", wide_keys, writers["wide"], {}),
                 Conn("deep", "full_d30", deep_keys, writers["deep"], {})]
        for c in conns:
            c.day = day
            c.start()
        others = Others(api, day)
        base = conns                           # NIFTY's two connections; conns below also holds the other indexes' one
        centre, last_check = spot, time.time()
        recentre, rc_box = None, {}            # the re-centre check runs in its own thread: it calls Upstox over HTTP
        power, loop_t = power_source(), time.time()
        log.info("power: %s", power)
        if power == "battery":
            notify("Recorder on battery", "The Mac may sleep and stop recording. Plug it in.")
        log.info("recording: %d wide + %d deep instruments, spot %.1f", len(wide_keys), len(deep_keys), spot)
        while not stop.is_set():
            stop.wait(5)
            for w in writers.values():
                w.flush()
            others.step()
            conns = base + others.conns()
            now = datetime.now(IST)
            if time.time() - loop_t > 60:      # this loop itself was frozen: the Mac slept (nothing else stops it now)
                for c in conns:
                    c.mark_down(f"Mac asleep or recorder paused ({time.time() - loop_t:.0f}s)")
                log.warning("loop paused for %.0fs - Mac asleep?", time.time() - loop_t)
            loop_t = time.time()
            write_status("recording", conns, {"spot_at_start": centre})
            if not (force or in_hours(now)):
                break
            # a connection can stay open but go silent (12 Nov 2026: 16 minutes lost that way); force a reconnect
            for c in conns:
                if c.connected and c.last and time.time() - c.last > 20:
                    log.warning("%s silent for %.0fs - forcing reconnect", c.name, time.time() - c.last)
                    c.mark_down(f"feed went silent ({time.time() - c.last:.0f}s)")
                    try:
                        c.ws.close()
                    except Exception:
                        pass
                    c.connected = False
                    c.last = time.time()
            # reconnect dropped connections
            for c in conns:
                if not c.connected and (c.thread is None or not c.thread.is_alive()):
                    log.info("reconnecting %s", c.name)
                    c.start()
                if c.down_since and not c.notified and time.time() - c.down_since > 60:
                    c.notified = True
                    portal = any(k in (c.down_reason or "") for k in PORTAL)
                    notify("Wi-Fi login needed" if portal else "Recorder offline",
                           "The Wi-Fi is showing its login page: log in again in a browser so recording can resume." if portal
                           else f"{c.name} feed down for {(time.time() - c.down_since) / 60:.0f} min: {(c.down_reason or 'no data')[:80]}")
            # follow the market: add strikes when spot moves away from the centre (background thread, never blocks)
            if rc_box.get("done"):
                if rc_box.get("error"):
                    log.warning("re-centre check failed: %s", rc_box["error"])
                else:
                    w2, d2, m2, s2 = rc_box["result"]
                    if centre and abs(s2 / centre - 1) * 100 > RECENTER_PCT and base[0].connected:
                        base[0].resubscribe(w2)
                        (day / "instruments.json").write_text(json.dumps({**json.loads((day / "instruments.json").read_text()), **m2}))
                        centre = s2
                        log.info("re-centred around %.1f", s2)
                rc_box = {}
            if time.time() - last_check > 300 and (recentre is None or not recentre.is_alive()) and all(c.connected for c in base):
                last_check = time.time()
                rc_box = {}

                def check(box):
                    try:
                        box["result"] = build_universe(api)
                    except Exception as e:
                        box["error"] = str(e)[:300]
                    box["done"] = True
                recentre = threading.Thread(target=check, args=(rc_box,), daemon=True)
                recentre.start()
            if int(time.time()) % 300 < 5:      # power source changes (unplugged = the Mac may sleep)
                pw = power_source()
                if pw != power:
                    log.info("power: %s", pw)
                    if pw == "battery":
                        notify("Recorder on battery", "The Mac was unplugged and may sleep. Plug it in to keep recording.")
                    power = pw
        for c in conns:
            c.stop()
        for w in (*writers.values(), others.w):
            w.flush()
        write_status("session ended", conns, {})
        if force:
            break


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout)])
    run(force="--now" in sys.argv)
