"""Shrink a day's live recordings once the session is over.

recordings/YYYY-MM-DD/wide_HH.csv.gz  -> wide.parquet     every tick kept (sorted, zstd); ~80 MB/day
recordings/YYYY-MM-DD/deep_HH.csv.gz  -> deep_5s.parquet  30-level book, last snapshot per instrument
                                                          per 5 seconds; ~17 MB/day
recordings/YYYY-MM-DD/other_HH.csv.gz -> other.parquet    SENSEX and BANKNIFTY, every tick kept; ~100 MB/day
Ticks and top-5 depth for the deep instruments are already in wide (they are a subset).

Raw .csv.gz files are kept for the KEEP_RAW most recent recording days, then deleted, but only for days
whose parquet files were written and re-read with matching row counts (see compacted.json).
Target: ~300 MB/day with the other indexes, ~6 GB/month.
"""
from __future__ import annotations

import gzip
import io
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
REC = ROOT / "recordings"
IST = timezone(timedelta(hours=5, minutes=30))
KEEP_RAW = 0          # raw files go once the parquet copy is verified (Mac storage); was 5
DEEP_SEC = 5


def read_gz(p: Path) -> pd.DataFrame:
    """Read a multi-member gzip CSV; tolerate a cut-off final member (power loss, kill)."""
    buf = bytearray()
    with gzip.open(p, "rb") as f:
        try:
            while True:
                b = f.read(1 << 20)
                if not b:
                    break
                buf += b
        except (EOFError, OSError):
            pass
    buf = bytes(buf[: buf.rfind(b"\n") + 1])
    if not buf:
        return pd.DataFrame()
    df = pd.read_csv(io.BytesIO(buf), dtype={"key": str, "bids": str, "asks": str})
    # one fixed schema across hours: timestamps int64, text as str, everything else float64
    for c in df.columns:
        if c in ("exch_ts", "recv_ts"):
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0).astype("int64")
        elif c not in ("key", "bids", "asks"):
            df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")
    return df


def day_done(d: Path) -> bool:
    today = datetime.now(IST).date().isoformat()
    if d.name < today:
        return True
    if d.name > today:
        return False
    now = datetime.now(IST)
    if now.hour * 60 + now.minute < 15 * 60 + 45:
        return False
    try:
        st = json.loads((REC / "status.json").read_text())
        return st.get("state") != "recording"
    except Exception:
        return True


def ticks(d: Path, name: str) -> int:
    """<name>_HH.csv.gz -> <name>.parquet: every tick, hour by hour so memory stays small. Returns the rows written."""
    tmp, writer, n_in = d / f"{name}.parquet.tmp", None, 0
    for f in sorted(d.glob(f"{name}_*.csv.gz")):
        df = read_gz(f)
        if df.empty:
            continue
        df = df.sort_values(["key", "exch_ts"], kind="stable").reset_index(drop=True)
        t = pa.Table.from_pandas(df, preserve_index=False)
        if writer is None:
            schema = t.schema
            writer = pq.ParquetWriter(tmp, schema, compression="zstd", compression_level=19)
        writer.write_table(t.cast(schema))
        n_in += len(df)
    if writer is not None:
        writer.close()
        n_out = pq.ParquetFile(tmp).metadata.num_rows
        if n_out != n_in:
            raise RuntimeError(f"{d.name} {name}: wrote {n_out} rows, expected {n_in}")
        tmp.replace(d / f"{name}.parquet")
    return n_in


def compact(d: Path) -> dict:
    out = {"day": d.name, "at": datetime.now(IST).strftime("%Y-%m-%d %H:%M")}
    if any(d.glob("wide_*.csv.gz")):
        out["wide_rows"] = ticks(d, "wide")
    # deep: 30-level book, last snapshot per instrument per DEEP_SEC seconds
    parts = []
    deep_in = 0
    for f in sorted(d.glob("deep_*.csv.gz")):
        df = read_gz(f)
        if df.empty:
            continue
        deep_in += len(df)
        df["_b"] = df.exch_ts // (DEEP_SEC * 1000)
        parts.append(df.sort_values(["key", "exch_ts"], kind="stable").groupby(["key", "_b"]).tail(1).drop(columns="_b"))
    if parts:
        dd = pd.concat(parts).sort_values(["key", "exch_ts"], kind="stable")
        dd = dd.assign(_b=dd.exch_ts // (DEEP_SEC * 1000)).groupby(["key", "_b"]).tail(1).drop(columns="_b")
        tmp = d / "deep_5s.parquet.tmp"
        dd.to_parquet(tmp, compression="zstd", compression_level=19, index=False)
        if pq.ParquetFile(tmp).metadata.num_rows != len(dd):
            raise RuntimeError(f"{d.name} deep: row count mismatch")
        tmp.replace(d / "deep_5s.parquet")
        out.update(deep_rows_raw=deep_in, deep_rows_kept=len(dd))
    # the other indexes come last and can't spoil NIFTY's files
    if any(d.glob("other_*.csv.gz")):
        try:
            out["other_rows"] = ticks(d, "other")
        except Exception as e:
            out["other_error"] = str(e)[:300]
            print(f"{d.name}: SENSEX and BANKNIFTY not compacted: {e}", file=sys.stderr)
    raw = sum(f.stat().st_size for f in d.glob("*.csv.gz"))
    new = sum(f.stat().st_size for f in d.glob("*.parquet"))
    out.update(raw_mb=round(raw / 1e6, 1), compact_mb=round(new / 1e6, 1))
    (d / "compacted.json").write_text(json.dumps(out, indent=1))
    return out


def main():
    if not REC.exists():
        print("no recordings yet")
        return
    days = sorted(p for p in REC.iterdir() if p.is_dir() and len(p.name) == 10 and p.name[4] == "-")
    for d in days:
        if (d / "compacted.json").exists() or not day_done(d) or not any(d.glob("*.csv.gz")):
            continue
        try:
            r = compact(d)
            print(f"{d.name}: {r.get('raw_mb')} MB raw -> {r.get('compact_mb')} MB "
                  f"({r.get('wide_rows', 0):,} ticks; deep {r.get('deep_rows_raw', 0):,} -> {r.get('deep_rows_kept', 0):,})")
        except Exception as e:                      # leave raw files in place
            print(f"{d.name}: compaction failed: {e}", file=sys.stderr)
    # delete raw files beyond the newest KEEP_RAW compacted days
    done = [d for d in days if (d / "compacted.json").exists()]
    for d in done[:max(0, len(done) - KEEP_RAW)]:
        raw = [f for f in d.glob("*.csv.gz") if not f.name.startswith("other_") or (d / "other.parquet").exists()]
        if raw and (d / "wide.parquet").exists():
            mb = sum(f.stat().st_size for f in raw) / 1e6
            for f in raw:
                f.unlink()
            print(f"{d.name}: removed {len(raw)} raw files ({mb:.0f} MB); parquet kept")
    total = sum(f.stat().st_size for f in REC.rglob("*") if f.is_file()) / 1e9
    print(f"recordings total: {total:.2f} GB")


if __name__ == "__main__":
    main()
