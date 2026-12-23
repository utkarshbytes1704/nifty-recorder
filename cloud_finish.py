#!/usr/bin/env python3
"""cloud_finish.py — After the session: compacts today's recording and uploads it to the private
Hugging Face dataset (secrets HF_TOKEN and HF_REPO). The Mac's nightly pull_backup.py fetches it from there.

Fails (red run, so GitHub emails) when a trading day has no recording or a badly incomplete one. Whatever was recorded
is uploaded first. NSE holidays, and spare runs that start after the day is already uploaded, pass."""
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import compact_recordings as cr

MIN_MINUTES = 330     # of the 375 between 09:15 and 15:30 IST; a normal day loses about 3 at the 12:30 hand-over


def minutes_covered(f, day: str) -> int:
    """How many of the session's 375 minutes have at least one tick (exchange time)."""
    if not f.exists():
        return 0
    import numpy as np
    import pyarrow.parquet as pq
    open_ms = int(datetime.fromisoformat(f"{day}T09:15:00+05:30").timestamp() * 1000)
    got = set()
    for b in pq.ParquetFile(f).iter_batches(columns=["exch_ts"]):
        m = (b.column(0).to_numpy(zero_copy_only=False) - open_ms) // 60000
        got.update(np.unique(m[(m >= 0) & (m < 375)]).tolist())
    return len(got)


def market_closed(day: str) -> bool:
    """Weekend or NSE holiday: the saved list first, then Upstox (the saved list only covers the year it was made).
    This needs no token. If Upstox can't be reached, the day counts as a trading day, so the run fails."""
    from tradesign import is_trading_day
    if not is_trading_day(day):
        return True
    try:
        import requests
        r = requests.get(f"https://api.upstox.com/v2/market/holidays/{day}", headers={"Accept": "application/json"}, timeout=30)
        r.raise_for_status()
        for h in r.json().get("data") or []:
            closed = h.get("closed_exchanges") or []        # empty on Diwali, which has only the short evening session
            if h.get("holiday_type") == "TRADING_HOLIDAY" and ("NFO" in closed or not closed):
                print(f"{day} is a market holiday: {h.get('description')}")
                return True
    except Exception as e:
        print(f"could not ask Upstox about holidays: {e}")
    return False


def alarm(msg: str):
    print(f"::error title=Recording problem::{msg}")     # shown at the top of the run's page
    sys.exit(1)


day = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d")
d = cr.REC / day
if not d.exists() or not list(d.glob("wide_*.csv.gz")):
    if market_closed(day):
        print(f"no recording for {day}: market closed")
        sys.exit(0)
    from huggingface_hub import HfApi
    try:
        if HfApi(token=os.environ.get("HF_TOKEN", "").strip()).file_exists(
                os.environ.get("HF_REPO", "").strip(), f"days/{day}/compacted.json", repo_type="dataset"):
            print(f"nothing recorded in this run; {day} is already uploaded")
            sys.exit(0)
    except Exception as e:
        print(f"could not check Hugging Face: {e}")
    alarm(f"No data recorded for {day}, a trading day. Check the Upstox token and the 'Record' steps.")
info = cr.compact(d)
print(info)
if not (d / "compacted.json").exists():
    sys.exit("compaction failed; nothing uploaded")

from huggingface_hub import HfApi  # noqa: E402

repo, token = os.environ.get("HF_REPO", "").strip(), os.environ.get("HF_TOKEN", "").strip()
if not repo or not token:
    sys.exit("HF_REPO / HF_TOKEN secrets are not set")
api = HfApi(token=token)
api.create_repo(repo, repo_type="dataset", private=True, exist_ok=True)
api.upload_folder(folder_path=str(d), path_in_repo=f"days/{day}", repo_id=repo, repo_type="dataset",
                  allow_patterns=["*.parquet", "*.json"], commit_message=f"recording {day}")
print(f"uploaded days/{day} to {repo}")

problems = []
n = minutes_covered(d / "wide.parquet", day)
print(f"NIFTY feed covers {n} of 375 session minutes")
if n < MIN_MINUTES:
    problems.append(f"NIFTY data covers only {n} of 375 session minutes")
if not info.get("deep_rows_kept"):
    problems.append("the 30-level book is missing")
if not info.get("other_rows"):
    problems.append("SENSEX and BANKNIFTY are missing")
if problems and not market_closed(day):
    alarm(f"{day}: " + "; ".join(problems) + ". What was recorded has been uploaded.")
