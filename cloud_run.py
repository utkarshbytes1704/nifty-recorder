#!/usr/bin/env python3
"""cloud_run.py — Runs recorder.py on a GitHub Actions machine until a given IST time, then stops it cleanly.

  python cloud_run.py --until 12:30
GitHub stops any job at 6 hours, so the run is also capped at 5 h 40 min from start.
"""
import argparse
import subprocess
import sys
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
ap = argparse.ArgumentParser()
ap.add_argument("--until", required=True, help="HH:MM IST")
a = ap.parse_args()
hh, mm = map(int, a.until.split(":"))
now = datetime.now(IST)
stop = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
deadline = min(stop, now + timedelta(hours=5, minutes=40))
if deadline <= now:
    print(f"{now:%H:%M} IST is already past {a.until}; nothing to record.")
    sys.exit(0)
print(f"recording from {now:%H:%M} until {deadline:%H:%M} IST", flush=True)
p = subprocess.Popen([sys.executable, "recorder.py"])
while p.poll() is None and datetime.now(IST) < deadline:
    time.sleep(5)
if p.poll() is None:
    p.terminate()                      # recorder.py flushes its files on SIGTERM
    try:
        p.wait(120)
    except subprocess.TimeoutExpired:
        p.kill()
print(f"stopped at {datetime.now(IST):%H:%M:%S} IST", flush=True)
