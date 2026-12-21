#!/usr/bin/env python3
"""cloud_finish.py — After the session: compacts today's recording and uploads it to the private
Hugging Face dataset (secrets HF_TOKEN and HF_REPO). The Mac's nightly pull_backup.py fetches it from there."""
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import compact_recordings as cr

day = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d")
d = cr.REC / day
if not d.exists() or not list(d.glob("wide_*.csv.gz")):
    print(f"no recording for {day} (market holiday, or the feed never connected - check the 'Record' steps)")
    sys.exit(0)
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
