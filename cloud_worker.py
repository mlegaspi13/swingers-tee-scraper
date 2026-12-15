import subprocess
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

PST = ZoneInfo("America/Los_Angeles")

while True:
    now = datetime.now(PST)
    print(f"[{now:%Y-%m-%d %I:%M:%S %p PST}] Starting 7-day SoCal tee-time sync...", flush=True)
    subprocess.run([sys.executable, "swingers_aggregator.py", "--days", "7"], check=False)

    # Sleep 15 mins during golf waking hours (5 AM - 11:59 PM PST), 90 mins overnight
    sleep_secs = 900 if 5 <= now.hour <= 23 else 5400
    print(f"Sync complete. Sleeping {sleep_secs // 60} minutes...", flush=True)
    time.sleep(sleep_secs)
