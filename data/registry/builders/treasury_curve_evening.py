"""treasury_curve_evening: hold today's Treasury curve before 21:00 ET, its availability rule (thread-quantum-data-20 51121b06). Runs treasury_curve.py
until today's date is in treasury_curve.parquet for all three curves, every RETRY s, last start before END, then snapshots the table and its captures file. A day
without a curve (holiday) ends with exit 0; exit 1 only when every run of the builder failed, or the snapshot did. plan:P20"""
import datetime as dt, os, subprocess, sys, time
from zoneinfo import ZoneInfo
import pandas as pd
ET = ZoneInfo('America/New_York'); H = os.path.dirname(os.path.abspath(__file__)); G = os.path.dirname(H)
F = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/treasury_curve.parquet'; RETRY, END = 300, dt.time(20, 55)


def clock(): return dt.datetime.now(ET)
def newest(): return pd.read_parquet(F, columns=['date', 'dataset']).groupby('dataset').date.max().min().strftime('%Y-%m-%d')   # all three curves have it
def build(): return subprocess.run([sys.executable, '-u', f'{H}/treasury_curve.py'], timeout=280).returncode == 0
def snap(): subprocess.run([sys.executable, f'{G}/snapshot_inplace.py'], check=True, timeout=120, env={**os.environ, 'SNAP_ONLY': 'treasury_curve', 'SNAP_GAP_H': '0'})


def main():
    day = clock().strftime('%Y-%m-%d'); ok = n = 0
    while newest() < day and clock().time() < END:
        t = time.time(); n += 1
        try: ok += build()
        except subprocess.TimeoutExpired: print('builder timed out', flush=True)
        print(clock().strftime('%H:%M:%S'), 'run', n, 'newest date', newest(), flush=True)
        if newest() < day and clock().time() < END: time.sleep(max(0, RETRY - (time.time() - t)))
    if ok: snap()
    print('end:', 'have' if newest() >= day else 'no curve for', day, 'runs', n, 'ok', ok, flush=True)
    sys.exit(1 if n and not ok else 0)


if __name__ == '__main__': main()
