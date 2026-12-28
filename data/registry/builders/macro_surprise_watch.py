"""macro_surprise_watch: run macro_surprise_alfred.py soon after FRED posts each release, instead of once at 10:40 ET
(quantum-navigator 1efbd71f, massive/p1lv). Triggered by FRED's own last_updated stamp of each series, not by a calendar:
econ_release_calendar_v2_pit holds CPI, PPI, NFP and GDP only, so 6 of the 11 series are not in it, and FRED posts 3 to 100 min
after the release (last posts seen 12-26: claims 08:34, jobs 08:50, CPI 09:04, PPI 10:10 ET).
Every POLL s until END (ET): a series whose last_updated is today and that has no row with today's release_date in the file is due;
a due series starts one full build plus its snapshot. ALFRED can lag the stamp, so a series still without its row is retried after
RETRY s, at most TRIES times (a revision-only update never gets a row). The 10:40 run stays as the catch-all.
Headline numbers come first: when econ_numbers_benzinga_v1/_landed.tsv gets a new line, macro_surprise_alfred.py --benzinga runs (seconds, no FRED).
Its rows do not count as held here, so ALFRED's value is still fetched when FRED posts. One process does both, so two builds never overlap.
Usage: macro_surprise_watch.py [--dry] (--dry: one round, prints what is due, builds nothing; WATCH_DAY and WATCH_FILE for tests). plan:P20"""
import ast, datetime as dt, json, os, re, subprocess, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
from zoneinfo import ZoneInfo
import pandas as pd
ET = ZoneInfo('America/New_York'); H = os.path.dirname(os.path.abspath(__file__)); G = os.path.dirname(H)
F = os.environ.get('WATCH_FILE', '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/macro_surprise_alfred_v1.parquet')
LANDED = os.path.join(os.path.dirname(F), 'econ_numbers_benzinga_v1', '_landed.tsv')
POLL, RETRY, TRIES, END = 60, 180, 5, dt.time(10, 36)
K = re.search(r'=\s*(\S+)', open('/mnt/nas/data/code/apis/jobs-api/.env.secret').read()).group(1)


def series():   # the builder's own list, read without running it
    for n in ast.parse(open(f'{H}/macro_surprise_alfred.py').read()).body:
        if isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == 'S': return list(ast.literal_eval(n.value))
    raise SystemExit('no S in macro_surprise_alfred.py')


def stamp(s):   # FRED last_updated as an ET time; None when the request fails (next round asks again)
    try:
        b = json.dumps({'seriesIds': s, 'maxItems': 1, 'sortOrder': 'desc', 'limit': 1}).encode()
        r = json.loads(urllib.request.urlopen(urllib.request.Request('http://192.168.1.168:8091/fred-economic-data/run', b,
            {'Content-Type': 'application/json', 'X-RapidAPI-Proxy-Secret': K}), timeout=30).read())
        return dt.datetime.fromisoformat((r['items'] if isinstance(r, dict) else r)[0]['lastUpdated'] + ':00').astimezone(ET)
    except Exception as e: print('stamp', s, type(e).__name__, str(e)[:120], flush=True)


def held(day):   # series that already have a row released on day
    o = pd.read_parquet(F); o = o[o.print_source == 'alfred'] if 'print_source' in o else o; return set(o.series[o.release_date.dt.strftime('%Y-%m-%d') == day])


def due(stamps, have, day, tried, now):
    return [s for s, t in stamps.items() if t and t.strftime('%Y-%m-%d') == day and s not in have
            and tried.get(s, (0, 0))[0] < TRIES and now - tried.get(s, (0, 0))[1] >= RETRY]


def landed(): return os.path.getsize(LANDED) if os.path.exists(LANDED) else 0


def build(*args):
    subprocess.run([sys.executable, '-u', f'{H}/macro_surprise_alfred.py', *args], check=True, timeout=900)
    subprocess.run([sys.executable, f'{G}/snapshot_inplace.py'], check=True, timeout=120,
                   env={**os.environ, 'SNAP_ONLY': 'macro_surprise_alfred_v1', 'SNAP_GAP_H': '0'})


def main():
    dry = '--dry' in sys.argv; day = os.environ.get('WATCH_DAY') or dt.datetime.now(ET).strftime('%Y-%m-%d'); S = series(); tried = {}; bad = blind = 0; seen = -1; asked = 0
    print('watch start', dt.datetime.now(ET).strftime('%Y-%m-%d %H:%M:%S ET'), 'pod', os.uname().nodename, flush=True)   # well after 08:31 = a replacement pod: leave that day's delays out
    while True:
        if not dry and (n := landed()) != seen:   # the first round always builds: a number may have landed before the start
            try: build('--benzinga'); seen = n; print(dt.datetime.now(ET).strftime('%H:%M:%S'), 'headline build done', flush=True)
            except Exception as e: bad += 1; seen = n; print('headline build failed', type(e).__name__, str(e)[:300], flush=True)
        if not dry and time.time() - asked < POLL and dt.datetime.now(ET).time() < END: time.sleep(5); continue
        asked = time.time()
        have = held(day)
        with ThreadPoolExecutor(4) as x: st = dict(zip(S, x.map(stamp, S)))
        blind = blind + 1 if not any(st.values()) else 0
        d = due(st, have, day, tried, time.time())
        if dry: print('day', day, 'held', sorted(have), 'due', d, {s: str(t) for s, t in st.items()}); return
        if d:
            print(dt.datetime.now(ET).strftime('%H:%M:%S'), 'due', {s: st[s].strftime('%H:%M:%S') for s in d}, flush=True)
            try: build()
            except Exception as e: bad += 1; print('build failed', type(e).__name__, str(e)[:300], flush=True)
            got = held(day) & set(d)
            for s in d: tried[s] = (tried.get(s, (0, 0))[0] + 1, time.time())
            print(dt.datetime.now(ET).strftime('%H:%M:%S'), 'in the file now', sorted(got), 'not yet', sorted(set(d) - got), flush=True)
        if dt.datetime.now(ET).time() >= END: break
    print('end: held today', sorted(held(day)), 'tried', {s: n for s, (n, _) in tried.items()}, 'failed builds', bad, flush=True)
    sys.exit(1 if bad or blind else 0)


if __name__ == '__main__': main()
