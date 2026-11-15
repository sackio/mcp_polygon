#!/usr/bin/env python3
"""snapshot_inplace: dated, append-only snapshots of every registered single-file refdata parquet that is rewritten in place
(quantum-navigator 2026-11-14: the replay engine must serve each file as it stood on the sim date; dod-big used a 10-31 mapping on 10-30).

For each meta.json collection whose file is <= CAP_MB, on first sight and whenever its mtime moves, copies the bytes to
  refdata/_snapshots/<collection>/<YYYY-MM-DD>.parquet      (date = ET date of the source file's mtime)
A snapshot for a PAST date is never rewritten; today's may be replaced by a later rewrite the same day (it then holds that date's
end-of-day state). Replay rule: for sim date D use the newest snapshot dated < D (state at D's open, no look-ahead).
Collections over CAP_MB are listed in _snapshots/_index.tsv with snapshotted=no. Run every 10 min from massive-loop (jobs.tsv)."""
import json, os, shutil, sys, time, datetime as dt
from zoneinfo import ZoneInfo
D = '/mnt/nas/data/code/forks/mcp_polygon/data/'; S = D + 'refdata/_snapshots/'; ET = ZoneInfo('America/New_York')
CAP_MB = float(os.environ.get('SNAP_CAP_MB', '50')); RECENT_D = 14
# over the cap but read by replayed books with no available_at clip (thread-alpaca-1 for quantum-navigator, 2026-11-14)
FORCE = {'benzinga_news_headlines_v2', 'stock_day_aggs_unadj', 'ticker_snapshots_monthend'}
m = json.load(open(D + 'registry/meta.json')); os.makedirs(S, exist_ok=True)
today = dt.datetime.now(ET).date().isoformat(); idx = []; n = 0
for k, v in m.items():
    p = D + (v.get('path') or f'refdata/{k}.parquet')
    if not p.endswith('.parquet') or not os.path.isfile(p): continue
    st = os.stat(p); mb = st.st_size / 1e6
    if k not in FORCE and mb > CAP_MB and time.time() - st.st_mtime > RECENT_D * 86400: continue  # big and not rewritten lately: not an in-place set
    if k not in FORCE and mb > CAP_MB: idx.append((k, round(mb), 'no (size)')); continue
    idx.append((k, round(mb), 'yes'))
    day = dt.datetime.fromtimestamp(st.st_mtime, ET).date().isoformat(); od = S + k + '/'; o = od + day + '.parquet'
    stamp = od + '.src_mtime'
    if os.path.exists(stamp) and open(stamp).read().strip() == repr(st.st_mtime): continue
    if os.path.exists(o) and day < today: continue  # past dates are frozen
    os.makedirs(od, exist_ok=True); tmp = o + '.part'
    shutil.copyfile(p, tmp)
    if os.stat(p).st_mtime != st.st_mtime: os.remove(tmp); continue  # source rewritten mid-copy: next pass
    os.replace(tmp, o); open(stamp, 'w').write(repr(st.st_mtime)); n += 1
with open(S + '_index.tsv.part', 'w') as f:
    f.write('collection\tmb\tsnapshotted\n'); f.writelines(f'{a}\t{b}\t{c}\n' for a, b, c in sorted(idx))
os.replace(S + '_index.tsv.part', S + '_index.tsv')
print(dt.datetime.now(ET).isoformat(timespec='seconds'), 'snapshots written', n, 'collections', sum(c == 'yes' for *_, c in idx), 'over cap', sum(c != 'yes' for *_, c in idx), flush=True)
