"""symphony_ticker_v1: vintage_backfill 20261223T194924Z -> 20261222T123600Z and its note, in catalog.json AND external.json (catalog is rebuilt from
it). quantum-data/p28j, DMs aece1c48 and 130426b5; reviewer digest cdaa901a9d2a0dfb. STAGED: run only on quantum-data's DM that quantum-reviewer has signed and the folder is in
place, in the same step as the folder, under `flock -w 1500 /tmp/wdcat.lock`. OUT=<dir> writes both files there instead of live.."""
import json, os
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))) + '/'; OUT = os.environ.get('OUT', R).rstrip('/') + '/'
N, OLD, NEW = 'symphony_ticker_v1', '20261223T194924Z', '20261222T123600Z'
NOTE = ('Letters from the table built 2026-12-22 07:36 ET are kept as the first capture and served at their own times. Session 2026-12-22\'s letters are '
        'in that capture folder too and are served from 2026-12-23 00:38 ET, the build that first held them. Letters changed by the 2026-12-23 export were '
        'captured 2026-12-23 14:49 ET and served from 2026-12-24 17:22 ET. Rewrites before 2026-12-22 were not captured.')
if OUT == R:
    # load.py ranks vintages by max(stamp, file mtime): a folder copied without its old mtime would outrank the newest vintage
    f = f'/mnt/db/quantum/qf-data/vintages/{N}/vintage={NEW}/codes_ticker.parquet'
    assert os.path.isfile(f), 'the new capture folder is not there'
    assert os.path.getmtime(f) <= 1797942960, 'file mtime is after 2026-12-22T12:36:00Z: it would be served as a later vintage'
E = json.load(open(R + 'external.json')); C = json.load(open(R + 'catalog.json')); n = 0
for ds in (E, C['datasets']):
    for d in ds:
        if d['name'] == N: assert d['vintage_backfill']['vintage'] == OLD; d['vintage_backfill'] = {'vintage': NEW, 'note': NOTE}; n += 1
assert n == 2, n
for f, o, a in (('external.json', E, False), ('catalog.json', C, True)):
    t = OUT + f + '.tmp%d' % os.getpid()
    with open(t, 'w') as h: json.dump(o, h, indent=1, ensure_ascii=a)
    os.replace(t, OUT + f)
print('ok', OUT)
