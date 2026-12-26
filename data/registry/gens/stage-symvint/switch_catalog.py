"""symphony_ticker_v1 -> vintage-folder lane, in external.json AND catalog.json (quantum-data 44335b6f 12-26, plan:P20). STAGED: run only on
quantum-navigator's clear, under `flock -w 1500 /tmp/wdcat.lock`. OUT=<dir> writes both files there instead of live."""
import json, os
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))) + '/'; OUT = os.environ.get('OUT', R).rstrip('/') + '/'
root, bf, N = '/mnt/db/quantum/qf-data/vintages/symphony_ticker_v1', '20261223T194924Z', 'symphony_ticker_v1'
assert os.path.isfile(f'{root}/vintage={bf}/codes_ticker.parquet')
E = json.load(open(R + 'external.json')); C = json.load(open(R + 'catalog.json'))
new = dict(kind='lane', asof_via='vintage_dir', lane_root=root, vintage_file='codes_ticker.parquet', path=root + '/vintage=<stamp>/codes_ticker.parquet',
  description='Symphony v1.1 per-ticker daily codes (T V), 2022+. Versioned: a new folder vintage=<UTC stamp>/codes_ticker.parquet, holding every year, is written when any yearly source file changes.',
  refresh='daily 07:25 ET (CronJob qd-symphony-market-core), a new vintage folder only when a yearly file changed (sha256); vintages are never rewritten',
  available_at="The newest vintage visible at T (max(vintage stamp, file mtime)), then rows by: session D's code usable at max(D 16:20 ET, available_at); null available_at = never served. A restated letter is known from the vintage that first holds it.",
  revisions='versioned: a later vintage may restate earlier dates. The yearly files under regime-atlas-v1/export/codes_ticker/ are still rewritten in place: do not read them for past dates.',
  vintage_backfill={'vintage': bf, 'note': f'Reads before the first vintage ({bf}) serve that vintage filtered by row available_at <= T. BACKFILL: earlier in-place rewrites were not captured.'},
  history_since='2026-12-23T19:49:24Z',
  traps='Read through load(asof=) or the store only: the folder holds every vintage, and reading it raw unions them.')
n = 0
for ds in (E, C['datasets']):
    for d in ds:
        if d['name'] == N: assert 'asof_via' not in d; d.update(new); n += 1
assert n == 2, n
for f, o, a in (('external.json', E, False), ('catalog.json', C, True)):
    t = OUT + f + '.tmp%d' % os.getpid()
    with open(t, 'w') as h: json.dump(o, h, indent=1, ensure_ascii=a)
    os.replace(t, OUT + f)
print('ok', OUT)
