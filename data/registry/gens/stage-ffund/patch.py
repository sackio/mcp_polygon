#!/usr/bin/env python3
"""stage-ffund: factor_fund_pit_v1 rebuilt on the corrected ticker_sector_pit_v1 (owner quantum-data, plan:P20). Changes the producer text only. REGISTRY env = registry dir."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
e = next(d for d in ds if d['name'] == 'factor_fund_pit_v1'); p = e['provenance']['producer']
for a, b in ((" (qd/factor-fund 55588417c); owner quantum-data; file /mnt/store/zquantum/qf-data/refdata/factor_fund_pit_v1/factor_fund_pit_v1.parquet (server5).", "; owner quantum-data; file /mnt/db/quantum/qf-data/vintages/factor_fund/factor_fund_pit_v1.parquet. Rebuilt whole 2026-12-25 on the corrected ticker_sector_pit_v1 (its past factor statements were hidden until 2026-11-02): 887 rows where the 12-22 table had 669, and 300 of those named another fund. From then on append-only: CronJob qd-factor-fund adds a month-end the evening its last session has bars."),
             ("available_at = max visible_at of every input row used.", "available_at = the latest of: max visible_at of every input row used, window_end + 1 day 00:00 ET (volume counts trades to 20:00 ET), and, for a month-end added late, the time of that run. The rows to 2026-11-30 were computed on 2026-12-25 from inputs as visible at each month-end.")):
    assert p.count(a) == 1, a; p = p.replace(a, b)
e['provenance']['producer'] = p
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
