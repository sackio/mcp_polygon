#!/usr/bin/env python3
"""Signed gen (12-08, Ben a9b #quantum-navigator 17:53Z, massive/pj8 item 5): row-level history for capture-only stores, each row stamped at
its publication time; revising sources tagged revisable; earnings_ah_panel_v1 + insider_replay_scores pit_from removed (computed, rebuilt in place) (asof_index serves the row rule before the first capture, with revises:).
- vix_daily_cboe, vix3m_daily_cboe, vix9d_daily_cboe: release moved from next XNYS session 00:00 to the session itself 16:15 ET (the Cboe
  close; navigator 17:53Z; asof_cadence minute, else the daily period close (next 00:00) overrides 16:15); revisions immutable (Cboe does not revise closes; navigator 17:58Z; unconfirmed is refused in replay).
- treasury_curve NEW (was not registered): key date|dataset|tenor, avail available_at = date 18:00 ET (Treasury posts ~18:00 ET; INFERRED,
  not measured); pit_from 1990-01-02; revises: yes (current-methodology history, not as-published vintages). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n in ('vix_daily_cboe', 'vix3m_daily_cboe', 'vix9d_daily_cboe'):
    st = by[n]['stamping']; assert st['release'] == {'calendar': 'XNYS', 'bdays': 1, 'at': '00:00:00'}, n
    st['release'] = {'calendar': 'XNYS', 'bdays': 0, 'at': '16:15:00'}; st['asof_cadence'] = 'minute'; by[n]['revisions'] = {'class': 'immutable'}   # Cboe does not revise closes (navigator 17:58Z)
for n in ('earnings_ah_panel_v1', 'insider_replay_scores'):   # computed panels rebuilt in place = our own lookahead (navigator 17:59Z, memo
    assert by[n].get('pit_from'); by[n]['pit_from'] = None          # 4cc21a8b): no row history; only real captures serve until the owner
                                                                    # rebuilds append-only keyed (row, computed_at) or retires to qf-library
assert 'treasury_curve' not in by
ds.append({'name': 'treasury_curve', 'publisher': 'massive', 'owner': 'massive',
           'schema': {'date': 'timestamp[ns]', 'dataset': 'string', 'tenor': 'string', 'value': 'float64', 'available_at': 'timestamp_ns_utc'},
           'key': ['date', 'dataset', 'tenor'], 'event_time_col': 'date',
           'stamping': {'asof_cadence': 'minute', 'avail_col': 'available_at', 'avail_unit': 'ns'},
           'frontier': {'kind': 'schedule', 'schedule': 'daily via registry-daily-regen (builders/treasury_curve.py; re-reads the last 30 days)'},
           'revisions': {'class': 'unconfirmed'}, 'pit_from': '1990-01-02',
           'provenance': {'kind': 'model', 'producer': 'US Treasury daily par/real yield curve and bill rates via builders/treasury_curve.py; available_at = date 18:00 America/New_York (Treasury posts ~18:00 ET; INFERRED, not measured); current-methodology history, not as-published vintages', 'cutoff': '2026-12-08T23:59:59-05:00'},
           'planted_future': {'key': {'date': '2099-01-01', 'dataset': '__planted__', 'tenor': '__planted__'}},
           'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live', 'replay']})
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
