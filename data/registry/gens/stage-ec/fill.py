#!/usr/bin/env python3
"""Stage gen ec (12-07): entity_col + value_kind on every stored entry (thread-quantum-navigator-9 d74d8b7b; schema
quantum-feed 76ea6a81c, quantum-data 377da01d: serving fields, no entry_sha256 move) + dividends_pit_v1 schema gains the flat
ticker/ex_dividend_date/cash_amount columns its store already carries (that one DOES move its entry hash: re-sign).
Rules: entity_col = 'ticker' if the schema (or explode.as) has it; symphony_ticker_* -> 'id'; fundamentals_asfiled_v1 -> 'cik';
wire stores (payload binary) -> 'subject'; market-wide -> null. value_kind: every non-key, non-stamp numeric column -> number;
symphony letter columns (E T V Q B K and their _d5/_fine/code variants) -> code. Writes registry_v0.json + entries_to_sign.tsv here.
Usage: QF_PIPELINE=<qf with the schema> fill.py"""
import json, os, re, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json'))
EXTRA = {'mind_events_v1'}   # navigator-9 c48859f6: wire store, storage pending the backfill
CODE = re.compile(r'^(E|T|V|Q|B|K|code)(_d5|_fine|_v\d+)?$')
STAMP = re.compile(r'(_utc|_ns|_at|_ts)$|^(available_at|visible_at|captured_at|landed_at|first_seen|recv_ns|sip_timestamp|participant_timestamp|sequence_number)$')
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
for d in live['datasets']:
    if d['name'] == 'dividends_pit_v1' and not os.environ.get('NO_DIV'):   # needs reviewer re-sign (moves entry hash)
        d['schema'].update({'ticker': 'string', 'ex_dividend_date': 'date', 'cash_amount': 'float64'})
    if not d.get('storage') and d['name'] not in EXTRA: continue
    sc = d.get('schema') or {}; n = d['name']
    ex = (d.get('explode') or {}).get('as')
    if n.startswith('symphony_ticker'): ent = 'id'
    elif n.startswith('symphony_market'): ent = None
    elif 'ticker' in sc or ex == 'ticker': ent = 'ticker'
    elif n == 'fundamentals_asfiled_v1': ent = 'cik'
    elif sc.get('payload') == 'binary' or n == 'mind_events_v1': ent = 'subject'
    else: ent = None
    st = d.get('stamping') or {}
    ac = st.get('avail_col'); skip = set(d.get('key') or []) | set(ac if isinstance(ac, list) else [ac]) | {d.get('event_time_col')}
    vk = {}
    for c, t in sc.items():
        if c in skip or STAMP.search(c): continue
        if CODE.match(c) and n.startswith('symphony'): vk[c] = 'code'
        elif re.match(r'^(float|int|uint|double)', str(t)): vk[c] = 'number'
    d['entity_col'] = ent; d['value_kind'] = vk
out = {k: v for k, v in live.items() if k != 'generation'}
out['generation'] = Q.generation(live['datasets'], live['aliases']) if live.get('aliases') else Q.generation(live['datasets'])
out = {'registry_version': live['registry_version'], 'generation': out['generation'], 'datasets': live['datasets'], **({'aliases': live['aliases']} if live.get('aliases') else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
moved = [d['name'] for d in live['datasets'] if Q.entry_sha256(d) != old[d['name']]]
with open(f'{G}/entries_to_sign.tsv', 'w') as f:
    f.write('name\tentry_sha256\tnew_or_changed\n'); [f.write(f"{d['name']}\t{Q.entry_sha256(d)}\tchanged\n") for d in live['datasets'] if d['name'] in moved]
print('gen', out['generation'], 'stored', sum(1 for d in live['datasets'] if d.get('storage')), 'entry hash moved', moved)
for d in live['datasets']:
    if d.get('storage'): print(' ', d['name'], d['entity_col'], len(d['value_kind']))
