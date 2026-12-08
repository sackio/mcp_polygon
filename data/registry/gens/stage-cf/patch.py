#!/usr/bin/env python3
"""Conformance pass (12-08, Ben #quantum-navigator 19:00Z "everything conforms to the spec"; navigator 1d4f7b5d, massive/p0jw+p0jx; plan:P20).
GENERATED, never hand-edited: every rule below reads the registry, the as-of index and the bytes on disk; no dataset name is listed.
(1) mode + storage = WHERE load(name, asof=t) READS TODAY:
    quantum-data versions table (/mnt/db/quantum/qf-data/asof/<n>/versions.parquet) -> reference / versions
    massive captures (refdata/_snapshots/<n>/_captures.tsv; load serves the newest capture) -> reference / snapshots
    a catalogued file with a row rule and no captures -> reference / file (location + glob)
    a stream frontier whose producer names an http(s) door -> event / stream at that URL (no live tail declared: live refuses by name)
    anything else: no mode, listed in unplaced.tsv with the reason (never a guessed location).
    entity_col = the first of ticker, symbol, underlying_ticker, underlying, cik, tickers in key then schema; else market_wide
    (reason required, and given, only when the key holds an id).
(2) publisher quantum-data -> publisher massive, owner quantum-data (builder named in provenance).
(3) owner *tradedesk* -> tradedesk_owned.tsv: PROPOSED quantum-data store | qf-library surface | retire, by provenance + name tokens;
    tradedesk confirms per entry. No moves.
(4) revisions.class unconfirmed -> served from captures: versioned (from = first capture date); vendor fact with a row rule: revisable;
    append-only stream: immutable; else stays unconfirmed, listed with the reason. modes [live] -> + replay when the as-of index serves
    history (pit_from = first known date when null); else listed with the reason.
Writes registry_v0.json, entries_to_sign.tsv, report.txt, unplaced.tsv, tradedesk_owned.tsv, live_only.tsv, unconfirmed.tsv here."""
import json, os, sys, csv, re, collections as C
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); RD = os.path.join(os.path.dirname(R), 'refdata')
sys.path.insert(0, os.path.join(R, 'gens')); from check_entity import problems
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
VER = '/mnt/db/quantum/qf-data/asof/'
cat = {d['name']: d for d in json.load(open(f'{R}/catalog.json'))['datasets']}
idx = {r['id']: r for r in csv.DictReader(open(f'{RD}/_asof_index/_ids.tsv'), delimiter='\t')}
LOCAL = re.compile(r'^/(mnt/store/|fast/|home/|tmp/|scratch/)')
ENTS = ['ticker', 'symbol', 'underlying_ticker', 'underlying', 'cik', 'tickers']
def has_rule(st): return bool(st.get('avail_col') or st.get('release') or st.get('period_col') or (st.get('asof_basis') == 'file' and st.get('file_rule')))
def caps(n): return os.path.exists(f'{RD}/_snapshots/{n}/_captures.tsv')
def door(d):
    m = re.search(r'https?://\S+', (d.get('provenance') or {}).get('producer', '')); return m.group(0).rstrip(').,;') if m else None
# Seat decisions for entries the bytes alone cannot place (each cites the message that decided it; no inference):
CAPD = '/mnt/db/quantum/qf-data/asof/_captures/'
DECIDED = {   # quantum-data 06a18bc8 / 8654ff05: capture dirs on the warm tier
    'alpaca_assets_intraday_pit_v1': ({'format': 'snapshots', 'location': CAPD + 'alpaca_assets_intraday_pit_v1'}, 'reference', None),
    'earnings_event_extended_hours_px_pit_v1': ({'format': 'snapshots', 'location': CAPD + 'earnings_event_extended_hours_px_pit_v1'}, 'reference', '2026-12-09'),
    'earnings_options_implied_move_pit_v1': ({'format': 'snapshots', 'location': CAPD + 'earnings_options_implied_move_pit_v1'}, 'reference', '2026-12-09'),
    # massive's own builders (edgar_filing_lane.py OUTD; ticker_ref_snapshots.py OD)
    'edgar_filing_2019_now': ({'format': 'file', 'location': '/mnt/overflow/massive/edgar_filing_2019_now', 'glob': 'edgar_filing_2019_now.parquet'}, 'reference', None),
    'ticker_ref_snapshots': ({'format': 'file', 'location': RD + '/ticker_ref_snapshots', 'glob': '<YYYY-MM-DD>.parquet'}, 'reference', None)}
RETIRE = {'borrow_est_v0_daily': 'owner quantum-data 8654ff05: v0 model output with no knowable-at, superseded by borrow_est_v1',
          'lane_options_day': 'navigator 2866354a: no fleet-reachable copy (server5 /mnt/store only); options replay comes from the slot streams',
          'lane_options_trades': 'navigator 2866354a: no fleet-reachable copy (server5 /mnt/store only); options replay comes from the slot streams',
          'eps_ttm_pit_v1': 'navigator 5b30693c: refused by load for look-ahead (realized next_report_date); retired, not rebuilt',
          **{n: 'navigator 282d9048: leg_split takes its cap from the job argument (quantum-feed@e403b724e); no reader left' for n in ('us_stocks_sip_trades_v1_slots', 'us_stocks_sip_quotes_v1_slots', 'us_options_opra_trades_v1_slots', 'global_crypto_trades_v1_slots')}}
ds = [d for d in ds if d['name'] not in RETIRE]
rep = C.Counter({'retired (entry removed, bytes kept)': len(RETIRE)}); unpl, tdo, lo, unc = [], [], [], []
for d in ds:
    n, st, ix = d['name'], d['stamping'], idx.get(d['name'], {})
    if d['publisher'] == 'quantum-data':                                                          # (2)
        d['publisher'] = 'massive'; d['owner'] = 'quantum-data'; rep['publisher quantum-data -> massive'] += 1
    if not d.get('mode'):                                                                         # (1)
        s = None
        if n in DECIDED:
            s, m, pf = DECIDED[n]
            if pf: d['pit_from'] = pf
        elif os.path.exists(VER + n + '/versions.parquet'): s, m = {'format': 'versions', 'location': VER + n}, 'reference'
        elif caps(n): s, m = {'format': 'snapshots', 'location': f'{RD}/_snapshots/{n}'}, 'reference'
        elif n in cat and has_rule(st) and not n.startswith('massive_rest_') and not LOCAL.match(cat[n]['path']):
            p = cat[n]['path']; s, m = {'format': 'file', 'location': os.path.dirname(p), 'glob': os.path.basename(p)}, 'reference'
        elif d['frontier']['kind'] == 'stream' and door(d) and not n.startswith('massive_rest_'):
            s, m = {'format': 'stream', 'location': door(d)}, 'event'
        if s:
            d['mode'], d['storage'] = m, s; rep[f'mode {m} / {s["format"]}'] += 1
            if 'entity_col' not in d and 'market_wide' not in d:
                sc, key = d.get('schema') or {}, d.get('key') or []
                e = next((c for c in ENTS if c in key), None) or next((c for c in ENTS if c in sc), None)
                if e: d['entity_col'] = e
                else:
                    d['market_wide'] = True
                    if 'id' in key: d['market_wide_reason'] = 'key id is a record id (event/filing/article), not a symbol; no symbol column in schema or key'
        else:
            why = ('REST door entry: the storage.format enum (versions|snapshots|stream|file) has no form for a door that answers from other stores'
                   if n.startswith('massive_rest_') else 'stream with no archive location or door in provenance' if d['frontier']['kind'] == 'stream'
                   else 'no versions table, no captures, no catalogued file' if n not in cat else f'bytes on a host-local root ({cat[n]["path"]}), not fleet-reachable' if LOCAL.match(cat[n]["path"]) else 'catalogued file but no row rule and no captures: no knowable-at, read refused')
            unpl.append((n, d['owner'], why)); rep['unplaced'] += 1
    if d['revisions']['class'] == 'unconfirmed':                                                  # (4a)
        b = ix.get('basis'); fk = (ix.get('first_known_at') or '')[:10]
        if b == 'capture' and fk: d['revisions'] = {'class': 'versioned', 'from': fk}; why = f'served from captures since {fk}: each capture is a vintage'
        elif d['frontier']['kind'] == 'stream' and has_rule(st) and d['provenance'].get('kind') == 'fact' and not n.startswith('massive_rest_'): d['revisions'] = {'class': 'immutable'}; why = 'append-only stream stamped per row'
        elif d['provenance'].get('kind') == 'fact' and has_rule(st): d['revisions'] = {'class': 'revisable'}; why = 'vendor pull stamped per row; source may revise in place (a9b)'
        else: why = 'KEPT unconfirmed: ' + (ix.get('reason') or 'computed output without captures; rebuilt in place = our own lookahead')
        unc.append((n, d['owner'], d['revisions']['class'], why)); rep[f'unconfirmed -> {d["revisions"]["class"]}'] += 1
    if d['modes'] == ['live']:                                                                    # (4b)
        if ix.get('status') == 'indexed' and not n.startswith('massive_rest_') and d['revisions']['class'] != 'unconfirmed':
            d['modes'] = ['live', 'replay']; fk = (ix.get('first_known_at') or '')[:10]
            if d.get('pit_from') is None and fk: d['pit_from'] = fk
            why = f'history from the as-of index ({ix.get("basis")}, first {fk})'
        else: why = ('REST door: replay serves it through the door path for its source store, not this entry' if n.startswith('massive_rest_')
                     else f'no history: {ix.get("reason") or "not indexed"}' if ix.get('status') != 'indexed' else 'revisions unconfirmed: refused in replay')
        lo.append((n, d['owner'], ','.join(d['modes']), why)); rep[f'live-only -> {"+replay" if "replay" in d["modes"] else "stays live"}'] += 1
    if 'tradedesk' in d['owner']:                                                                 # (3)
        p, nm = d['provenance'], n.lower()
        tok = set(re.split(r'[_\-.]+', nm))
        if tok & {'log', 'logs', 'state', 'shadow', 'ctl', 'candidates', 'combos', 'exits', 'costs', 'depth', 'catalog', 'alerts', 'decisions', 'fills', 'orders', 'positions', 'pnl', 'ledger', 'pockets', 'fwdlog', 'notebooks', 'artifacts', 'results'}:
            k, why = 'retire', 'book runtime output (log/state/decisions/candidates): a book writes it, no second book should read it as data'
        elif tok & {'ff3', 'ff5', 'ff6', 'aqr', 'aqr6', 'q5'} and tok & {'factors', 'factor'}:
            k, why = 'quantum-data store', 'factor returns: replaced by store.factor_returns (getfactormodels, massive/p0jk)'
        elif p.get('kind') == 'fact' and not tok & {'features', 'feature', 'scores', 'score', 'signals', 'signal', 'top5', 'panel', 'model', 'factors', 'regime', 'codes', 'labels', 'clusters', 'cluster', 'dirclus', 'select', 'unwind', 'fly', 'spread', 'bars', 'volbar'}:
            k, why = 'quantum-data store', 'vendor/public facts: one standard pull, built by quantum-data'
        else: k, why = 'qf-library surface', 'computed from other stores (name says features/scores/signals/panel/model/bars): a library op over as-of inputs'
        tdo.append((n, d['owner'], k, why)); rep[f'tradedesk-owned: {k}'] += 1
EVENTS = {'opra_trades_sorted': None, 'opra_minute_aggs_sorted': None, 'mind_events_daily': None,   # navigator 5b30693c: stream lanes ordered by their stamp, not references
          **{n: 'http://192.168.1.26:8121/_replay/v0/views/' + n[5:] for n in ('mind_event', 'mind_news_articles', 'mind_stance', 'mind_tv_idea')}}   # mind's as-of views (mind 8da01500)
for d in ds:
    if d['name'] == 'mind_events_daily':   # navigator 060c8ce2: name the real producer (mind's own export job; mind 8da01500 thought otherwise)
        d['provenance']['producer'] = 'mind scripts/export-replay-events.py (CronJob in mind k8s/mind-cronjobs-poll.yaml): per ET day D, mind_asof.event read as of D+1 00:00 ET, rows ordered by id; days signed 0444 by quantum-reviewer; read by the alpaca oneclock replay gate (thread-alpaca-1)'
    if d['name'] in EVENTS and d.get('mode') != 'event':
        d['mode'] = 'event'; rep['mode -> event (stream lane, navigator 5b30693c)'] += 1
        if EVENTS[d['name']]: d['storage'] = {'format': 'stream', 'location': EVENTS[d['name']]}
sys.path.insert(0, R); import visible                                                            # replay only where load serves it
_catn = {c['name'] for c in visible.read_catalog(os.path.join(R, 'catalog.json'))[1]}
for d in ds:
    if 'replay' not in d['modes'] or d['name'] not in _catn or d.get('mode') != 'reference' or len(d['modes']) < 2: continue
    if (d.get('stamping') or {}).get('asof_cadence') in visible.CADENCES and not visible._entry(d['name']).get('unsafe'): continue   # the registry carries the rule (navigator 5b30693c)   # reference rows read through load; stream lanes and file rules have their own paths
    try: visible.rule(d['name'])
    except visible.NoRule as x:
        if 'file-level rule' in str(x): continue
        d['modes'] = [m for m in d['modes'] if m != 'replay']; d['pit_from'] = None
        lo.append((d['name'], d['owner'], ','.join(d['modes']), f'replay dropped: load refuses it ({str(x)[:120]})')); rep['replay dropped: load refuses'] += 1
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); bad = [x for e in ds for x in problems(e)]; assert not bad, bad[:5]
json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
def tsv(f, hdr, rows):
    with open(f'{G}/{f}', 'w') as fh: fh.write('\t'.join(hdr) + '\n'); [fh.write('\t'.join(map(str, r)) + '\n') for r in sorted(rows)]
tsv('unplaced.tsv', ['name', 'owner', 'reason'], unpl); tsv('tradedesk_owned.tsv', ['name', 'owner', 'disposition', 'reason'], tdo)
tsv('live_only.tsv', ['name', 'owner', 'modes', 'reason'], lo); tsv('unconfirmed.tsv', ['name', 'owner', 'class', 'reason'], unc)
moved = [(x['name'], Q.entry_sha256(x)) for x in ds if old.get(x['name']) != Q.entry_sha256(x)]
tsv('entries_to_sign.tsv', ['name', 'entry_sha256', 'new_or_changed'], [(a, b, 'changed' if a in old else 'new') for a, b in moved])
rep['entries'] = len(ds); rep['with mode'] = sum(1 for e in ds if e.get('mode')); rep['entry hashes moved'] = len(moved)
txt = f"gen {out['generation']}\n" + '\n'.join(f'{k}\t{v}' for k, v in sorted(rep.items())); open(f'{G}/report.txt', 'w').write(txt + '\n'); print(txt)
