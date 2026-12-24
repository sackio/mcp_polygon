#!/usr/bin/env python3
"""stage-from3: history readable at its own time in replay (quantum-navigator 965d05d6). stamp_trusted on fomc_calendar_v3_pit (also
computed -> fact, dates and rates are the Fed's and FRED's), vix3m_daily_cboe, vix9d_daily_cboe, cboe_vx_history_pre2013 and
treasury_yields_daily: their stamps are publication times, but the store hid every row until our first capture (2026-11). tsa_checkpoint_
daily: available_at skips federal holidays (quantum-reviewer 1ba01e6), then revisions.from. No schema change. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); by = {d['name']: d for d in ds}
for n in ('fomc_calendar_v3_pit', 'vix3m_daily_cboe', 'vix9d_daily_cboe', 'cboe_vx_history_pre2013', 'treasury_yields_daily'):
    assert 'stamp_trusted' not in by[n]['stamping'], n; by[n]['stamping']['stamp_trusted'] = True
# quantum-reviewer 21e5be3a: the rate before the meeting and the tape-detected statement time are outcomes too
fa = by['fomc_calendar_v3_pit']['stamping']['field_avail']; (k, v), = fa.items(); assert k.startswith('^(target_upper_after|') and v == 'outcome_known_at'
by['fomc_calendar_v3_pit']['stamping']['field_avail'] = {k.replace('^(', '^(target_upper_before|target_lower_before|statement_time_et|'): v}
f = by['fomc_calendar_v3_pit']['provenance']; assert f['kind'] == 'computed'; f['kind'] = 'fact'
f['producer'] += (". RESTAMPED 2026-12-23 (gens/stage-from3): schedule_known_at = Dec 1 of the year before, later than the Fed's own press release "
    "of that year's dates for every year 2003-2027; a date the Fed moved after that is known from its notice (2006-10-25, 2009-08-12, 2009-09-23, "
    "2009-12-16, 2011-09-21, 2012-08-01, 2012-09-13, 2012-12-12), 2009-03-18 from its statement; unscheduled meetings and 2003-09-15 from the end of the "
    "next day. TRAPS: the 2020-03-18 meeting, scheduled and then replaced by 2020-03-15, has no row; 2027-10-27 is a strategy meeting with no policy decision (Fed 2026-11-12)")
t = by['tsa_checkpoint_daily']; assert 'from' not in t['revisions']; t['revisions']['from'] = '2026-12-13'
t['provenance']['producer'] = t['provenance']['producer'].replace('next weekday 12:00 ET after travel date', 'next day 12:00 ET that is neither a weekend nor a US federal holiday')
assert 'federal holiday' in t['provenance']['producer']
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
