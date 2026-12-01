#!/usr/bin/env python3
"""pa8 bundle edits on the STAGING copies (scratchpad/pa8/registry), never the live files."""
import json, os, sys
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'registry')
B = os.path.join(os.path.dirname(R), '..', 'bundle')
XNYS = {'calendar': 'XNYS', 'bdays': 1, 'at': '14:55:59'}
SCHED = 'Mon-Fri 14:55:59 America/New_York (session D visible at the next NYSE session; holidays and unscheduled closures skipped)'
a = json.load(open(os.path.join(R, 'asof_v0.json'))); d = a['datasets']
m = json.load(open(os.path.join(R, 'meta.json'))); md = m.get('datasets', m)
# (1) stock_day_aggs: next NYSE session 14:55:59 ET (quantum-navigator 11-29 bf3515f4, overrides dbc274e9; schema quantum-feed 53e383442)
u = d['stock_day_aggs_unadj']
u['stamping']['release'] = dict(XNYS)
u['frontier'] = {'kind': 'schedule', 'schedule': SCHED}
u['_note'] = ('Release next NYSE session after D at 14:55:59 ET (quantum-navigator 11-29 bf3515f4, quantum-data restamp qd-sda-dry2; '
              'overrides quantum-reviewer dbc274e9 D+2 03:45). ' + u['_note'].split(' Release D+2')[0])
md['stock_day_aggs_adj']['release'] = dict(XNYS)
# p67 (quantum-reviewer nit f9e54e5): adj gets a frontier schedule string; adj has no other overlay keys, so only frontier is set
d.setdefault('stock_day_aggs_adj', {})['frontier'] = {'kind': 'schedule', 'schedule': SCHED + '; file rebuilt by CronJob massive-build-stock-day-aggs-adj 01:45 Tue-Sat'}
# (2) etf_total_return_daily_v1: same release; knowable_at column carries the same instant per row (fd33c18, backfilled)
md['etf_total_return_daily_v1']['release'] = dict(XNYS)
# (4) pit_volume_v1 note: manifest sha after quantum-data's null-ticker retraction (measured 11-29 12:27Z, 228 files sha256sum -c OK)
n = d['pit_volume_v1']['_note']
d['pit_volume_v1']['_note'] = n.replace('8769b7e1b94a42a6cbadfbd55c50dd8219bb4a56eed9381e56a6e1666df2c221', '612d1f72a5529747603bba2016995709bacb8dd889cd70c1163d64fae2aebb8d') + ' Updated 11-29 12:27Z after the null-ticker retraction (quantum-data e11198b7).'
# (5) massive/pa1 drafts
for f in ('earnings_event_bars_events.overlay.json', 'fomc_calendar_v3_pit.overlay.json'):
    o = json.load(open(os.path.join(B, f)))
    st = o.pop('_meta_stamping_to_set_at_stage', {})
    for k, v in o.items():
        assert k not in d, k; d[k] = v
    for k, v in st.items(): md[k].update(v)
for p, o in ((os.path.join(R, 'asof_v0.json'), a), (os.path.join(R, 'meta.json'), m)):
    json.dump(o, open(p + '.tmp', 'w'), indent=1, ensure_ascii=False); os.replace(p + '.tmp', p)
print('applied')
