# PIT change log of the apis seat's live election-night-results API (no history of its own: one snapshot per call).
# Each poll appends only rows whose counts changed since the last stored version of that (state, level, county,
# precinct, contest, candidate); available_at = the API's fetchedAt. Started 2026-11-04 14:xx UTC, so election night
# itself (11-03 evening) is NOT in here. Cron */15 on server5 until certification. Usage: election_results_pit.py [contestMatch]
import sys, os, json, hashlib, urllib.request, pandas as pd
O = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/election_results_2026_pit_v1.parquet'
SEC = dict(l.strip().split('=', 1) for l in open('/mnt/nas/data/code/apis/jobs-api/.env.secret') if '=' in l and not l.startswith('#'))
K = ['state', 'level', 'county', 'precinct', 'contest', 'candidate']
CM = r'(?i)u\.?s\.? senat|governor|u\.?s\.? (house|rep)|congress'   # federal + governor: 999 rows / 30 states at 11-04, under maxItems
V = ['votes', 'pct', 'contestTotalVotes', 'precinctsReporting', 'precinctsTotal']
def main():
    body = {'maxItems': 5000, 'contestMatch': sys.argv[1] if sys.argv[1:] else CM}
    rq = urllib.request.Request('http://192.168.1.168:8091/election-night-results/run', json.dumps(body).encode(),
                                {'Content-Type': 'application/json', 'X-RapidAPI-Proxy-Secret': SEC['RAPIDAPI_PROXY_SECRET'].strip('"\'')})
    r = json.load(urllib.request.urlopen(rq, timeout=600))
    d = pd.DataFrame(r['items'])
    if d.empty: print('ELECTION empty'); return
    d = d[~d.get('preElectionTestData', False).fillna(False).astype(bool)]
    for c in d.columns:                                    # some states send lists (e.g. contestTotalVotes): keep as JSON text
        if d[c].map(lambda x: isinstance(x, (list, dict))).any():
            d[c] = d[c].map(lambda x: json.dumps(x) if isinstance(x, (list, dict)) else (None if x is None else str(x)))
    d['available_at'] = pd.to_datetime(d.fetchedAt, utc=True)
    d['key'] = [hashlib.sha1('\x1f'.join(map(str, x)).encode()).hexdigest()[:16] for x in d[K].itertuples(index=False)]
    d['ver'] = [hashlib.sha1('\x1f'.join(map(str, x)).encode()).hexdigest()[:16] for x in d[K + V].itertuples(index=False)]
    old = pd.read_parquet(O) if os.path.exists(O) else None
    if old is not None:
        last = old.sort_values('available_at').drop_duplicates('key', keep='last')
        d = d[~d.ver.isin(set(last.ver))]
    out = d if old is None else pd.concat([old, d], ignore_index=True)
    out.to_parquet(O + '.tmp', index=False); os.replace(O + '.tmp', O)
    print('ELECTION OK new', len(d), 'total', len(out), 'truncated', r.get('truncated'), 'states', sorted(d.state.unique()) if len(d) else [])
if __name__ == '__main__':
    main()
