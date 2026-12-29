#!/usr/bin/env python3
"""stage-finbertfs: news_finbert_v1 on mind's first-seen export (quantum-data/p38e, c66de461). Publish in quantum-navigator's gap together with quantum-data's
store build, on its DM; FROM = the install date it sends. switch.py in this folder is the external.json half. BASE = registry it goes on. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G)); N = 'news_finbert_v1'
PROD = ("mind FinBERT scorer (ProsusAI/finbert@0bc2ac10, mind@3d86ad60) over the title+teaser of the first revision of each article mind saw -> "
        "/mnt/nas/data/code/mind/data/exports/news_finbert_firstseen/date=*.parquet, which holds the scored title and teaser. available_at = scored_at for live rows "
        "(avail_basis scored_at_live) and mind's first_seen_at for backfilled ones (first_seen_at_backfill); rows held only from our captures keep the capture time "
        "(first_capture_at). A ticker mind first saw on an article after its first version (avail_basis ticker_first_capture_at or ticker_first_seen_at; 1,277 rows of "
        "the export on 2026-12-28) carries the first version's text and score and is available when that ticker was first seen. cutoff = the revision 0bc2ac10 commit date on Hugging Face (measured). Visibility (quantum-feed 565ac7554): a row scored within 2 h "
        "(computed_backfill_s 7200) of its known time is visible at scored_at; a later row was backfilled and is visible at known time + 240 s (computed_delay_s 240), "
        "avail_basis backfill_assumed_compute_delay_240s. So backfilled history is served at first seen + 240 s, without the wait for the 15-minute export and the 10-minute "
        "store build that live rows have. Delay from first seen to scored, measured by mind 2026-12-28 20:02 ET on 569 live rows since 12-25: "
        "p50 7.3 s, p99 118.9 s; the slowest took 185.7 s.")
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = live.get('aliases') or {}
old = {d['name']: Q.entry_sha256(d) for d in ds}
e = next(d for d in ds if d['name'] == N); assert 'title' not in e['schema'] and e['stamping']['computed_delay_s'] == 1800
e['schema'].update(title='string', teaser='string'); e['stamping']['computed_delay_s'] = 240
assert '.parquet.done' in e['frontier']['schedule']; e['frontier']['schedule'] = 'mind server3 cron every 15 min (live)'   # the first-seen folder writes no .done file
e['provenance']['producer'] = PROD; e['revisions']['from'] = os.environ.get('FROM', '2026-12-28')
rows = [(d['name'], Q.entry_sha256(d), 'changed') for d in ds if Q.entry_sha256(d) != old[d['name']]]; assert {r[0] for r in rows} == {N}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/entries_to_sign.tsv', 'w').write('name\tentry_sha256\tnew_or_changed\n' + ''.join('\t'.join(r) + '\n' for r in rows))
print(*rows, sep='\n'); print('gen', live['generation'][:12], '->', out['generation'])
