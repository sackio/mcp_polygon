#!/usr/bin/env python3
"""indicator_wire_sample: which (indicator_key, bar_spec_id) pairs are published on each indicator subject consumers subscribe to.
thread-quantum-engine-2 11-25 (quantum-engine/p0lc step 11): consumer files declare subscribe rows {"indicator","input"}; the engine
census (subscriptions.tsv) holds subjects only (mostly wildcard key market.<asset>.indicator.*.<ticker>), never bar_spec_id, which is
only in the msgpack payload. This subscribes to the census's distinct indicator subjects for --seconds and writes every pair seen per
(asset, ticker). Rewrites --out every 5 min so a killed run keeps what it saw.
Usage: indicator_wire_sample.py --census subscriptions.tsv --out pairs.tsv --seconds 3600 [--nats nats://10.152.183.166:4222]"""
import argparse, asyncio, csv, collections as C, os, time
import msgpack, nats

ap = argparse.ArgumentParser()
ap.add_argument('--census', required=True); ap.add_argument('--out', required=True)
ap.add_argument('--seconds', type=float, default=3600); ap.add_argument('--nats', default='nats://10.152.183.166:4222')
a = ap.parse_args()
subj = sorted({r['subject'] for r in csv.DictReader(open(a.census), delimiter='\t') if r.get('surface') == 'indicator' and r.get('subject')})
seen = C.Counter()

def dump():
    with open(a.out + '.part', 'w') as f:
        f.write('asset\tticker\tindicator_key\tbar_spec_id\tn\n')
        f.writelines(f'{k[0]}\t{k[1]}\t{k[2]}\t{k[3]}\t{n}\n' for k, n in sorted(seen.items()))
    os.replace(a.out + '.part', a.out)

async def main():
    nc = await nats.connect(a.nats, connect_timeout=10, max_reconnect_attempts=-1, pending_size=256 * 1024 * 1024)
    async def cb(m):
        p = m.subject.split('.')
        try: d = msgpack.unpackb(m.data, raw=False)
        except Exception: return
        if isinstance(d, dict) and d.get('indicator_key') and d.get('bar_spec_id'):
            seen[(p[1], '.'.join(p[4:]), d['indicator_key'], d['bar_spec_id'])] += 1
    for s in subj: await nc.subscribe(s, cb=cb, pending_msgs_limit=2_000_000, pending_bytes_limit=512 * 1024 * 1024)
    print(f'subscribed {len(subj)} subjects', flush=True)
    t0 = time.time()
    while time.time() - t0 < a.seconds:
        await asyncio.sleep(min(300, a.seconds - (time.time() - t0))); dump()
        print(time.strftime('%H:%M:%S'), 'pairs', len(seen), 'msgs', sum(seen.values()), flush=True)
    await nc.drain()

asyncio.run(main()); dump()
