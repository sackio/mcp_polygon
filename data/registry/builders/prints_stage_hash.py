#!/usr/bin/env python3
"""prints_stage_hash: tree hashes of quantum-data's per-day prints stage, read from PVC s7bulk-qf-data-stage-ro (ns massive),
mounted at STAGE (default /mnt/s7bulk/quantum/qf-data/stage). Replaces reads of /mnt/db/quantum/qf-data/{prints-stage-perday,
trades-lastmodified.tsv} (quantum-data 114c5e12, 11-27: stage moved off /mnt/db). Hash = sha256 over (day dir name + part.parquet
bytes) for every day=* in name order, per lane, plus sha256 of trades-lastmodified.tsv. Prints quantum-data's move-verify.txt
beside ours so the two can be compared. plan:P18"""
import hashlib, os, sys
S = os.environ.get('STAGE', '/mnt/s7bulk/quantum/qf-data/stage')
for lane in ('open-prints-v1', 'close-prints-v1'):
    root = os.path.join(S, 'prints-stage-perday', lane); h = hashlib.sha256(); n = b = 0
    for d in sorted(x for x in os.listdir(root) if x.startswith('day=')):
        h.update(d.encode())
        with open(os.path.join(root, d, 'part.parquet'), 'rb') as f:
            for c in iter(lambda: f.read(1 << 20), b''): h.update(c); b += len(c)
        n += 1
    print(lane, 'days', n, 'bytes', b, 'sha256', h.hexdigest(), flush=True)
t = os.path.join(S, 'trades-lastmodified.tsv')
print('trades-lastmodified.tsv sha256', hashlib.sha256(open(t, 'rb').read()).hexdigest(), 'lines', sum(1 for _ in open(t)))
v = os.path.join(S, 'move-verify.txt')
print('--- move-verify.txt'); print(open(v).read() if os.path.exists(v) else '(absent)')
