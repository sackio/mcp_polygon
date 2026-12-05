#!/usr/bin/env python3
"""asof: resolve a registered refdata collection to the snapshot a replay may read at a sim time (no look-ahead).
Writer: snapshot_inplace.py (single writer; quantum-data/alpaca/massive settlement 2026-11-15). Store: refdata/_snapshots/<name>/,
every capture listed in _captures.tsv (capture_at UTC = source file mtime, file, sha256).
STRICT RULE: newest capture with capture_at <= sim timestamp. A bare date D means D 00:00 America/New_York (state at D's open:
nothing written during D). No capture old enough -> None (the caller must flag the read, not fall back to the live file).
  python3 asof.py <collection> <YYYY-MM-DD | ISO timestamp>      prints JSON
  from asof import resolve; resolve('dod_contract_announcements_v2', '2026-11-16T09:30:00-05:00')
B2 (12-05, massive/p0dn): an id that is not snapshotted resolves through the on-disk index (resolve_index below; asof_index.py
builds it, asof_index/SCHEMA.md is the contract): file_rule dated files, git commits, row-rule files (filtered), or refused + reason."""
import os, sys, json, datetime as dt
from zoneinfo import ZoneInfo
S = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/'; ET = ZoneInfo('America/New_York')
def _ts(t):
    if isinstance(t, dt.datetime): x = t
    elif len(str(t)) == 10: x = dt.datetime.fromisoformat(str(t)).replace(tzinfo=ET)
    else: x = dt.datetime.fromisoformat(str(t).replace('Z', '+00:00'))
    if x.tzinfo is None: raise ValueError('timestamp needs a timezone (or pass a bare YYYY-MM-DD)')
    return x.astimezone(dt.timezone.utc)
def _last(cap):
    L = [l.rstrip('\n').split('\t') for l in open(cap) if l[:2] == '20']
    return (L[-1][1], L[-1][2]) if L else None
def resolve(name, at, root=S):
    t = _ts(at); cap = os.path.join(root, name, '_captures.tsv')
    if not os.path.exists(cap): return resolve_index(name, at)   # B2 (p0dn): every other registry id through the as-of index
    rt = os.path.join(root, name, '_retired')   # 11-25 (quantum-data): captures stopped; past this instant no capture is current
    if os.path.exists(rt):
        r = dt.datetime.fromisoformat(open(rt).read().split()[0])
        if t > r: return {'collection': name, 'as_of': t.isoformat(), 'path': None, 'reason': f'captures retired {r.isoformat()}: ' + open(rt).read().split(None, 1)[1].strip()}
    best = None; first = None
    for l in open(cap):
        f = l.rstrip('\n').split('\t')
        if f[0] == 'capture_at' or len(f) < 3: continue
        c = dt.datetime.fromisoformat(f[0]); first = first or c
        if c <= t and (best is None or c >= best[0]): best = (c, f[1], f[2])
    al = os.path.join(root, name, '_append_log')
    if os.path.exists(al) and best is not None and best[0] < t and (best[1], best[2]) == _last(cap):
        col = open(al).read().split()[1]
        return {'collection': name, 'as_of': t.isoformat(), 'path': None, 'reason': f'append-only log, no longer copied: read the live file and keep rows with {col} <= as_of', 'row_filter': col}
    if best is not None and os.path.exists(al) and not os.path.exists(os.path.join(root, name, best[1])):
        # append log whose superseded captures were deleted (Ben 11-24, quantum-data/a6u): every old capture was a byte-prefix of the
        # newest, recorded in _prefixes.tsv; read the first prefix_bytes of the newest capture (exact), else filter rows on the column
        col = open(al).read().split()[1]; nb = None; newest = _last(cap)[0]
        pf = os.path.join(root, name, '_prefixes.tsv')
        if os.path.exists(pf):
            for l in open(pf):
                f = l.rstrip('\n').split('\t')
                if len(f) >= 4 and f[0] == best[0].isoformat() and f[1] == best[1] and f[3]: nb = int(f[3])
        return {'collection': name, 'as_of': t.isoformat(), 'path': os.path.join(root, name, newest), 'capture_at': best[0].isoformat(),
                'sha256': best[2], 'prefix_bytes': nb, 'row_filter': col,
                'reason': 'superseded capture deleted: read the first prefix_bytes of path' if nb else f'superseded capture deleted, prefix length unknown: read path and keep rows with {col} <= capture_at'}
    if best is None: return {'collection': name, 'as_of': t.isoformat(), 'path': None, 'reason': f'no capture at or before as_of (first capture {first.isoformat() if first else None})'}
    return {'collection': name, 'as_of': t.isoformat(), 'path': os.path.join(root, name, best[1]), 'capture_at': best[0].isoformat(), 'sha256': best[2]}
if __name__ == '__main__':
    print(json.dumps(resolve(sys.argv[1], sys.argv[2]), indent=1))


# ---- B2 (engine-scaling.md; massive/p0dn): every registry id, through the on-disk index data/refdata/_asof_index/ ----
# Contract: asof_index/SCHEMA.md in data/registry. qf-engine reads the same files; resolve_index() is the parity oracle.
IX = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_asof_index/'


def resolve_index(name, at, root=None):
    """B2: the LAST index row with known_at <= t (ties: later row). Never the live file unfiltered: a row_rule or append_live
    answer carries row_col and the reader must filter rows by the registry row rule. Refused ids return path None + reason."""
    root = root or IX; t = _ts(at); ts = t.strftime('%Y-%m-%dT%H:%M:%S.%fZ'); f = os.path.join(root, name + '.tsv')
    base = {'collection': name, 'as_of': t.isoformat()}
    if not os.path.exists(f):
        why = 'not in the as-of index'
        ids = os.path.join(root, '_ids.tsv')
        if os.path.exists(ids):
            for l in open(ids):
                x = l.rstrip('\n').split('\t')
                if x[0] == name: why = 'refused: ' + x[6]; break
        return {**base, 'path': None, 'reason': why}
    rows = [l.rstrip('\n').split('\t') for l in open(f)]; h = rows[0]; best = None
    for r in rows[1:]:
        if r[0] <= ts: best = r      # RFC3339 UTC, fixed width (27 chars, Z): string order == time order
        else: break
    if best is None: return {**base, 'path': None, 'reason': f'before first known_at {rows[1][0] if len(rows) > 1 else None}'}
    d = dict(zip(h, best))
    if d['basis'] == 'retired': return {**base, 'path': None, 'reason': d['note'], 'basis': 'retired'}
    out = {**base, 'path': d['path'], 'known_at': d['known_at'], 'basis': d['basis']}
    if d['sha256']: out['sha256'] = d['sha256']
    if d['row_col']: out['row_filter'] = d['row_col']
    if d['prefix_bytes']: out['prefix_bytes'] = int(d['prefix_bytes'])
    if d['note']: out['reason'] = d['note']
    return out
