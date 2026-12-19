#!/usr/bin/env python3
"""Per-row gate for stamping.row_fields (quantum-navigator 12-19 f4b85c33 + ea8b302f, plan:P20). A row_fields column is
served with its row, before the capture that first held it, ONLY while every stored value equals its recompute from the
rows visible at that row's own visible instant. One receipt per file content: receipts_row_fields/<name>/<sha256>.json.
load.py (as-of reads) and build_versions (store) refuse BY NAME when the receipt for the bytes they read is absent or failing;
neither falls back to nulling or to the old floor.
  row_fields_gate.py [NAME ...] [--file PATH]   default: every dataset in RECOMPUTE, its live catalog path + every capture.
Exit 1 if any checked file fails."""
import argparse, hashlib, json, os, sys, time
import numpy as np, pandas as pd
R = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) if os.path.basename(os.path.dirname(os.path.abspath(__file__))) == 'tools' else os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, R)
OUT = os.path.join(R, 'receipts_row_fields')

# The recompute each gated dataset's producer declares. insider_replay_scores: tradedesk replay_scores.py (thread-tradedesk-14
# f2028982b7) = book.py scores_asof: quantiles of LIQUID rows, signal non-null, avail_date in (D-63d, D], np.quantile linear.
# {sig}_lo/_hi = q10/q90 on fold rows only (live_vintage rows carry nightly's own stored cutoffs, not row_fields).
RECOMPUTE = {'insider_replay_scores': {
    'date_col': 'avail_date', 'lookback_days': 63, 'universe': 'liquid', 'fold_only_col': 'live_vintage',
    'fields': [(s, f'{s}_lo', 0.10, True) for s in ('score', 'pxscore', 'rule', 'h5score', 'clsscore')]
            + [(s, f'{s}_hi', 0.90, True) for s in ('score', 'pxscore', 'rule', 'h5score', 'clsscore')]
            + [('clsscore', 'clsscore_q05', 0.05, False), ('clsscore', 'clsscore_q95', 0.95, False),
               ('clsscore', 'clsscore_q20', 0.20, False), ('clsscore', 'clsscore_q80', 0.80, False)]}}


def sha256(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''): h.update(b)
    return h.hexdigest()


def sha_cached(p):
    """sha256 by (realpath, mtime_ns, size) from receipts_row_fields/_sha_index.json: captures are immutable and the live file
    changes once a night, so the loop does not re-read ~20 x 18 MB from the NAS every 10 minutes (storage-io)."""
    ix_p = os.path.join(OUT, '_sha_index.json'); st = os.stat(p); k = os.path.realpath(p)
    try: ix = json.load(open(ix_p))
    except (OSError, ValueError): ix = {}
    if ix.get(k, [None])[:2] == [st.st_mtime_ns, st.st_size]: return ix[k][2]
    sha = sha256(p); ix[k] = [st.st_mtime_ns, st.st_size, sha]
    try:   # best effort: a reader pod mounts the registry read-only
        os.makedirs(OUT, exist_ok=True); tmp = ix_p + f'.tmp{os.getpid()}'; json.dump(ix, open(tmp, 'w'), indent=0); os.replace(tmp, ix_p)
    except OSError: pass
    return sha


def receipt_path(name, sha):
    return os.path.join(OUT, name, f'{sha}.json')


def row_fields(name):
    """The gated columns, from the RECOMPUTE spec (the gen's stamping.row_fields must name the same set: checked at publish)."""
    return sorted({c for _, c, _, _ in RECOMPUTE[name]['fields']})


def check(name, path):
    import visible
    spec = RECOMPUTE[name]; r = visible.rule(name)
    if r.get('asof_cadence') != 'minute':
        raise SystemExit(f'{name}: row_fields gate knows minute cadence only, rule has {r.get("asof_cadence")!r}')
    d = pd.read_parquet(path)
    cols = row_fields(name)
    absent = [c for c in cols if c not in d.columns]
    if len(absent) == len(cols):   # a capture from before the fields existed: nothing to gate
        return {'pass': True, 'rows': len(d), 'cells': 0, 'note': 'no row_fields columns in this file'}
    cols = [c for c in cols if c not in absent]   # a capture with some fields: check what it carries, fail on what it lacks
    va = visible.visible_at(name, d)
    d['_V'] = (va.dt.floor('min') + pd.Timedelta(minutes=1)).astype('int64')   # minute cadence: visible at the minute's close
    d['_D'] = pd.to_datetime(d[spec['date_col']]).dt.tz_localize(None).dt.normalize().values.astype('datetime64[D]')
    d = d.sort_values('_D', kind='stable').reset_index(drop=True)
    D = d['_D'].values; V = d['_V'].values; U = d[spec['universe']].fillna(False).astype(bool).values
    fold = ~d[spec['fold_only_col']].fillna(False).astype(bool).values
    lb = np.timedelta64(spec['lookback_days'], 'D')
    sig = {s: d[s].astype(float).values for s in {s for s, _, _, _ in spec['fields']}}
    stored = {c: d[c].astype(float).values for c in cols}
    bad, cells = [], 0
    for (dd, vv), idx in d.groupby(['_D', '_V'], sort=False).indices.items():
        a, b = np.searchsorted(D, dd - lb, 'right'), np.searchsorted(D, dd, 'right')
        w = slice(a, b); vis = U[w] & (V[w] <= vv)
        for s, c, q, fold_only in spec['fields']:
            if c not in stored: continue
            rows = idx[fold[idx]] if fold_only else idx
            if not len(rows): continue
            x = sig[s][w][vis & ~np.isnan(sig[s][w])]
            exp = np.quantile(x, q) if len(x) else np.nan
            st = stored[c][rows]; cells += len(rows)
            ok = (st == exp) | (np.isnan(st) & np.isnan(exp))
            if not ok.all():
                for i in rows[~ok][:3]:
                    bad.append(f"{c} ticker={d.at[i, 'ticker']} {spec['date_col']}={str(dd)} stored={stored[c][i]!r} recompute={exp!r}")
    nbad = len(bad)
    if absent: bad.insert(0, f'columns absent: {absent}')
    return {'pass': not bad, 'rows': len(d), 'cells': cells, 'columns_absent': absent, 'mismatched_examples': bad[:50], 'mismatch_count_examples_capped': nbad}


def gate(name, path):
    sha = sha_cached(path); rp = receipt_path(name, sha)
    if os.path.exists(rp): return json.load(open(rp))
    t0 = time.time(); res = check(name, path)
    res.update(name=name, file=os.path.abspath(path), sha256=sha, row_fields=row_fields(name), checked_at=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
               seconds=round(time.time() - t0, 1), rule='stored == np.quantile(recompute from rows visible at the row\'s own visible instant), exact')
    os.makedirs(os.path.dirname(rp), exist_ok=True)
    tmp = rp + '.tmp'; json.dump(res, open(tmp, 'w'), indent=1); os.replace(tmp, rp)
    return res


def require(name, path):
    """For readers: the receipt for these exact bytes must exist and pass, else raise naming the dataset and the reason."""
    import visible
    sha = sha_cached(path); rp = receipt_path(name, sha)
    if not os.path.exists(rp):
        raise visible.NoRule(f'{name}: row_fields gate has no receipt for {path} sha256 {sha[:12]} (run tools/row_fields_gate.py {name})')
    r = json.load(open(rp))
    if not r.get('pass'):
        raise visible.NoRule(f'{name}: row_fields gate FAILED for sha256 {sha[:12]}: {(r.get("mismatched_examples") or ["?"])[0]}')
    return r


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('names', nargs='*'); ap.add_argument('--file'); a = ap.parse_args()
    from load import path as cpath
    fail = 0
    for n in a.names or list(RECOMPUTE):
        files = [a.file] if a.file else [cpath(n)]
        if not a.file:
            sd = os.path.join(R, '..', 'refdata', '_snapshots', n, '_captures.tsv')
            if os.path.exists(sd):
                files += [os.path.join(os.path.dirname(sd), l.split('\t')[1]) for l in open(sd) if l.strip() and not l.startswith('#') and '\t' in l]
        for f in dict.fromkeys(files):
            if not os.path.exists(f): continue
            new = not os.path.exists(receipt_path(n, sha_cached(f)))
            r = gate(n, f)
            print(f"{n} {os.path.basename(f)} sha {r['sha256'][:12]} {'PASS' if r['pass'] else 'FAIL'} cells {r.get('cells')} {r.get('note') or ''} {(r.get('mismatched_examples') or [''])[0]}")
            fail += (not r['pass']) and (new or f == files[0])   # exit 1 for the live file, or a capture failing for the first time; a known FAIL receipt is a recorded fact, not a new alert
    sys.exit(1 if fail else 0)
