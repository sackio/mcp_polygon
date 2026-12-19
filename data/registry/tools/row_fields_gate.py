#!/usr/bin/env python3
"""Per-row gate for stamping.row_fields (quantum-navigator 12-19 f4b85c33 + ea8b302f, plan:P20). A row_fields column is
served with its row, before the capture that first held it, ONLY while every stored value equals its recompute from the
rows visible at that row's own visible instant. One receipt per file content: receipts_row_fields/<name>/<sha256>.json.
load.py (as-of reads) and build_versions (store) refuse BY NAME when the receipt for the bytes they read is absent or failing;
neither falls back to nulling or to the old floor.
A file also fails when, against the previous capture, any key it held is dropped or has a revised recompute input (signal,
universe flag, fold flag, available_at): quantum-reviewer 54d2ae7, rule 3 (look-ahead through revised inputs).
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
    'key': ['ticker', 'avail_date'], 'avail_col': 'available_at',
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


def _inputs(name):
    spec = RECOMPUTE[name]
    return sorted({s for s, _, _, _ in spec['fields']} | {spec['universe'], spec['fold_only_col'], spec['avail_col']})


def captures(name):
    """[(capture_at, path, sha256)] in capture order, from refdata/_snapshots/<name>/_captures.tsv."""
    sd = os.path.join(R, '..', 'refdata', '_snapshots', name, '_captures.tsv')
    if not os.path.exists(sd): return []
    out = []
    for l in open(sd):
        f = l.rstrip('\n').split('\t')
        if len(f) >= 3 and not l.startswith('#') and f[0] != 'capture_at':
            out.append((f[0], os.path.join(os.path.dirname(sd), f[1]), f[2]))
    return sorted(out)


def previous(name, path, sha):
    """The capture before this file's bytes: for a capture, the one before it; for the live file, the newest capture
    holding different bytes."""
    cs = captures(name)
    for i, (_, p, h) in enumerate(cs):
        if h == sha or os.path.realpath(p) == os.path.realpath(path):
            return cs[i - 1][1] if i else None
    for _, p, h in reversed(cs):
        if h != sha: return p
    return None


def inputs_vs_prev(name, path, prev):
    """quantum-reviewer 54d2ae7 condition (rule 3): the recompute uses the CURRENT file's signals, liquid flag and
    available_at. If a capture revised any of them on a row an earlier capture already held, the early version's cutoffs
    would be checked against revised inputs and pass: look-ahead. So every key the previous capture held must still be
    present with identical recompute inputs, else this file fails by name."""
    if prev is None:
        return {'pass': True, 'prev': None, 'note': 'first capture: nothing to compare'}
    spec = RECOMPUTE[name]; k = spec['key']; cols = _inputs(name)
    a = pd.read_parquet(prev)
    b = pd.read_parquet(path)
    miss = [c for c in k + cols if c not in a.columns or c not in b.columns]
    if miss:
        return {'pass': False, 'prev': os.path.abspath(prev), 'why': f'inputs absent from one side: {miss}'}
    a, b = a[k + cols], b[k + cols]
    if a.duplicated(k).any() or b.duplicated(k).any():
        return {'pass': False, 'prev': os.path.abspath(prev), 'why': f'duplicate keys {k}'}
    m = a.merge(b, on=k, how='left', suffixes=('_p', '_c'), indicator=True)
    gone = int((m['_merge'] == 'left_only').sum())
    diff = {}
    for c in cols:
        x, y = m[c + '_p'], m[c + '_c']
        same = (x == y) | (x.isna() & y.isna())
        n = int((~same & (m['_merge'] == 'both')).sum())
        if n: diff[c] = n
    ex = []
    if diff:
        c0 = next(iter(diff)); x, y = m[c0 + '_p'], m[c0 + '_c']
        for _, r in m[~((x == y) | (x.isna() & y.isna())) & (m['_merge'] == 'both')].head(3).iterrows():
            ex.append(f"{c0} {dict((c, str(r[c])) for c in k)} prev={r[c0 + '_p']!r} now={r[c0 + '_c']!r}")
    ok = not diff and not gone
    return {'pass': ok, 'prev': os.path.abspath(prev), 'shared_keys': int((m['_merge'] == 'both').sum()), 'keys_dropped': gone,
            'changed_by_column': diff, 'examples': ex, 'inputs': cols}


def gate(name, path):
    sha = sha_cached(path); rp = receipt_path(name, sha)
    prev = previous(name, path, sha)
    if os.path.exists(rp):
        res = json.load(open(rp))
        iv = res.get('inputs_vs_prev')
        if iv is not None and iv.get('prev') == (os.path.abspath(prev) if prev else None):
            return res
        res.pop('inputs_vs_prev', None); res['pass'] = res.get('recompute_pass', res.get('pass'))   # receipt from before the inputs check
    else:
        t0 = time.time(); res = check(name, path)
        res.update(name=name, file=os.path.abspath(path), sha256=sha, row_fields=row_fields(name), seconds=round(time.time() - t0, 1),
                   rule='stored == np.quantile(recompute from rows visible at the row\'s own visible instant), exact')
    res['recompute_pass'] = res['pass']
    res['inputs_vs_prev'] = inputs_vs_prev(name, path, prev)
    res['pass'] = bool(res['recompute_pass'] and res['inputs_vs_prev']['pass'])
    if not res['inputs_vs_prev']['pass']:
        iv = res['inputs_vs_prev']
        res['mismatched_examples'] = [f"recompute inputs revised vs previous capture {os.path.basename(iv['prev'] or '')}: "
                                      f"{iv.get('why') or ''}{iv.get('changed_by_column') or ''} dropped={iv.get('keys_dropped')}"] + (iv.get('examples') or []) + [
                                      x for x in (res.get('mismatched_examples') or []) if not x.startswith('recompute inputs revised')]
    res['checked_at'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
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
            rp0 = receipt_path(n, sha_cached(f))
            new = not os.path.exists(rp0) or 'inputs_vs_prev' not in json.load(open(rp0))
            r = gate(n, f)
            print(f"{n} {os.path.basename(f)} sha {r['sha256'][:12]} {'PASS' if r['pass'] else 'FAIL'} cells {r.get('cells')} {r.get('note') or ''} {(r.get('mismatched_examples') or [''])[0]}")
            fail += (not r['pass']) and (new or f == files[0])   # exit 1 for the live file, or a capture failing for the first time; a known FAIL receipt is a recorded fact, not a new alert
    sys.exit(1 if fail else 0)
