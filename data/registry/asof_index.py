#!/usr/bin/env python3
"""asof_index: build the on-disk as-of index for EVERY registry id (engine-scaling.md B2; massive/p0dn).
One file per indexed id, data/refdata/_asof_index/<id>.tsv, plus _ids.tsv listing every id (indexed or refused, with reason).
Schema (asof_index/SCHEMA.md in data/registry is the contract; qf-engine reads these files, asof.resolve_index() is the oracle):
  <id>.tsv   known_at  path  sha256  basis  row_col  prefix_bytes  note
    known_at      RFC3339 UTC with Z, microseconds (e.g. 2026-11-16T14:30:00.000000Z). Rows sorted ascending.
    resolve(id, t) = the LAST row with known_at <= t (ties: the later row). No such row -> refused 'before first known_at'.
    basis         capture      a byte copy taken at known_at (_snapshots capture_at = source mtime); read path as is
                  file_rule    a dated file; known_at = visible.visible_file() (date in path + file_rule bdays at HH:MM ET [+mtime])
                  git_commit   path = git:<repo>@<sha>:<file>; known_at = committer date
                  row_rule     path = the live file; known_at = pit_from; the reader MUST keep rows whose row_col visibility <= t
                               (visible.visible() row rule: avail_col/asof_cadence/release); never serve it unfiltered
                  append_live  after the last capture of an append-only log: path = live file, keep rows with row_col <= t
                  retired      path empty: captures stopped at known_at; t >= known_at is refused (note = reason)
    prefix_bytes  set when a superseded capture was deleted: read only the first prefix_bytes of path (exact old capture)
  _ids.tsv   id  status  basis  n  first_known_at  last_known_at  reason
    status indexed | refused. A refused id has no <id>.tsv; resolve returns path null + reason. No id defaults to D 00:00.
Usage: asof_index.py [--out DIR] [--only ID ...]   (rebuilt every 10 min by the massive-loop snapshot_inplace line)"""
import os, sys, json, csv, re, subprocess, datetime as dt, argparse
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
REG = os.environ.get('ASOF_REGISTRY', '/mnt/nas/data/code/forks/mcp_polygon/data/registry')
SNAP = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_snapshots/'
OUT = '/mnt/nas/data/code/forks/mcp_polygon/data/refdata/_asof_index/'
COLS = ['known_at', 'path', 'sha256', 'basis', 'row_col', 'prefix_bytes', 'note']
EPOCH0 = '0001-01-01T00:00:00.000000Z'
V0 = {}
# a9b history before the first capture comes from the SIGNED registry entry, never from a list here (quantum-navigator DISPUTE pj8 12-08,
# Ben 12-07 01:47Z): an entry qualifies when it has pit_from earlier than its first capture, a per-row publication rule in stamping
# (avail_col | release | period_col) and is not mode=derived (a derived file is computed with later information, e.g. stock_day_aggs_adj).
# revises: no only for revisions.class=immutable.
REG_E = {}
def history_ok(i):
    d = REG_E.get(i) or {}; st = d.get('stamping') or {}
    return bool(d.get('pit_from')) and d.get('mode') != 'derived' and bool(st.get('avail_col') or st.get('release') or st.get('period_col'))
REV = {}   # registry revisions.class per id (revises: no only for immutable)


def z(ts):
    """any tz-aware datetime / pandas Timestamp / ISO string -> RFC3339 UTC microseconds with Z"""
    if isinstance(ts, str): ts = dt.datetime.fromisoformat(ts.replace('Z', '+00:00'))
    if hasattr(ts, 'to_pydatetime'):   # pandas ns -> CEIL to us: a floored known_at would serve a file up to 999 ns early
        ts = ts.ceil('us').to_pydatetime()
    if ts.tzinfo is None: raise ValueError(f'naive timestamp {ts!r}: every known_at needs a zone')
    return ts.astimezone(dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


def snapshot_rows(i, live=''):
    d = SNAP + i + '/'; rows = []
    pref = {}
    if os.path.exists(d + '_prefixes.tsv'):
        for l in open(d + '_prefixes.tsv'):
            f = l.rstrip('\n').split('\t')
            if len(f) >= 4 and f[0][:2] == '20' and f[3]: pref[(f[0], f[1])] = f[3]
    caps = [l.rstrip('\n').split('\t') for l in open(d + '_captures.tsv') if l[:2] == '20']
    caps = [c for c in caps if len(c) >= 3]
    newest = caps[-1][1] if caps else None
    al = open(d + '_append_log').read().split()[1] if os.path.exists(d + '_append_log') else ''
    for c in caps:
        p = d + c[1]; pb = ''
        if al and not os.path.exists(p):   # superseded capture of an append log, deleted (Ben 11-24): prefix of the newest
            pb = pref.get((c[0], c[1]), ''); p = d + newest
            note = 'superseded capture deleted: read first prefix_bytes of path' if pb else f'superseded capture deleted, prefix unknown: keep rows with {al} <= known_at'
            rows.append([z(c[0]), p, c[2], 'capture', '' if pb else al, pb, note]); continue
        rows.append([z(c[0]), p, c[2], 'capture', '', '', ''])
    if al and caps:   # after the newest capture the log is read live, filtered on its column (asof.resolve append-log branch)
        last = dt.datetime.fromisoformat(caps[-1][0]) + dt.timedelta(microseconds=1)
        rows.append([z(last), live, '', 'append_live', al, '', f'append-only log, no longer copied: read the live file, keep rows with {al} <= t'])
    if os.path.exists(d + '_retired'):
        r = open(d + '_retired').read().split(None, 1)
        rt = dt.datetime.fromisoformat(r[0]) + dt.timedelta(microseconds=1)   # asof.resolve refuses t > retired
        rows.append([z(rt), '', '', 'retired', '', '', 'captures retired ' + r[0] + ': ' + (r[1].strip() if len(r) > 1 else '')])
    return rows


MARKET = ('zpolygon', '/replay/ts-sorted/', '/zticker/', 'nfs://')   # vendor market corpora: qf-engine carries them; never listed (NAS walk ban)


def file_rule_rows(i, e, visible):
    sd = e.get('lane_root') or os.path.dirname(str(e.get('path') or ''))
    if any(m in sd for m in MARKET): return None, f'market data corpus ({sd}): carried by qf-engine as market subjects, not a ref input (B2 scope); not indexed'
    if not os.path.isdir(sd): return None, f'file-level lane has no readable directory ({sd})'
    if 'at' not in (e.get('file_rule') or {}): return None, 'file_rule has no explicit at: a D 00:00 default is forbidden (B2); register the release time'
    pre = str(e.get('file_prefix') or ''); rows = []
    names = [(sd, f) for f in sorted(os.listdir(sd))]
    for y in [f for _, f in names if re.fullmatch(r'\d{4}', f) and os.path.isdir(os.path.join(sd, f))]:   # one level of YYYY/ (option_greeks_iv)
        names += [(os.path.join(sd, y), f) for f in sorted(os.listdir(os.path.join(sd, y)))]
    for dd, f in names:
        # a dated entry (file or per-day dir): the basename carries YYYY-MM-DD or YYYYMMDD; sidecars (.meta.json, .part, logs) skipped
        if not f.startswith(pre) or f.endswith(('.part', '.meta.json', '.log', '.tmp')) or not re.search(r'(\d{4})-?(\d{2})-?(\d{2})(?!\d)', f): continue
        p = os.path.join(dd, f)
        rows.append([z(visible.visible_file(i, p)), p, '', 'file_rule', '', '', 'file_rule ' + json.dumps(e.get('file_rule'), sort_keys=True)])
    return rows, None if rows else f'no dated files in {sd}'


def git_rows(e):
    v = e.get('versioning') or {}
    r = subprocess.run(['git', '-C', v['repo'], 'log', '--format=%H %cI', '--', v['path']], capture_output=True, text=True, timeout=60)
    rows = [[z(dt.datetime.fromisoformat(l.split()[1])), f"git:{v['repo']}@{l.split()[0]}:{v['path']}", l.split()[0], 'git_commit', '', '', 'committer date']
            for l in r.stdout.splitlines() if l.strip()]
    return rows, None if rows else f"no commits for {v['path']} in {v['repo']}"


def row_rule_rows(i, e, r):
    pf = (V0.get(i) or {}).get('pit_from') or e.get('pit_from')   # asof_v0.json (registry overlay) is where pit_from is registered
    if not pf: return None, 'row rule but no pit_from: the first instant the file may be read is unknown'
    from zoneinfo import ZoneInfo   # a bare pit_from date means D 00:00 America/New_York, as in asof._ts (rows still gate themselves)
    k = z(dt.datetime.fromisoformat(str(pf)[:10]).replace(tzinfo=ZoneInfo('America/New_York'))) if len(str(pf)) <= 10 else z(str(pf))
    col = r.get('avail_col') or r.get('period_col') or ''
    return [[k, e.get('path') or '', '', 'row_rule', col, '', f"row rule asof_cadence={r.get('asof_cadence')} basis={r.get('asof_basis') or 'avail'}: filter rows with visible.visible(id, df, t)"]], None


def classify(i, e, visible, live=''):
    """-> (rows, basis, reason). Snapshot captures win: a byte copy at capture_at is the strongest evidence."""
    if os.path.exists(SNAP + i + '/_captures.tsv'):
        rows = snapshot_rows(i, live)
        if rows and e is not None and history_ok(i):   # Ben a9b (#quantum-navigator 12-08 17:53Z): row-level history before
            try:                                                           # the first capture, rows stamped at publication; revising sources
                r = visible.rule(i); hr, why = row_rule_rows(i, e, r)      # are served tagged revisable, not refused
            except visible.NoRule:
                hr = None
            if hr and hr[0][0] < rows[0][0]:
                rv = REV.get(i, 'unconfirmed'); hr[0][6] = (f"history before the first capture: {hr[0][6]}; revises: "
                                                           f"{'no' if rv == 'immutable' else 'yes (revisions.class=' + rv + '; a read sees later corrections)'}")
                return hr + rows, 'capture', None
        return (rows, 'capture', None) if rows else (None, 'capture', 'snapshotted but no capture rows')
    if e is None: return None, '', 'not in catalog and not snapshotted: no history and no machine-readable known_at_rule'
    try:
        r = visible.rule(i)
        rows, why = row_rule_rows(i, e, r); return rows, 'row_rule', why
    except visible.NoRule as x:
        s = str(x)
        if 'file-level' in s: rows, why = file_rule_rows(i, e, visible); return rows, 'file_rule', why
        if 'git-versioned' in s: rows, why = git_rows(e); return rows, 'git_commit', why
        return None, '', 'no known_at_rule: ' + s.split(': ', 1)[-1][:200]


def build(out=OUT, only=None):
    import visible
    cat = {d['name'].rstrip('/'): d for d in json.load(open(os.path.join(REG, 'catalog.json')))['datasets']}
    global V0; V0 = json.load(open(os.path.join(REG, 'asof_v0.json'))).get('datasets', {})
    # 12-08: pit_from is registered in the SIGNED registry_v0 entry (gens since 4b513afb0a30); the overlay alone left every one refused
    REV.clear(); REG_E.clear()
    for d in json.load(open(os.path.join(REG, 'registry_v0.json')))['datasets']:
        REV[d['name']] = (d.get('revisions') or {}).get('class', 'unconfirmed'); REG_E[d['name']] = d
        if d.get('pit_from') and not (V0.get(d['name']) or {}).get('pit_from'): V0.setdefault(d['name'], {})['pit_from'] = d['pit_from']
    ai = {r['name']: r['path'] for r in csv.DictReader(open(os.path.join(REG, 'asof_inputs.tsv')), delimiter='\t')}
    ids = sorted(set(cat) | set(ai)); ids = [i for i in ids if not only or i in only]
    os.makedirs(out, exist_ok=True); summ = []
    for i in ids:
        try: rows, basis, why = classify(i, visible._entry(i) if i in cat else None, visible, (cat[i].get('path') if i in cat else ai.get(i)) or '')
        except Exception as x: rows, basis, why = None, '', f'index error {type(x).__name__}: {str(x)[:160]}'
        f = os.path.join(out, i + '.tsv')
        if rows:
            for r in rows: assert r[0][-1] == 'Z' and len(r[0]) == 27, (i, r[0])
            rows.sort(key=lambda r: r[0])   # stable: equal known_at keep writer order, the later row wins
            body = '\t'.join(COLS) + '\n' + ''.join('\t'.join(str(c).replace('\t', ' ').replace('\n', ' ') for c in r) + '\n' for r in rows)
            if not os.path.exists(f) or open(f).read() != body:   # rewrite only on change (built every 10 min)
                tmp = f + '.part'; open(tmp, 'w').write(body); os.replace(tmp, f)
            summ.append([i, 'indexed', basis, len(rows), rows[0][0], rows[-1][0], ''])
        elif os.path.exists(f) and why and any(k in why for k in ('index error', 'no readable directory', 'no commits')):
            n = sum(1 for _ in open(f)) - 1   # unreadable THIS run (mount, git): keep the last good index, never drop history on a blip
            summ.append([i, 'indexed', basis, n, '', '', 'STALE: kept last index; this run: ' + why])
        else:
            if os.path.exists(f): os.remove(f)
            summ.append([i, 'refused', basis, 0, '', '', why or 'no rows'])
    if not only:
        tmp = os.path.join(out, '_ids.tsv.part')
        with open(tmp, 'w') as fh:
            fh.write('id\tstatus\tbasis\tn\tfirst_known_at\tlast_known_at\treason\n')
            fh.writelines('\t'.join(map(str, s)) + '\n' for s in summ)
        os.replace(tmp, os.path.join(out, '_ids.tsv'))
    return summ


if __name__ == '__main__':
    a = argparse.ArgumentParser(); a.add_argument('--out', default=OUT); a.add_argument('--only', nargs='*'); a = a.parse_args()
    s = build(a.out, a.only)
    n = sum(1 for x in s if x[1] == 'indexed'); import collections
    print(f'asof_index ids={len(s)} indexed={n} refused={len(s) - n} by_basis={dict(collections.Counter(x[2] for x in s if x[1] == "indexed"))} out={a.out}')
