#!/usr/bin/env python3
"""Refresh ONE catalog.json entry from its file, then prove the rule with a live as-of read (massive 12-06 weekly sweep).
build_catalog.py rebuilds all ~600 entries (>10 min on server5), so hand patches crept in; two failed on 12-06: `columns`
written as a str (registry_v0.from_catalog then saw no schema/key and dropped benzinga_earnings_full from the gen), and a rule
column changed on a capture-served lane whose capture files lack it (load(asof) KeyError, 5 min live). This does both checks.
  catalog_entry.py NAME [--set avail_col=landed_at ...] [--asof ISO] [--filters JSON]   (--set also writes meta.json; values parsed as JSON if they parse)
Refreshes columns (list of [name, type]), rows, bytes, mtime for a single-file `path`; then load(NAME, asof) at now, -1d, -7d, -21d (or --asof)
must not raise, else catalog.json and meta.json are restored and it exits 1."""
import argparse, json, os, shutil, sys, datetime as dt
R = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, R)
p = argparse.ArgumentParser(); p.add_argument('name'); p.add_argument('--set', action='append', default=[]); p.add_argument('--asof')
p.add_argument('--filters', help='JSON pyarrow filters for the probe reads, e.g. [["date",">=","2026-11-01"]]: large lanes (a full read of stock_close_touch_v1 hit the 16 GB mem-guard on server5 12-06)')
a = p.parse_args()
C, M = os.path.join(R, 'catalog.json'), os.path.join(R, 'meta.json')
bak = {f: f + '.bak-catalog_entry' for f in (C, M)}
for f, b in bak.items(): shutil.copy(f, b)
def val(v):
    try: return json.loads(v)
    except ValueError: return v
try:
    c = json.load(open(C)); e = next((x for x in c['datasets'] if x.get('name') == a.name), None)
    if e is None: sys.exit(f'{a.name}: no catalog.json entry')
    sets = dict(kv.split('=', 1) for kv in a.set)
    if sets:
        m = json.load(open(M)); md = m.get('datasets', m).setdefault(a.name, {})
        for k, v in sets.items(): e[k] = md[k] = val(v)
        json.dump(m, open(M, 'w'), indent=1, ensure_ascii=False)
    path = e.get('path')
    if path and path.endswith('.parquet') and os.path.isfile(path):
        import pyarrow.parquet as pq
        f = pq.ParquetFile(path); st = os.stat(path)
        e.update(columns=[[s.name, str(s.type)] for s in f.schema_arrow], rows=f.metadata.num_rows, bytes=st.st_size,
                 mtime=dt.datetime.fromtimestamp(st.st_mtime).isoformat(timespec='seconds'))
    assert isinstance(e.get('columns', []), list), 'columns must be a list of [name, type]'
    json.dump(c, open(C, 'w'), indent=1, ensure_ascii=False)
    import load as L
    now = dt.datetime.now(dt.timezone.utc)
    probes = [a.asof] if a.asof else [(now - dt.timedelta(days=k)).isoformat(timespec='seconds') for k in (0, 1, 7, 21)]
    out = []
    for asof in probes:   # several instants: a capture-served lane reads OLDER capture files, which may lack a new column
        try: out.append(f'{asof[:10]}:{len(L.load(a.name, asof=asof, filters=[tuple(f) for f in json.loads(a.filters)] if a.filters else None))}')
        except Exception as x:
            if 'before' in str(x) and 'first' in str(x) or 'no capture at or before' in str(x): out.append(f'{asof[:10]}:pre-history'); continue
            raise
    print(f'OK {a.name}: catalog refreshed ({len(e.get("columns", []))} cols, {e.get("rows")} rows); load rows by as-of {" ".join(out)}')
except BaseException as x:
    for f, b in bak.items(): shutil.copy(b, f)
    print(f'FAIL {a.name}: {type(x).__name__}: {x} -- catalog.json and meta.json restored', file=sys.stderr); sys.exit(1)
finally:
    for b in bak.values():
        if os.path.exists(b): os.remove(b)
