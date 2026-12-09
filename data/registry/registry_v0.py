#!/usr/bin/env python3
"""Export registry file v0 from the live catalog (engine plan Track A; spec v26 3.4; QF_REGISTRY_V0).

  catalog.json (what exists, columns, stamping fields) + asof_v0.json (the as-of parts a catalog cannot derive)
    -> data/registry/registry_v0.json, validated by quantum-feed's qfdata.asof.registry (the contract, not a copy)
    -> data/registry/registry_v0_excluded.tsv: every catalog dataset left out, and why

Datasets absent from asof_v0.json export with revisions unconfirmed, pit_from null, modes [live] and a guessed
provenance; each of those is a licence gap, so nothing here is usable in replay without an overlay entry and a
reviewer licence. A dataset is excluded (not exported) when its entry cannot validate: no columns, no key, or a
stamping rule outside the schema's enums.
--captures FILE adds the capture-class entries of capture_entries.py (capture_v0.json) for names no catalog entry exports;
without it the output is unchanged.
RETIRED as the live generator 12-09: refuses --out data/registry/registry_v0.json; build gens via gens/stage-*/patch.py.
Usage: registry_v0.py [--qf /mnt/nas/data/code/quantum-feed] [--out data/registry/registry_v0.json] [--captures capture_v0.json]
"""
import argparse, copy, glob, json, os, sys

REG = os.path.dirname(os.path.abspath(__file__))
STAMP = ('asof_cadence', 'avail_col', 'avail_unit', 'period_col', 'asof_basis', 'file_rule', 'release', 'field_avail',
         'latest_per', 'avail_fallback', 'period_fallback', 'unsafe_fields', 'long_format', 'event_time_kind', 'avail_offset_s', 'avail_floor', 'derivable_col')
TYPES = {'double': 'float64', 'float': 'float32', 'large_string': 'string', 'date32[day]': 'date', 'bool': 'bool'}


def strip(o):
    return {k: strip(v) for k, v in o.items() if not k.startswith('_')} if isinstance(o, dict) else o


def from_catalog(d):
    cols = {c: TYPES.get(t, 'timestamp_ns_utc' if t.startswith('timestamp') and 'tz=' in t else t)
            for c, t in (x for x in (d.get('columns') if isinstance(d.get('columns'), list) else []) if isinstance(x, (list, tuple)) and len(x) == 2)}  # 11-24: lane entries carry columns as prose
    st = {k: d[k] for k in STAMP if d.get(k) not in (None, '', [], {})}
    key = d.get('latest_per') or (['ticker'] if 'ticker' in cols else None)
    et = next((d[k] for k in ('period_col', 'time_col', 'time_column', 'range_col') if isinstance(d.get(k), str)), None)
    if et is None and isinstance(st.get('avail_col'), str):
        et = st['avail_col']
    return {'name': d['name'], 'publisher': 'massive', 'owner': str(d.get('owner') or 'massive'), 'schema': cols,
            'key': key, 'event_time_col': et, 'stamping': st, 'frontier': {'kind': 'schedule'},
            'revisions': {'class': 'unconfirmed'}, 'pit_from': None,
            'provenance': {'kind': 'computed' if d.get('builder') else 'fact', 'producer': str(d.get('builder') or d.get('source') or '')},
            'planted_future': {'key': {k: '__planted__' for k in (key or [])}},
            'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live']}


def _sentinel(t, col='', et=None):
    """Planted-future key value for a key column of type t: unmistakable and in 2099, never a real ticker/id/date
    (stock_day_aggs_unadj planted ticker=SPY matched every real SPY row; navigator 2bfc0eaf 12-06)."""
    t = str(t or '')
    if t in ('', 'string') and (col == et or 'date' in col or col.endswith(('_at', '_ts', '_utc')) or col in ('asof', 'ts', 'time')):
        return '2099-01-01'   # a string-typed date/time key (often the event_time column) still parses as 2099
    if t.startswith('timestamp'):
        return '2099-01-01T00:00:00Z'
    if t.startswith('date'):
        return '2099-01-01'
    if t.startswith(('int', 'uint')):
        return 2099010100
    if t.startswith('float'):
        return 2099010100.0
    return '__planted__'


Y1990_NS, Y2000_NS = 631152000 * 10**9, 946684800 * 10**9


def _unit_refusal(loc):
    """Why a versions table must not be served, or None. A visible_at before 1990 on a row whose event_time is 2000 or
    later is a unit error (us/ms written as ns), not a date: refuse the store (navigator 0e32e3c9, 12-06). Unreadable = refuse."""
    try:
        import pyarrow.parquet as pq, pyarrow.compute as pc
        t = pq.read_table(os.path.join(loc, 'versions.parquet'), columns=['visible_at', 'event_time'])
        v, ev = (pc.cast(t[c], 'int64') for c in ('visible_at', 'event_time'))
        n = pc.sum(pc.and_(pc.less(v, Y1990_NS), pc.greater_equal(ev, Y2000_NS))).as_py() or 0
        return f'visible_at not ns on {n:,}/{t.num_rows:,} rows (visible_at < 1990 with event_time >= 2000)' if n else None
    except Exception as x:   # noqa: BLE001 - a store we cannot check is not served
        return f'unit check failed: {type(x).__name__}: {str(x)[:120]}'


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--qf', default='/mnt/nas/data/code/quantum-feed')
    p.add_argument('--out', default=os.path.join(REG, 'registry_v0.json'))
    p.add_argument('--captures', default=None)
    p.add_argument('--asof-store', default='/mnt/db/quantum/qf-data/asof')   # quantum-data build_versions STORE
    a = p.parse_args()
    if os.path.abspath(a.out) == os.path.join(REG, 'registry_v0.json'):
        sys.exit('registry_v0.py no longer regenerates the live registry: its sources (catalog/meta/asof_v0/external) cover 214 of 538 live '
                 'datasets (quantum-data 12-09). Live gens are built by gens/stage-*/patch.py over the live gen + gens/publish_gen.sh. '
                 'Pass --out <staging path> to export for comparison only.')
    sys.path.insert(0, os.path.join(a.qf, 'crates/qf-data/pipeline'))
    import jsonschema
    from qfdata.asof import registry as R
    ent_schema = {**R.SCHEMA['$defs']['entry'], '$defs': R.SCHEMA['$defs']}
    cat = json.load(open(os.path.join(REG, 'catalog.json')))['datasets']
    ov = json.load(open(os.path.join(REG, 'asof_v0.json')))
    over = ov['datasets']
    out, excl = [], []
    for d in sorted(cat, key=lambda x: x['name']):
        if d['name'].endswith('/') and d.get('asof_via'):   # a directory dataset with an as-of reader exports under its bare name (p4q 11-26)
            d = {**d, 'name': d['name'][:-1]}
        if not d['name'].replace('_', '').isalnum() or d['name'] != d['name'].lower():
            excl.append((d['name'], 'name not [a-z0-9_]+')); continue
        e = from_catalog(d)
        e.update(copy.deepcopy(strip(over.get(d['name'], {}))))
        # 11-29: meta-only stamp keys the contract does not define (avail_fallback, a load()-side fallback) are not exported,
        # so one of them no longer drops the whole entry (dividends_all was excluded); without the fallback the row has no avail = stricter
        e['stamping'] = {k: v for k, v in e['stamping'].items() if k in R.SCHEMA['$defs']['stamping']['properties']}
        if e.get('key'):   # 12-06 (navigator 2bfc0eaf): the plant's key is EXACTLY the entry key, by name, with a sentinel no real row can hold
            e['planted_future'] = {**(e.get('planted_future') or {}), 'key': {k: _sentinel(e['schema'].get(k) if isinstance(e['schema'], dict) else None, k, e.get('event_time_col')) for k in e['key']}}
        why = [k for k in ('key', 'event_time_col') if not e.get(k)] + (['schema'] if not e['schema'] else [])
        if why:
            excl.append((d['name'], 'no ' + ','.join(why))); continue
        try:
            jsonschema.validate(e, ent_schema)
        except jsonschema.ValidationError as x:
            excl.append((d['name'], f"invalid {'/'.join(map(str, x.absolute_path))}: {x.message[:160]}")); continue
        out.append(e)
    have = {e['name'] for e in out}
    for n in ov['rest_datasets']:
        if n in have:
            continue
        src = over.get(n) or ov['rest_defaults']
        e = {'name': n, 'publisher': 'massive', 'owner': 'massive', 'schema': src['_schema'], **strip(src)}
        jsonschema.validate(e, ent_schema)
        out.append(e)
    if a.captures:   # capture class (quantum-navigator 46c3afcd): appended only where no catalog entry already exports the name
        have = {e['name'] for e in out}
        for n, e in sorted(json.load(open(a.captures))['datasets'].items()):
            if n in have: continue
            e = strip(e)
            try: jsonschema.validate(e, ent_schema)
            except jsonschema.ValidationError as x:
                excl.append((n, f"capture invalid {'/'.join(map(str, x.absolute_path))}: {x.message[:160]}")); continue
            out.append(e)
    # ⭐ ENGINE SERVING, ONE RULE FOR EVERY ENTRY (navigator 12-06, Ben #quantum-navigator 13:48Z "I don't want one offs
    # for stores, make sure it is designed correctly then fill the catalog"; qf-engine docs/datasets.md). An entry is
    # served once quantum-data's builder has written its versions table (<store>/<name>/frontier.json, build_versions
    # --all); storage then names that table, which is all the engine reads. mode comes from the consumer registry:
    # event if any book subscribes to the dataset, else reference (read as-of). No dataset is named here.
    subs = set()
    for f in glob.glob(os.path.join(REG, 'consumers', '*.json')):
        try:
            for s_ in json.load(open(f)).get('subscribe') or []:
                if isinstance(s_, dict) and isinstance(s_.get('dataset'), str):
                    subs.add(s_['dataset'].split('/', 1)[-1].split(':', 1)[0])
        except (OSError, ValueError):
            continue
    served = 0
    for e in out:
        if e.get('mode') == 'derived':   # derived (quantum-feed 226769d0d): no storage by contract; the engine reads derived.base/factors
            continue
        loc = os.path.join(a.asof_store, e['name'])
        if os.path.exists(os.path.join(loc, 'frontier.json')):
            bad = _unit_refusal(loc)
            if bad:   # never serve a store whose visible_at is not ns: read as ns it is visible from 1970 = look-ahead (navigator 0e32e3c9 12-06)
                excl.append((e['name'], 'not served: ' + bad)); print(f"NOT SERVED {e['name']}: {bad}", file=sys.stderr)
                continue
            e['mode'] = 'event' if e['name'] in subs else 'reference'
            e['storage'] = {'format': 'versions', 'location': loc}
            served += 1
    ap = os.path.join(REG, 'aliases.json')   # top-level leg aliases (navigator 12-06, schema quantum-feed 9f4ec8f93); a scratch copy may lack it
    al = json.load(open(ap))['aliases'] if os.path.exists(ap) else None
    try:
        if not al: raise TypeError('no aliases.json')
        reg = {'registry_version': 0, 'generation': R.generation(out, al), 'datasets': out, 'aliases': al}
    except TypeError:   # --qf checkout older than 9f4ec8f93: no aliases support; say so rather than fail the export
        print(f'WARNING: exporting WITHOUT aliases ({"no " + ap if not al else "--qf qfdata predates 9f4ec8f93"})', file=sys.stderr)
        reg = {'registry_version': 0, 'generation': R.generation(out), 'datasets': out}
    R.validate(reg)
    tmp = a.out + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(reg, f, indent=1, ensure_ascii=False)
    os.replace(tmp, a.out)
    with open(os.path.join(REG, 'registry_v0_excluded.tsv'), 'w') as f:
        f.write('name\treason\n' + ''.join(f'{n}\t{r}\n' for n, r in excl))
    rep = sum(1 for e in out if 'replay' in e['modes'])
    print(f'REGISTRY_V0 datasets={len(out)} replay_mode={rep} engine_served={served} excluded={len(excl)} generation={reg["generation"][:12]} out={a.out}')


if __name__ == '__main__':
    main()
