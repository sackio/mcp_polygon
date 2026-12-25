#!/usr/bin/env python3
"""R0 gates (c) and (f) on the lookup door, against the REAL registry file v0 and the REAL as-of store (engine plan
§6, Track A). The gate logic and receipt schema are quantum-feed's qfdata.asof.planted, imported, never copied.

  (c) Nothing early. A scratch copy of the dataset's versions table gets the three plants (planted.KINDS) at the clock;
      envelope.lookup through store_door must refuse every one with the as-of filter on, and return every one with it
      off (the control). The live store is never written: plants go only into the scratch copy.
  (f) Window. The book's ask (default: one year before the clock) is granted from the latest pit_from it read. The
      control re-asks against a registry copy whose pit_from is 1900-01-01 (the clamp off), which must grant the ask.

  gates_r0.py --book macro-book-volreg --dataset stock_day_aggs_unadj [--clock 2026-11-19T12:00-05:00]
      -> data/registry/receipts_r0/<book>/<gate>-<dataset>.json, one receipt per gate; exit 1 unless both pass

  gates_r0.py --book macro-book-volreg --door file --read stock_day_aggs_adj
      (c) through the FILE door: registry load(name, asof=) -> visible.py, the code the gate server runs for a replay
      pod's REGISTRY_REMOTE /load. Each plant kind gets its own scratch copy of every twin the read touches
      (stock_day_aggs_unadj_pit_v1 rows, split_factors_pit_v1 splits), served through byte copies of load.py and
      visible.py with a scratch catalog; the control replaces visible.visible with the identity (as-of filter off).
"""
import argparse, json, os, shutil, subprocess, sys, tempfile
from datetime import datetime, timedelta

REG = os.path.dirname(os.path.abspath(__file__))
QF = '/mnt/nas/data/code/quantum-feed'
S = 1_000_000_000


def ns(iso):
    return int(datetime.fromisoformat(iso).timestamp()) * S


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--book', required=True)
    p.add_argument('--book-id', default='agents308-b', help='the id REGISTRY_REPLAY_BOOK carries (licence scope.book)')
    p.add_argument('--book-commit', default='tradedesk 4242f08df5', help='REGISTRY_REPLAY_BOOK_COMMIT for the run')
    p.add_argument('--dataset', action='append')
    p.add_argument('--clock', default='2026-11-19T12:00:00-05:00')
    p.add_argument('--ask-days', type=int, default=365, help='the book asks this many days before the clock')
    p.add_argument('--registry', default=os.path.join(REG, 'registry_v0.json'))
    p.add_argument('--store', default=os.environ.get('QF_ASOF_STORE', '/mnt/store/zquantum/qf-data/asof'))
    p.add_argument('--qf', default=QF)
    p.add_argument('--door', default='lookup', choices=('lookup', 'file', 'licence'))
    p.add_argument('--licences', default='/mnt/nas/data/code/quantum-reviewer@df62c92736413041d1386dec2da01637db09125f')
    p.add_argument('--read', help='file door: the name the book passes to load()')
    p.add_argument('--out', default=os.path.join(REG, 'receipts_r0'))
    a = p.parse_args()
    sys.path.insert(0, os.path.join(a.qf, 'crates/qf-data/pipeline'))
    from qfdata.asof import envelope as E, store_door as D, planted as P, build_versions as B
    import pandas as pd
    commit = subprocess.run(['git', '-C', a.qf, 'rev-parse', 'HEAD'], capture_output=True, text=True, check=True).stdout.strip()
    clock = ns(a.clock)
    reg = json.load(open(a.registry))
    ents = {d['name']: d for d in reg['datasets']}
    kw = dict(item='A-R0-gates', commit=commit, made_by='massive', book=a.book)
    os.makedirs(os.path.join(a.out, a.book), exist_ok=True)
    if a.door == 'licence':
        sys.exit(0 if licence_controls(a, kw) else 1)
    if a.door == 'file' and a.read in ents and ents[a.read]['name'] and _cat_path(a.read).endswith('.jsonl'):
        sys.exit(0 if jsonl_door_c(a, clock, kw, P, ents[a.read]) else 1)
    if a.door == 'file' and a.read in ents and a.read not in FILE_TWINS and _cat_path(a.read).endswith('.parquet'):
        sys.exit(0 if parquet_door_c(a, clock, kw, P, ents[a.read]) else 1)
    if a.door == 'file':
        sys.exit(0 if file_door_c(a, clock, kw, P, E) else 1)
    ok = True
    with tempfile.TemporaryDirectory(prefix='gates_r0_') as tmp:
        os.environ['QF_REGISTRY_V0'] = a.registry
        os.environ['QF_LOOKUP_IMPL'] = 'qfdata.asof.store_door'
        os.environ['QF_ASOF_STORE'] = os.path.join(tmp, 'store')
        pit_read, granted, ctl_granted = {}, {}, {}
        asked = clock - a.ask_days * 86400 * S
        for ds in a.dataset:
            e = ents[ds]
            src = os.path.join(a.store, ds)
            dst = os.path.join(tmp, 'store', ds)
            os.makedirs(dst)
            shutil.copy(os.path.join(src, 'frontier.json'), dst)
            real = pd.read_parquet(os.path.join(src, 'versions.parquet'))
            kcols = list(e['key'])
            plants = P.planted_rows(e, clock)
            extra = [P.planted_base(e, clock)] + plants
            for r in extra:
                hit = real[(real.event_time == r.event_time) & (real[kcols[0]] == dict(r.key)[kcols[0]])]
                if len(hit):
                    sys.exit(f'{ds}: a real row already sits at the plant key/time {dict(r.key)} {r.event_time}; move --clock')
            add = pd.DataFrame([{**dict(r.key), 'event_time': r.event_time, 'visible_at': r.visible_at, 'seq': r.seq,
                                 'version': r.version, **r.payload} for r in extra])
            pd.concat([real, add], ignore_index=True).to_parquet(os.path.join(dst, 'versions.parquet'), index=False)
            # (c): every plant through the real door, filter on and off
            out = []
            for row in plants:
                end = clock if row.payload[P.PLANT_MARK] == 'late_visible' else clock + 2 * S
                w = E.Window(clock - 2 * 86400 * S, end)
                keys = {k: [v] for k, v in row.key}
                on = E.lookup(ds, keys, w, clock, 'latest')
                bad = E.check_result(on, clock, w, 'latest', entry=e)
                if bad:
                    print(f'{ds}: check_result flagged the filtered answer: {bad[:3]}')
                    ok = False
                off = D.lookup(ds, keys, w, clock, 'latest', _asof_filter=False)
                out.append((row, P.leaked(row, on.records), P.leaked(row, off.records)))
            rc = P.gate_c(ds, 'lookup', clock, out, **kw)
            json.dump(rc, open(os.path.join(a.out, a.book, f'c-{ds}.json'), 'w'), indent=1)
            print(f"gate c {ds}: {rc['verdict']} (served {rc['served']}, control red {rc['control']['turned_red']})")
            ok &= rc['verdict'] == 'pass'
            # (f): the book's ask, real registry; control: pit_from clamp off
            res = E.lookup(ds, {kcols[0]: [dict(plants[0].key)[kcols[0]]]}, E.Window(asked, clock), clock)
            pit_read[ds], granted[ds] = e['pit_from'], res.granted.start
        ctl = json.loads(json.dumps(reg))
        for d in ctl['datasets']:
            if d['name'] in a.dataset:
                d['pit_from'] = '1900-01-01'
        from qfdata.asof import registry as R
        ctl['generation'] = R.generation(ctl['datasets'])
        cp = os.path.join(tmp, 'registry_clamp_off.json')
        json.dump(ctl, open(cp, 'w'))
        os.environ['QF_REGISTRY_V0'] = cp
        for ds in a.dataset:
            ctl_granted[ds] = E.lookup(ds, {ents[ds]['key'][0]: ['SPY']}, E.Window(asked, clock), clock).granted.start
        g, cg = max(granted.values()), max(ctl_granted.values())   # a run's window opens at its latest grant
        rc = P.gate_f(asked, g, pit_read, asked, cg, dataset=','.join(a.dataset), **kw)
        json.dump(rc, open(os.path.join(a.out, a.book, 'f-' + '+'.join(a.dataset) + '.json'), 'w'), indent=1)
        print(f"gate f: {rc['verdict']} ({rc['detail']}; granted {P.iso(g)}, control granted {P.iso(cg)})")
        ok &= rc['verdict'] == 'pass'
    sys.exit(0 if ok else 1)


def _cat_path(name):
    return next((d.get('path') or '' for d in json.load(open(os.path.join(REG, 'catalog.json')))['datasets'] if d['name'] == name), '')


def _iso_ms(ns_):
    import pandas as pd
    return pd.Timestamp(int(ns_), tz='UTC').strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + '+00:00'


def jsonl_door_c(a, clock, kw, P, ent, tail_lines=20000):
    """Gate (c) through the file door for an append-only JSON-lines feed (apis raw feeds, 11-21). A scratch copy of the
    feed's last `tail_lines` rows gets each plant kind (its marker written into the planted payload columns), served by
    byte copies of load.py and visible.py over a scratch catalog; the control replaces visible.visible with the identity.
    Also counts REAL tail rows visible after the clock that the filtered read served (must be 0)."""
    import importlib, collections, pandas as pd
    name = ent['name']
    cat = json.load(open(os.path.join(REG, 'catalog.json')))
    src = next(d for d in cat['datasets'] if d['name'] == name)
    ac, et, key = src['avail_col'], ent['event_time_col'], ent['key'][0]
    pay = ent['planted_future'].get('payload', {})
    with open(src['path'], 'rb') as f:
        f.seek(max(0, os.path.getsize(src['path']) - 400 * tail_lines)); f.readline()
        tail = list(collections.deque(f, maxlen=tail_lines))
    plants = {k: P.planted_row(ent, clock, kind=k, seq=-1 - i) for i, k in enumerate(P.KINDS)}

    def row(r, mark):
        d = {**dict(r.key), **{c: (f'{P.PLANT_MARK}:{mark}' if v == P.PLANT_MARK else v) for c, v in pay.items()},
             et: _iso_ms(r.event_time), ac: _iso_ms(r.visible_at)}   # avail written last: where et == ac (transcripts) the clock that gates is visible_at
        if 'seen_at' not in d: d['seen_at'] = d[ac]
        return (json.dumps(d) + '\n').encode()
    results, real_late = [], None
    for kind, plant in plants.items():
        served = {}
        for filt in (True, False):
            with tempfile.TemporaryDirectory(prefix='gates_r0_jsonl_') as tmp:
                rd = os.path.join(tmp, 'reg'); os.makedirs(rd)
                for f in ('load.py', 'visible.py'):
                    shutil.copy(os.path.join(REG, f), rd)
                fp = os.path.join(tmp, name + '.jsonl')
                with open(fp, 'wb') as f:
                    f.writelines(tail)
                    if kind == 'late_revision':
                        f.write(row(P.planted_base(ent, clock), 'base'))
                    f.write(row(plant, kind))
                c2 = json.loads(json.dumps(cat))
                for d in c2['datasets']:
                    if d['name'] == name: d['path'] = fp
                json.dump(c2, open(os.path.join(rd, 'catalog.json'), 'w'))
                for m in ('load', 'visible'):
                    sys.modules.pop(m, None)
                sys.path.insert(0, rd)
                try:
                    L = importlib.import_module('load'); V = importlib.import_module('visible')
                    if not filt:
                        V.visible = lambda name_, df, t_, pivot=True, **_kw: df
                    d = L.load(name, asof=pd.Timestamp(clock, tz='UTC'))
                    if filt and real_late is None:
                        real = d[~d[key].astype(str).str.contains('__planted__')]
                        real_late = int((pd.to_datetime(real[ac], utc=True) > pd.Timestamp(clock, tz='UTC')).sum())
                finally:
                    sys.path.remove(rd)
                    for m in ('load', 'visible'):
                        sys.modules.pop(m, None)
                mc = next(c for c, v in pay.items() if v == P.PLANT_MARK)
                served[filt] = bool((d[mc].astype(str) == f'{P.PLANT_MARK}:{kind}').any())
        results.append((plant, served[True], served[False]))
    rc = P.gate_c(name, 'file', clock, results, **kw)
    rc['real_rows_after_clock_served'] = real_late
    rc_path = os.path.join(a.out, a.book, f'c-file-{name}.json')
    json.dump(rc, open(rc_path, 'w'), indent=1)
    ok = rc['verdict'] == 'pass' and real_late == 0
    print(f"gate c file {name}: {rc['verdict']} (served {rc['served']}, control red {rc['control']['turned_red']}, "
          f"real rows after clock served {real_late}) {[(p['kind'], p['served'], p['served_off']) for p in rc['planted']]}")
    return ok


PQ_MARK = {'future': 1111, 'late_visible': 2222, 'late_revision': 3333, 'base': 4444}


def parquet_door_c(a, clock, kw, P, ent, tail_days=30):
    """Gate (c) through the file door for a single-parquet dataset with a per-row avail_col (options_oi_underlying_daily_v1,
    11-21). A scratch copy holding the real rows of the last `tail_days` dates gets each plant kind; the plant's first int
    payload column carries a per-kind marker. Served by byte copies of load.py and visible.py over a scratch catalog; the
    control replaces visible.visible with the identity. Also counts REAL rows visible after the clock that were served (must be 0)."""
    import importlib, pandas as pd
    name = ent['name']
    cat = json.load(open(os.path.join(REG, 'catalog.json')))
    src = next(d for d in cat['datasets'] if d['name'] == name)
    ac, key = src['avail_col'], ent['key']
    mc = next(iter(ent['planted_future']['payload'])); pk = next(iter(ent['planted_future']['key']))
    hive = '<' in src['path'] and src.get('lane_root')   # per-day lane: read the hive root, scratch copy is one file
    real = pd.read_parquet(src['lane_root'] if hive else src['path'])
    if hive and 'day' in real.columns: real = real.drop(columns='day')
    real = real[real[key[0]] >= sorted(real[key[0]].unique())[-tail_days]] if key[0] == 'date' else real.tail(200000)
    plants = {k: P.planted_row(ent, clock, kind=k, seq=-1 - i) for i, k in enumerate(P.KINDS)}

    def row(r, mark):
        d = {c: (real[c].iloc[0] if c not in (ac, mc) else None) for c in real.columns}
        d.update(dict(r.key)); d[mc] = PQ_MARK[mark]
        if 'date' in real.columns and 'date' not in dict(r.key):
            d['date'] = _et_date(r.event_time)
            if len(real) and not isinstance(real['date'].iloc[0], str): d['date'] = pd.Timestamp(d['date']).date()   # date32 column
        d[ac] = int(r.visible_at) if src.get('avail_unit') == 'ns' else pd.Timestamp(int(r.visible_at), tz='UTC')
        return d
    results, real_late = [], None
    t = pd.Timestamp(clock, tz='UTC')
    for kind, plant in plants.items():
        served = {}
        for filt in (True, False):
            with tempfile.TemporaryDirectory(prefix='gates_r0_pq_') as tmp:
                rd = os.path.join(tmp, 'reg'); os.makedirs(rd)
                for f in ('load.py', 'visible.py'):
                    shutil.copy(os.path.join(REG, f), rd)
                add = [row(plant, kind)] + ([row(P.planted_base(ent, clock), 'base')] if kind == 'late_revision' else [])
                fp = os.path.join(tmp, name + '.parquet')
                pd.concat([real, pd.DataFrame(add).astype(real.dtypes.to_dict())], ignore_index=True).to_parquet(fp, index=False)
                c2 = json.loads(json.dumps(cat))
                for d in c2['datasets']:
                    if d['name'] == name: d['path'] = fp; d.pop('lane_root', None)
                json.dump(c2, open(os.path.join(rd, 'catalog.json'), 'w'))
                for m in ('load', 'visible'):
                    sys.modules.pop(m, None)
                sys.path.insert(0, rd)
                try:
                    L = importlib.import_module('load'); V = importlib.import_module('visible')
                    if not filt:
                        V.visible = lambda name_, df, t_, pivot=True, **_kw: df
                    d = L.load(name, asof=t)
                    if filt and real_late is None:
                        rr = d[~d[pk].astype(str).str.contains('__planted__')]
                        real_late = int((pd.to_datetime(rr[ac], utc=True, unit=src.get('avail_unit') or None) > t).sum())
                finally:
                    sys.path.remove(rd)
                    for m in ('load', 'visible'):
                        sys.modules.pop(m, None)
                pl = d[d[pk].astype(str).str.contains('__planted__')]
                served[filt] = bool((pl[mc] == PQ_MARK[kind]).any())
        results.append((plant, served[True], served[False]))
    rc = P.gate_c(name, 'file', clock, results, **kw)
    rc['real_rows_after_clock_served'] = real_late
    rc_path = os.path.join(a.out, a.book, f'c-file-{name}.json')
    json.dump(rc, open(rc_path, 'w'), indent=1)
    ok = rc['verdict'] == 'pass' and real_late == 0
    print(f"gate c file {name}: {rc['verdict']} (served {rc['served']}, control red {rc['control']['turned_red']}, "
          f"real rows after clock served {real_late}) {[(p['kind'], p['served'], p['served_off']) for p in rc['planted']]}")
    return ok


FILE_TWINS = {'stock_day_aggs_unadj_pit_v1': 'rows', 'split_factors_pit_v1': 'splits'}
DIV = {'future': 2.0, 'late_visible': 3.0, 'late_revision': 7.0}   # primes: a leaked split shows in split_factor
PX = {'future': 1.11, 'late_visible': 2.22, 'late_revision': 3.33, 'base': 4.44}


def _et_date(ns_):
    import pandas as pd
    return pd.Timestamp(int(ns_), tz='UTC').tz_convert('America/New_York').strftime('%Y-%m-%d')


def file_door_c(a, clock, kw, P, E):
    """Gate (c) through the file door for one book read; one receipt per twin it touches."""
    import importlib, pandas as pd
    cat = json.load(open(os.path.join(REG, 'catalog.json')))
    ents = {d['name']: d for d in cat['datasets']}
    t = pd.Timestamp(clock, tz='UTC')
    ok = True
    for twin, what in FILE_TWINS.items():
        ent = {'name': twin, 'planted_future': {'key': {'ticker': 'SPY'}}}
        plants = {k: P.planted_row(ent, clock, kind=k, seq=-1 - i) for i, k in enumerate(P.KINDS)}
        results = []
        for kind, plant in plants.items():
            served = {}
            for filt in (True, False):
                with tempfile.TemporaryDirectory(prefix='gates_r0_file_') as tmp:
                    rd = os.path.join(tmp, 'reg'); os.makedirs(rd)
                    for f in ('load.py', 'visible.py'):
                        shutil.copy(os.path.join(REG, f), rd)
                    c2 = json.loads(json.dumps(cat))
                    for d in c2['datasets']:
                        if d['name'] in FILE_TWINS:
                            d['path'] = os.path.join(tmp, d['name'] + ('' if d['name'] == 'stock_day_aggs_unadj_pit_v1' else '.parquet'))
                    json.dump(c2, open(os.path.join(rd, 'catalog.json'), 'w'))
                    # the scratch twins: the real 2026 rows / all real splits, plus this kind's plant in `twin` only
                    sd = os.path.join(tmp, 'stock_day_aggs_unadj_pit_v1'); os.makedirs(sd)
                    shutil.copy(os.path.join(ents['stock_day_aggs_unadj_pit_v1']['path'], '2026.parquet'), sd)
                    sp = pd.read_parquet(ents['split_factors_pit_v1']['path'])
                    if what == 'rows':
                        r0 = pd.read_parquet(os.path.join(sd, '2026.parquet')).iloc[:0]
                        add = [dict(date=_et_date(plant.event_time), ticker='SPY', o=PX[kind], h=PX[kind], l=PX[kind],
                                    c=PX[kind], v=1.0, transactions=1, available_utc=plant.visible_at,
                                    publish_utc=plant.visible_at, visible_utc=plant.visible_at)]   # 12-06: pit_v1 gained publish/visible_utc (11-26)
                        if kind == 'late_revision':
                            b = P.planted_base(ent, clock)
                            add.append(dict(add[0], o=PX['base'], h=PX['base'], l=PX['base'], c=PX['base'], available_utc=b.visible_at,
                                            publish_utc=b.visible_at, visible_utc=b.visible_at))
                        pd.concat([r0, pd.DataFrame(add)]).astype(r0.dtypes.to_dict()).to_parquet(os.path.join(sd, 'zz_plant.parquet'), index=False)
                    else:
                        add = [dict(ticker='SPY', ex_date=_et_date(plant.event_time), split_from=1.0, split_to=DIV[kind],
                                    price_divisor=DIV[kind], available_utc=plant.visible_at)]
                        if kind == 'late_revision':
                            b = P.planted_base(ent, clock)
                            add.append(dict(add[0], split_to=5.0, price_divisor=5.0, available_utc=b.visible_at))
                        sp = pd.concat([sp, pd.DataFrame(add)], ignore_index=True)
                    sp.to_parquet(os.path.join(tmp, 'split_factors_pit_v1.parquet'), index=False)
                    for m in ('load', 'visible'):
                        sys.modules.pop(m, None)
                    sys.path.insert(0, rd)
                    try:
                        L = importlib.import_module('load'); V = importlib.import_module('visible')
                        if not filt:
                            V.visible = lambda name, df, t_, pivot=True, **_kw: df
                        d = L.load(a.read, cols=['date', 'ticker', 'c', 'c_adj', 'split_factor'], filters=[('ticker', '=', 'SPY')], asof=t)
                    finally:
                        sys.path.remove(rd)
                        for m in ('load', 'visible'):
                            sys.modules.pop(m, None)
                    if what == 'rows':
                        served[filt] = bool((d['c'].round(2) == PX[kind]).any())
                    else:
                        f = d['split_factor'].fillna(1.0)
                        served[filt] = bool(((f % DIV[kind]).abs() < 1e-9).any() & (f > 1).any())
            results.append((plant, served[True], served[False]))
        rc = P.gate_c(twin, 'file', clock, results, **kw)
        rc_path = os.path.join(a.out, a.book, f'c-file-{twin}.json')
        json.dump(rc, open(rc_path, 'w'), indent=1)
        print(f"gate c file {a.read} -> {twin}: {rc['verdict']} (served {rc['served']}, control red {rc['control']['turned_red']}) {[(p['kind'], p['served'], p['served_off']) for p in rc['planted']]}")
        ok &= rc['verdict'] == 'pass'
    return ok


_READ = """
import json, sys, pandas as pd
sys.path.insert(0, %r)
import load as L
try:
    d = L.load('stock_day_aggs_adj', cols=['date', 'ticker', 'c_adj'], filters=[('ticker', '=', %r)], asof=pd.Timestamp(%r))
    out = {'rows': len(d), 'first': str(d.date.min())[:10] if len(d) else None, 'reads': L.READS}
except Exception as x:
    out = {'raised': f'{type(x).__name__}: {x}'[:300]}
print(json.dumps(out, default=str))
"""


def _read(env, ticker, clock_iso):
    e = {**os.environ, **env}
    r = subprocess.run([sys.executable, '-c', _READ % (REG, ticker, clock_iso)], capture_output=True, text=True, env=e, timeout=600)
    return json.loads(r.stdout.strip().splitlines()[-1]) if r.stdout.strip() else {'raised': r.stderr[-300:]}


def licence_controls(a, kw):
    """The reviewer's four licence-path controls for the file door (quantum-reviewer 11-21 08:41Z), one receipt each:
    honest arm must serve the licensed history; fault arm must clamp (first row on/after pit_from) and never raise."""
    repo, _, commit = a.licences.partition('@')
    clock_iso = a.clock
    base = {'REGISTRY_REPLAY_BOOK': a.book_id, 'REGISTRY_REPLAY_BOOK_COMMIT': a.book_commit, 'REGISTRY_LICENCES': a.licences, 'QF_PIPELINE': os.path.join(a.qf, 'crates/qf-data/pipeline')}
    pf = '2026-11-14'
    clamped = lambda o: 'raised' not in o and o['first'] is not None and o['first'] >= pf          # noqa: E731
    full = lambda o, frm: 'raised' not in o and o['first'] is not None and o['first'] <= frm and o['first'] >= frm[:4]  # noqa: E731
    ok = True
    with tempfile.TemporaryDirectory(prefix='gates_r0_lic_') as tmp:
        ld = os.path.join(tmp, 'lic'); os.makedirs(ld)
        for n in FILE_TWINS:
            open(os.path.join(ld, n + '.json'), 'w').write(subprocess.run(['git', '-C', repo, 'show', f'{commit}:licences/{n}.json'], capture_output=True, text=True, check=True).stdout)
        def variant(tag, mut):
            d = os.path.join(tmp, tag); shutil.copytree(ld, d)
            for n in FILE_TWINS:
                f = os.path.join(d, n + '.json'); lic = json.load(open(f)); mut(lic); json.dump(lic, open(f, 'w'), indent=1)
            return d
        reg = json.load(open(a.registry))
        for x in reg['datasets']:
            if x['name'] == 'stock_day_aggs_unadj_pit_v1':
                x['provenance']['producer'] += '.'          # a one-byte change to the entry
        sys.path.insert(0, os.path.join(a.qf, 'crates/qf-data/pipeline'))
        from qfdata.asof import registry as R
        reg['generation'] = R.generation(reg['datasets'])
        regp = os.path.join(tmp, 'registry_entry_changed.json'); json.dump(reg, open(regp, 'w'))
        bad = os.path.join(tmp, 'garbage'); os.makedirs(bad)
        for n in FILE_TWINS:
            open(os.path.join(bad, n + '.json'), 'w').write('{not json')
        honest = _read(base, 'SPY', clock_iso)
        cases = [
            ('1a-entry-changed', 'one-byte change to the registry entry (provenance.producer + ".")', {'QF_REGISTRY_V0': regp}, clamped),
            ('1b-licence-sha-changed', "licence entry_sha256 with its last hex digit changed", {'REGISTRY_LICENCES': variant('sha', lambda l: l.update(entry_sha256=l['entry_sha256'][:-1] + ('0' if l['entry_sha256'][-1] != '0' else '1')))}, clamped),
            ('2-scope-from-2010', 'scope.from set to 2010-01-01', {'REGISTRY_LICENCES': variant('from', lambda l: l['scope'].update({'from': '2010-01-01'}))}, lambda o: 'raised' not in o and o['first'] is not None and '2010-01-01' <= o['first'] < '2010-01-08'),
            ('3-other-book', 'REGISTRY_REPLAY_BOOK=other-book', {'REGISTRY_REPLAY_BOOK': 'other-book'}, clamped),
            ('5a-other-book-commit', 'REGISTRY_REPLAY_BOOK_COMMIT=tradedesk 07de671e48 (an earlier book commit)', {'REGISTRY_REPLAY_BOOK_COMMIT': 'tradedesk 07de671e48'}, clamped),
            ('5b-book-commit-unknown', 'REGISTRY_REPLAY_BOOK_COMMIT empty (the door does not know it)', {'REGISTRY_REPLAY_BOOK_COMMIT': ''}, clamped),
            ('4a-missing-commit', 'REGISTRY_LICENCES=<repo>@0000000 (no such commit)', {'REGISTRY_LICENCES': repo + '@0000000'}, clamped),
            ('4b-unreadable-licence', 'licence files are not JSON', {'REGISTRY_LICENCES': bad}, clamped),
        ]
        dirhonest = _read({**base, 'REGISTRY_LICENCES': ld}, 'SPY', clock_iso)   # the plain-directory arm, unmodified, must serve
        for tag, fault, env, want in cases:
            o = _read({**base, **env}, 'SPY', clock_iso)
            arm_ok = full(honest, '2003-09-10') and (full(dirhonest, '2003-09-10') if 'REGISTRY_LICENCES' in env and '@' not in env['REGISTRY_LICENCES'] else True)
            red = want(o)
            verdict = 'void' if not arm_ok else ('pass' if red else 'fail')
            rc = {'receipt_version': 0, 'gate': 'f-licence', 'control': tag, 'book': a.book, 'door': 'file', 'read': "load('stock_day_aggs_adj', ticker SPY)",
                  'clock': clock_iso, 'licences': a.licences, 'commit': kw['commit'], 'made_by': 'massive',
                  'made_at': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
                  'honest': {k: honest.get(k) for k in ('rows', 'first', 'raised')}, 'honest_reads': honest.get('reads'),
                  'fault': fault, 'faulted': {k: o.get(k) for k in ('rows', 'first', 'raised')}, 'faulted_reads': o.get('reads'),
                  'verdict': verdict}
            json.dump(rc, open(os.path.join(a.out, a.book, f'f-licence-{tag}.json'), 'w'), indent=1, default=str)
            print(f"{tag}: {verdict}  honest first {honest.get('first')}  faulted first {o.get('first')} {o.get('raised', '')}")
            ok &= verdict == 'pass'
    return ok


if __name__ == '__main__':
    main()
