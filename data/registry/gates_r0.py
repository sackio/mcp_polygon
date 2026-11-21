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
    p.add_argument('--dataset', action='append')
    p.add_argument('--clock', default='2026-11-19T12:00:00-05:00')
    p.add_argument('--ask-days', type=int, default=365, help='the book asks this many days before the clock')
    p.add_argument('--registry', default=os.path.join(REG, 'registry_v0.json'))
    p.add_argument('--store', default=os.environ.get('QF_ASOF_STORE', '/mnt/store/zquantum/qf-data/asof'))
    p.add_argument('--qf', default=QF)
    p.add_argument('--door', default='lookup', choices=('lookup', 'file'))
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
                                    c=PX[kind], v=1.0, transactions=1, available_utc=plant.visible_at)]
                        if kind == 'late_revision':
                            b = P.planted_base(ent, clock)
                            add.append(dict(add[0], o=PX['base'], h=PX['base'], l=PX['base'], c=PX['base'], available_utc=b.visible_at))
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
                            V.visible = lambda name, df, t_, pivot=True: df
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


if __name__ == '__main__':
    main()
