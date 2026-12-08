"""ONE generic gate for every registry entry (12-08, Ben 19:00Z conformance; navigator 1d4f7b5d + dad4afcf; plan:P20). No dataset is named.
Per entry with mode=reference and storage (event/derived entries have their own engine tests):
  1. read through the books' path -- load(name, asof=t) for a catalogued entry, asof.resolve_index for a capture-only one -- at t = pit_from (else the first known date)
     + 30 d, 17:00 ET; every row returned must be visible at or before t (visible.visible_at). A refusal is recorded with its reason; it
     fails only for an entry that declares replay with a pit_from (the registry promised an answer).
  2. planted future: the entry's own rule columns (and every other date column) of one row set to 2099; the rule must never show it.
  3. capture freshness: for storage snapshots, the newest capture must be at least as new as the bytes (catalog mtime); a moved entry
     (argv --moved <entries_to_sign.tsv>) with a stale capture FAILS (publish writes the capture in the same step).
Reads project key + rule + event-time columns only. Output: one TSV row per entry to argv --out (default stdout); exit 1 on any FAIL.
Usage: test_generic_gate.py [--registry R] [--moved TSV] [--out TSV] [--only a,b]"""
import os, sys, json, csv, argparse, traceback, datetime as _dt, pandas as pd
H = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path.insert(0, H)
import load, visible, asof
ap = argparse.ArgumentParser(); ap.add_argument('--registry', default=f'{H}/registry_v0.json'); ap.add_argument('--moved'); ap.add_argument('--out')
ap.add_argument('--only'); ap.add_argument('--window-days', type=int, help='read only period_col >= t - N days (tables too big to read whole: stock_day_aggs_unadj 50M rows OOMKilled at 12Gi)'); a = ap.parse_args()
RD = os.path.join(os.path.dirname(H), 'refdata')
reg = json.load(open(a.registry)); cat = {d['name']: d for d in json.load(open(f'{H}/catalog.json'))['datasets']}
idx = {r['id']: r for r in csv.DictReader(open(f'{RD}/_asof_index/_ids.tsv'), delimiter='\t')}
moved = {r['name'] for r in csv.DictReader(open(a.moved), delimiter='\t')} if a.moved else set()
only = set(a.only.split(',')) if a.only else None
NOW = pd.Timestamp.now(tz='America/New_York').strftime('%Y-%m-%d %H:%M')
out = open(a.out, 'w') if a.out else sys.stdout; w = csv.writer(out, delimiter='\t', lineterminator='\n')
w.writerow(['name', 'verdict', 't', 'rows_at_t', 'newest_visible', 'planted_visible', 'capture', 'note'])
def plant(n, d):
    pf = d.iloc[[0]].copy(); rl = visible.rule(n); rc = set()
    for k in ('avail_col', 'period_col'):
        v = rl.get(k); rc |= set(v if isinstance(v, list) else [v] if v else [])
    for c in pf.columns:
        if pd.api.types.is_datetime64_any_dtype(pf[c]): pf[c] = pd.Timestamp('2099-01-01', tz=pf[c].dt.tz) if getattr(pf[c].dt, 'tz', None) else pd.Timestamp('2099-01-01')
        elif c in rc and pd.api.types.is_integer_dtype(pf[c]): pf[c] = pd.Timestamp('2099-01-01', tz='UTC').value // {'s': 10**9, 'ms': 10**6, 'us': 10**3}.get(rl.get('avail_unit') or 'ns', 1)   # epoch-ns stamp (benzinga_news_ticker_ts published_at): a string here mixed tz-aware with naive
        elif isinstance(pf[c].iloc[0], _dt.date) and (c in rc or c in ('date', 'tradeDate') or c.endswith('_date')): pf[c] = _dt.date(2099, 1, 1)   # pyarrow date32 -> datetime.date objects: a 'Z' string here mixed tz-aware with naive (symphony_ticker_v1)
        elif c in rc or c in ('date', 'tradeDate') or c.endswith('_date'): pf[c] = '2099-01-01T00:00:00Z' if c in rc else '2099-01-01'
    return len(visible.visible(n, pd.concat([d, pf], ignore_index=True), NOW, pivot=False)) > len(visible.visible(n, d, NOW, pivot=False))
bad = 0
for e in reg['datasets']:
    n = e['name']
    if only and n not in only: continue
    if e.get('mode') != 'reference' or not e.get('storage'): continue
    st, sc = e['stamping'], e.get('schema') or {}; ix = idx.get(n, {})
    start = e.get('pit_from') or (ix.get('first_known_at') or '')[:10]
    promised = 'replay' in e['modes'] and bool(e.get('pit_from')) and e['pit_from'] <= NOW[:10]   # a pit_from after now promises nothing yet: a refusal today is correct
    if not start: w.writerow([n, 'FAIL' if promised else 'refused', '', '', '', '', '', 'no pit_from and not indexed: ' + (ix.get('reason') or '')]); bad += promised; continue
    t = (pd.Timestamp(start) + pd.Timedelta(days=30)).normalize() + pd.Timedelta(hours=17); t = min(t, pd.Timestamp(NOW)); ta = pd.Timestamp(t, tz='America/New_York')
    cols = [c for c in dict.fromkeys([*e['key'], e['event_time_col'], *[x for k in ('avail_col', 'period_col') for x in ([st.get(k)] if isinstance(st.get(k), str) else st.get(k) or [])],
                                       *(st.get('latest_per') or [])]) if c and c in sc] or None
    cap = ''
    try:
        if e['storage']['format'] == 'snapshots':
            cf = f"{e['storage']['location']}/_captures.tsv"
            if not os.path.exists(cf):   # store placed, nothing captured yet: the resolver must refuse every read
                r = asof.resolve_index(n, ta.isoformat()); ok = not r.get('path') and not promised; bad += not ok
                w.writerow([n, 'refused' if ok else 'FAIL', t, '', '', '', 'no captures yet', f"resolve_index: {r.get('reason') or r.get('path')}"]); out.flush(); continue
            cl = pd.read_csv(cf, sep='\t', header=None).iloc[-1]; ct = cl.iloc[0]; mt = cat.get(n, {}).get('mtime')
            stale = bool(mt) and pd.Timestamp(mt, tz='America/New_York') > pd.Timestamp(ct).tz_convert('America/New_York') + pd.Timedelta(minutes=1)
            if stale and len(cl) > 2 and os.path.isfile(cat[n].get('path') or ''):   # newer mtime, same bytes (a rewrite that changed nothing)
                import hashlib; hh = hashlib.sha256()               # is not stale: snapshot_inplace writes captures on sha change only
                with open(cat[n]['path'], 'rb') as fh:
                    for b in iter(lambda: fh.read(1 << 22), b''): hh.update(b)
                stale = hh.hexdigest() != str(cl.iloc[2])
            cap = f'stale (bytes {mt} > capture {ct})' if stale else f'fresh ({ct})'
            if stale and n in moved: w.writerow([n, 'FAIL', t, '', '', '', cap, 'moved in this gen but its newest capture predates the bytes']); bad += 1; continue
        if n not in cat:   # capture-only entry (a captured file, any format): the books read it through the capture resolver. Gate the
            # resolver: the capture served at t is known by t, and a read before the first capture refuses (the negative control).
            r = asof.resolve_index(n, ta.isoformat()); fk = ix.get('first_known_at')
            if not r.get('path'):
                ok = not promised; w.writerow([n, 'refused' if ok else 'FAIL', t, '', '', '', cap, f"resolve_index: {r.get('reason')}"]); bad += not ok; continue
            ka = pd.Timestamp(r.get('known_at')); ka = ka.tz_localize('UTC') if ka.tz is None else ka
            pre = asof.resolve_index(n, (pd.Timestamp(fk) - pd.Timedelta(days=1)).isoformat()) if fk else {}
            early = ka > ta.tz_convert('UTC'); leak = bool(pre.get('path'))
            v = 'FAIL' if early or leak else 'PASS'; bad += v == 'FAIL'
            w.writerow([n, v, t, 'capture', ka, leak, cap, 'resolve_index' + ('; capture known after t' if early else '') + ('; read before first capture answered' if leak else '')]); out.flush(); continue
        if (e.get('stamping') or {}).get('asof_basis') == 'file':   # file-level rule: visibility is per FILE (visible.visible_file), not per row.
            import glob as _g, re as _re                               # Gate: every file's visible time >= its path date at the rule's HH:MM ET,
            loc = e['storage']['location'].rstrip('/'); pat = e['storage'].get('glob') or '*'   # >= its mtime where max_mtime_from applies,
            fs = sorted(_g.glob(f"{loc}/{_re.sub(r'YYYY-MM-DD|YYYYMMDD', '*', pat)}"))       # and a planted 2099 path is invisible now.
            fr = (e.get('stamping') or {}).get('file_rule') or {}; hh_, mm_ = map(int, str(fr.get('at', '00:00')).split(':')); bad_f = []
            for f in fs:
                v = visible.visible_file(n, f); m_ = _re.search(r'(\d{4})-?(\d{2})-?(\d{2})(?!\d)', os.path.basename(f))
                d0 = pd.Timestamp(f'{m_.group(1)}-{m_.group(2)}-{m_.group(3)}'); d0 = d0 + pd.offsets.BDay(int(fr['bdays'])) if fr.get('bdays') else d0   # BDay(0) would roll a weekend date
                if v < (d0 + pd.Timedelta(hours=hh_, minutes=mm_)).tz_localize('America/New_York').tz_convert('UTC') and not fr.get('or_mtime'): bad_f.append(os.path.basename(f))
                if fr.get('max_mtime_from') and d0 >= pd.Timestamp(fr['max_mtime_from']) and v < pd.Timestamp(os.path.getmtime(f), unit='s', tz='UTC'): bad_f.append(os.path.basename(f) + '(mtime)')
            pl = visible.visible_file(n, f"{loc}/{_re.sub(r'YYYY-MM-DD', '2099-01-02', _re.sub(r'YYYYMMDD', '20990102', pat))}")
            vis_t = sum(visible.visible_file(n, f) <= ta.tz_convert('UTC') for f in fs); leak = pl <= pd.Timestamp.now(tz='UTC')
            v_ = 'FAIL' if bad_f or leak or not fs else 'PASS'; bad += v_ == 'FAIL'
            w.writerow([n, v_, t, f'files {len(fs)}, visible at t {vis_t}', '', leak, cap, f"visible_file per file; early: {bad_f[:5]}"]); out.flush(); continue
        pc = st.get('period_col') if isinstance(st.get('period_col'), str) else None
        flt = [(pc, '>=', (t - pd.Timedelta(days=a.window_days)).strftime('%Y-%m-%d'))] if a.window_days and pc and str(sc.get(pc, '')) in ('string', 'date') else None
        def read(at): return load.load(n, cols=cols, filters=flt, asof=str(at)), 'load' + (f' window {pc}>={flt[0][2]}' if flt else '')
        try: d, via = read(t)
        except Exception as x:
            ok = not promised; w.writerow([n, 'refused' if ok else 'FAIL', t, '', '', '', cap, f'{type(x).__name__}: {str(x)[:160]}']); bad += not ok; continue
        lf = visible.rule(n).get('long_format')
        if lf and lf.get('field') not in d.columns:   # load pivoted the long rows: stamps are gone, so gate the rule on the unpivoted rows
            raw = load.load(n); d = visible.visible(n, raw, str(ta), pivot=False); via = 'visible(long rows)'
            def read(at): return raw, 'raw'
        va = visible.visible_at(n, d) if len(d) else pd.Series(dtype='datetime64[ns, UTC]')
        early = int((va > ta.tz_convert('UTC')).sum()) if len(va) else 0
        dn = d.iloc[:5000] if len(d) else read(NOW)[0].iloc[:5000]   # the planted row needs only real-shaped rows: a full-history read at NOW
        leak = plant(n, dn) if len(dn) else False                    # OOMKilled stock_day_aggs_unadj(_pit_v1) at 12Gi (12-08)
        v = 'FAIL' if early or leak else 'PASS'; bad += v == 'FAIL'
        w.writerow([n, v, t, len(d), va.max() if len(va) else '', leak, cap, via + (f'; {early} rows visible after t' if early else '')])
    except Exception as x:
        w.writerow([n, 'ERROR', t, '', '', '', cap, f'{type(x).__name__}: {str(x)[:200]}']); bad += 1; traceback.print_exc()
    out.flush()
print('PASS' if not bad else f'FAIL {bad}', file=sys.stderr); sys.exit(1 if bad else 0)
