#!/usr/bin/env python3
"""capture_entries: registry_v0 entries for every captured in-place input in asof_inputs.tsv (quantum-navigator 11-29 46c3afcd,
massive/pa1, tradedesk/p1i2, plan:P1). Before this, registry-check refused every book that declared one of them (NoPublisher).

Class rule (one quantum-reviewer signature covers capture-only entries): the served object is the newest capture under
refdata/_snapshots/<name>/ whose capture_at <= t (asof.resolve, writer snapshot_inplace.py). A capture cannot predate its own
write, so the class is PIT by construction. pit_from = the first capture's date; a sim before it is refused.
  tabular (parquet, jsonl, csv, tsv): schema = the newest capture's columns + capture_at (timestamp_ns_utc) + _row (int64,
    row ordinal within the capture), both supplied by the resolver; key [capture_at, _row].
  whole-file (json, txt, pkl, yaml, npz, gz): schema {_file: bytes, capture_at}; key [capture_at].
A known_at_rule that starts 'NOT as-of' (restated content) exports live-only, pit_from null, revisions unconfirmed.
Row-level subset: when the intake known_at_rule names a column of the capture, file_rule.row_avail_col carries it. That is a
row-level claim (the column must be written at or before capture_at), so each such entry needs its own reviewer check with a
RED case; they are listed in capture_v0_rowavail.tsv. Names with no capture yet are listed in capture_v0_excluded.tsv.
Usage: capture_entries.py [--out DIR]   writes DIR/capture_v0.json (+ the two tsv); default DIR = this directory."""
import argparse, csv, json, os, re, sys

REG = os.path.dirname(os.path.abspath(__file__))
SNAP = os.path.join(os.path.dirname(REG), 'refdata', '_snapshots')
TAB = {'.parquet', '.jsonl', '.csv', '.tsv'}
PA = {'double': 'float64', 'float': 'float32', 'large_string': 'string', 'date32[day]': 'date', 'bool': 'bool'}


def captures(name):
    p = os.path.join(SNAP, name, '_captures.tsv')
    if not os.path.exists(p): return []
    return [l.rstrip('\n').split('\t') for l in open(p) if l[:2] == '20']


def pa_type(t):
    t = str(t)
    if t.startswith('timestamp'): return 'timestamp_ns_utc' if 'tz=' in t else 'timestamp_ns'
    return PA.get(t, t)


def py_type(v):
    if isinstance(v, bool): return 'bool'
    if isinstance(v, int): return 'int64'
    if isinstance(v, float): return 'float64'
    if isinstance(v, str): return 'string'
    return 'json'


def columns(path, ext):
    if ext == '.parquet':
        import pyarrow.parquet as pq
        return {f.name: pa_type(f.type) for f in pq.read_schema(path)}
    if ext == '.jsonl':
        cols = {}
        with open(path, errors='replace') as f:
            for i, l in enumerate(f):
                if i >= 500: break
                try: o = json.loads(l)
                except ValueError: continue
                if isinstance(o, dict):
                    for k, v in o.items():
                        if v is not None: cols.setdefault(k, py_type(v))
                        else: cols.setdefault(k, 'json')
        return cols
    with open(path, errors='replace', newline='') as f:
        h = next(csv.reader(f, delimiter='\t' if ext == '.tsv' else ','), [])
    return {c: 'string' for c in h if c}


TIMELIKE = ('timestamp', 'date', 'string', 'int64')   # int64: epoch columns (bar_end_ns, ms keys)
OFFSET = re.compile(r'^\W{0,3}(D\s*[+-]\s*\d|\+\s*(lag|\d)|lag\b|next (session|trading|business)|at \d{1,2}:\d{2}|\d{1,2}:\d{2})', re.I)


# per-name corrections where the rule text defeats the parser (checked by hand 11-29); None = capture-only
ROW_OVERRIDE = {'medallion_data_spreads_1545_parquet': None}   # 'row date D known at D 15:45 ET': an offset, not a bare column


def row_col(rule, cols):
    """the column a known_at_rule states rows are knowable at, if the capture has it. Only an explicit claim counts
    ('use column <col>', 'known at <col>', '<col> <= sim', 'iff <col>', 'row: <col> column', 'line <col>'), the column must be
    time-like, and a column followed by an offset or a clock time (date + lag 1 session, D+1 07:10) is not a bare column: that
    entry stays capture-only."""
    ok = lambda c: c in cols and c not in ('capture_at', '_row') and str(cols[c]).startswith(TIMELIKE)
    m = re.search(r'use column `?([A-Za-z0-9_]+)', rule)
    if m and ok(m.group(1)): return m.group(1)
    for c in sorted(cols, key=len, reverse=True):
        if not ok(c): continue
        w = re.escape(c)
        for x in re.finditer(rf'(known at|knowable at|usable iff|iff|available at|row: ?|line)\s+`?{w}`?(?![A-Za-z0-9_])|'
                             rf'(?<![A-Za-z0-9_]){w}`?(?=\s*(<=|column))', rule):
            nxt = rule[x.end():x.end() + 30]
            if OFFSET.search(nxt) or re.match(r'\s+(D\b|[A-Za-z_]+_at\b|' + '|'.join(map(re.escape, cols)) + r')', nxt): continue
            return c
    return None


def main():
    p = argparse.ArgumentParser(); p.add_argument('--out', default=REG); a = p.parse_args()
    rows = list(csv.DictReader(open(os.path.join(REG, 'asof_inputs.tsv')), delimiter='\t'))
    out, rowavail, excl = {}, [], []
    for r in rows:
        n = r['name']; cap = captures(n)
        if not cap: excl.append((n, 'no capture yet (no _captures.tsv rows)')); continue
        newest = os.path.join(SNAP, n, cap[-1][1]); ext = os.path.splitext(cap[-1][1])[1].lower()
        tab = ext in TAB
        try: cols = columns(newest, ext) if tab else {}
        except Exception as x: excl.append((n, f'schema unreadable: {type(x).__name__} {str(x)[:80]}')); continue
        if tab and not cols: excl.append((n, 'tabular capture with no columns')); continue
        rule = r.get('known_at_rule') or ''
        fr = {'kind': 'capture', 'captures': f'refdata/_snapshots/{n}/_captures.tsv', 'serve': 'newest capture_at <= t',
              'resolver': 'data/registry/asof.py', 'source_path': r['path']}
        notasof = bool(re.match(r'\s*NOT as-of', rule, re.I))   # writer says the content is restated: never admitted in replay
        rc = ROW_OVERRIDE[n] if n in ROW_OVERRIDE else (row_col(rule, cols) if tab and not notasof else None)
        if rc: fr['row_avail_col'] = rc; rowavail.append((n, rc, rule))
        schema = {**cols, 'capture_at': 'timestamp_ns_utc', '_row': 'int64'} if tab else {'_file': 'bytes', 'capture_at': 'timestamp_ns_utc'}
        key = ['capture_at', '_row'] if tab else ['capture_at']
        out[n] = {'name': n, 'publisher': 'massive', 'owner': r.get('owner') or 'massive', 'schema': schema, 'key': key,
                  'event_time_col': 'capture_at',
                  'stamping': {'asof_cadence': 'minute', 'avail_col': 'capture_at', 'file_rule': fr},
                  'frontier': {'kind': 'schedule', 'schedule': 'snapshot_inplace every 10 min; a capture per content change'},
                  'revisions': {'class': 'unconfirmed'} if notasof else {'class': 'versioned', 'from': cap[0][0][:10]},
                  'pit_from': None if notasof else cap[0][0][:10],
                  'provenance': {'kind': 'fact', 'producer': f"snapshot_inplace.py capture of {r['path']} (writer {r.get('owner') or '?'})"},
                  'planted_future': {'key': {k: '__planted__' for k in key}},
                  'stores': [{'store': 'longterm', 'retention_days': None}], 'modes': ['live'] if notasof else ['live', 'replay']}
    os.makedirs(a.out, exist_ok=True)
    tmp = os.path.join(a.out, 'capture_v0.json.tmp')
    json.dump({'_note': 'generated by capture_entries.py from asof_inputs.tsv + refdata/_snapshots; edit the generator, not this file',
               'datasets': out}, open(tmp, 'w'), indent=1, ensure_ascii=False)
    os.replace(tmp, os.path.join(a.out, 'capture_v0.json'))
    with open(os.path.join(a.out, 'capture_v0_rowavail.tsv'), 'w') as f:
        f.write('name\trow_avail_col\tknown_at_rule\n' + ''.join(f'{n}\t{c}\t{x}\n' for n, c, x in rowavail))
    with open(os.path.join(a.out, 'capture_v0_excluded.tsv'), 'w') as f:
        f.write('name\treason\n' + ''.join(f'{n}\t{x}\n' for n, x in excl))
    print(f'CAPTURE_V0 entries={len(out)} tabular={sum(1 for e in out.values() if "_row" in e["schema"])} '
          f'row_avail={len(rowavail)} excluded={len(excl)} of {len(rows)}')


if __name__ == '__main__':
    main()
