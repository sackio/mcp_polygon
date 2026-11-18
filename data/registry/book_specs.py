#!/usr/bin/env python3
"""book_specs: per-book bar spec ids from the intake desk files -> intake/_status/_BOOK_SPECS.tsv
(label, spec_id, kind bar|surface|raw|desk-module (intake replay=desk-module: signal ids replayed by the desk's own module, not engine), first_date, last_date, desk_file, book_label_raw). Read by quantum-engine's per-book replay passes (11-18).
first_date = the row's history_since when it is a date, else 2024-01-02 (DEFAULT_FIRST); last_date = yesterday ET.
A spec cell may hold several ids separated by ',' or ';'. Rows without spec_id are not listed (no bars registered)."""
import csv, glob, os, re, datetime as dt
from zoneinfo import ZoneInfo
H = os.path.dirname(os.path.abspath(__file__)); DEFAULT_FIRST = '2024-01-02'
last = (dt.datetime.now(ZoneInfo('America/New_York')).date() - dt.timedelta(days=1)).isoformat()
out = {}; bad = []
RAW = {'tape', 'quote', 'quotes', 'trade', 'trades', 'nbbo', 'desk', 'bars', 'minute'}


def kind(sp):
    if ':' in sp: return 'surface'
    return 'raw' if sp.lower() in RAW else 'bar'


TOK = re.compile(r'^[A-Za-z0-9_.:-]+$')


def split_top(x):  # split on , or ; outside parentheses (cells carry notes like "x (y, SUSPENDED)")
    o, d, cur = [], 0, ''
    for ch in x or '':
        d += (ch == '(') - (ch == ')')
        if ch in ',;' and d == 0: o.append(cur); cur = ''
        else: cur += ch
    return [re.sub(r'\s*\(.*$', '', c).strip() for c in o + [cur] if c.strip()]
for f in sorted(glob.glob(H + '/intake/*.tsv')):
    if os.path.basename(f).startswith('_'): continue
    for r in csv.DictReader(open(f), delimiter='\t'):
        sp = [s for s in split_top(r.get('spec_id')) if s != '-']
        if not sp: continue
        hs = (r.get('history_since') or '').strip()[:10]
        first = hs if re.fullmatch(r'\d{4}-\d{2}-\d{2}', hs) else DEFAULT_FIRST
        for lab in split_top(r.get('book_label')):
            for s in sp:
                if not (TOK.match(lab.split()[0]) and TOK.match(s)): bad.append((os.path.basename(f), lab, s)); continue
                k = (lab.split()[0], s); prev = out.get(k)
                out[k] = (min(first, prev[0]) if prev else first, os.path.basename(f), lab, (r.get('replay') or '').strip())
p = H + '/intake/_status/_BOOK_SPECS.tsv'
with open(p + '.tmp', 'w') as fh:
    fh.write('label\tspec_id\tkind\tfirst_date\tlast_date\tdesk_file\tbook_label_raw\n')
    for (lab, s), (first, f, raw, rp) in sorted(out.items()): fh.write(f'{lab}\t{s}\t{"desk-module" if rp == "desk-module" else kind(s)}\t{first}\t{last}\t{f}\t{raw}\n')
os.replace(p + '.tmp', p)
p2 = H + '/intake/_status/_BOOK_SPECS_UNPARSED.tsv'
open(p2, 'w').write('desk_file\tbook_label\tspec_cell\n' + ''.join('\t'.join(b) + '\n' for b in bad))
print(f'unparsed cells skipped: {len(bad)} -> {p2}')
print(f'{len(out)} (label, spec) rows, {len({k[0] for k in out})} books -> {p}')

# ---- per-book universes (quantum-engine 11-18): books whose intake rows read a universe dataset -> _BOOK_UNIVERSES.tsv
# (label, universe, path, desk_file): universe = intake `universe` column (dataset_id or literal list), else [A,B] in a
# path cell (path='tickers'), else a universe dataset the row reads. path: catalog path | tickers (literal list) | file (desk file
# template, read per day) | rule (prose screen, e.g. 'CS, close >= $5': engine must implement or treat as full market). Books not listed = no declared universe (engine: full market).
import json
cat = {e['name'].rstrip('/'): e for e in json.load(open(H + '/catalog.json'))['datasets']}
uni = {}
for f in sorted(glob.glob(H + '/intake/_status/*.tsv')) + sorted(glob.glob(H + '/intake/*.tsv')):   # status copies carry dataset_id; desk files carry a fresh universe
    if os.path.basename(f).startswith('_'): continue
    for r in csv.DictReader(open(f), delimiter='\t'):
        d = (r.get('dataset_id') or '').rstrip('/')
        u = (r.get('universe') or '').strip()   # explicit column: a dataset_id or a literal ticker list "SPY,QQQ"
        br = []   # fixed lists in path cells: [SPY,QQQ] or [SPY; date,c_adj] (tickers before ';'); [S&P 500 members; ...] -> sp_index_constituents
        for b in re.findall(r'\[([^\];]+)', r.get('path') or ''):
            tk = [x.strip() for x in b.split(',')]
            if all(re.fullmatch(r'[A-Z][A-Z0-9.^-]{0,9}', x) for x in tk): br += tk
            elif re.search(r'S&P 500', b): u = u or 'sp_index_constituents'
        ents = []
        if u: ents.append((u, cat.get(u, {}).get('path') or ('tickers' if re.fullmatch(r'[A-Z][A-Z0-9.^-]{0,9}(\s*,\s*[A-Z][A-Z0-9.^-]{0,9})*', u) else 'file' if '/' in u else 'rule')))
        elif br: ents.append((','.join(sorted(set(br))), 'tickers'))
        elif re.search(r'universe|constituents', d, re.I): ents.append((d, cat.get(d, {}).get('path') or r.get('path') or ''))
        for lab in split_top(r.get('book_label')):
            l0 = lab.split()[0]
            if TOK.match(l0) and re.search(r'\d', l0):
                for un, pth in ents: uni[(l0, un)] = (pth, os.path.basename(f))
pu = H + '/intake/_status/_BOOK_UNIVERSES.tsv'
with open(pu + '.tmp', 'w') as fh:
    fh.write('label\tuniverse\tpath\tdesk_file\n')
    for (l0, d), (pth, f) in sorted(uni.items()): fh.write(f'{l0}\t{d}\t{pth}\t{f}\n')
os.replace(pu + '.tmp', pu)
print(f'{len(uni)} (label, universe) rows, {len({k[0] for k in uni})} books -> {pu}')
