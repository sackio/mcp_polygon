#!/usr/bin/env python3
"""book_specs: per-book bar spec ids from the intake desk files -> intake/_status/_BOOK_SPECS.tsv
(label, spec_id, kind bar|surface|raw, first_date, last_date, desk_file, book_label_raw). Read by quantum-engine's per-book replay passes (11-18).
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
                out[k] = (min(first, prev[0]) if prev else first, os.path.basename(f), lab)
p = H + '/intake/_status/_BOOK_SPECS.tsv'
with open(p + '.tmp', 'w') as fh:
    fh.write('label\tspec_id\tkind\tfirst_date\tlast_date\tdesk_file\tbook_label_raw\n')
    for (lab, s), (first, f, raw) in sorted(out.items()): fh.write(f'{lab}\t{s}\t{kind(s)}\t{first}\t{last}\t{f}\t{raw}\n')
os.replace(p + '.tmp', p)
p2 = H + '/intake/_status/_BOOK_SPECS_UNPARSED.tsv'
open(p2, 'w').write('desk_file\tbook_label\tspec_cell\n' + ''.join('\t'.join(b) + '\n' for b in bad))
print(f'unparsed cells skipped: {len(bad)} -> {p2}')
print(f'{len(out)} (label, spec) rows, {len({k[0] for k in out})} books -> {p}')
