#!/usr/bin/env python3
"""writer_triage: every distinct desk-input writer named in intake/*.tsv -> books, desks, outputs, and a FIRST-PASS class by rule
(Ben #tradedesk 11-15 17:38: desks consume and request data, massive owns it). Classes:
  SOURCE      another central owner (massive, mind, quantum-data/lab, alpaca, apis, bellwether, vendor): no desk action
  BOOK-STATE  the book's own state/output: stays with the book
  RETIRE      a desk copy of a central file: repoint readers to the source, then delete (never before a verified replacement)
  PRODUCER    desk model fit/refit/scores/labels/signals: KEEP as a registered producer (must write versioned or be snapshotted)
  TAKEOVER    central/shared data built by a desk (universes, calendars, borrow/liquidity rules, cross-desk features): move to massive
  STATIC      one-time build with no writer: registered static
  REVIEW      no rule matched
Writes writers_triage.tsv (overrides in writers_override.tsv: writer<TAB>class<TAB>note win over the rule). Usage: writer_triage.py"""
import csv, glob, os, re
from collections import defaultdict
H = os.path.dirname(os.path.abspath(__file__)) + '/'
st = {}
for f in glob.glob(H + 'intake/_status/*.tsv'):
    for r in csv.DictReader(open(f), delimiter='\t'): st[r['path']] = r['class']
ov = {}
if os.path.exists(H + 'writers_override.tsv'):
    for l in open(H + 'writers_override.tsv').read().splitlines()[1:]:
        p = l.split('\t')
        if len(p) >= 2: ov[p[0]] = (p[1], p[2] if len(p) > 2 else '')
W = defaultdict(lambda: {'paths': set(), 'books': set(), 'desks': set(), 'classes': set()})
for f in sorted(glob.glob(H + 'intake/*.tsv')):
    d = os.path.basename(f)[:-4]
    if d.startswith('_'): continue
    for r in csv.DictReader(open(f), delimiter='\t'):
        w = re.sub(r'\s+', ' ', (r.get('writer') or '').strip())
        if not w: continue
        v = W[w]; v['paths'].add(r['path']); v['books'].add(r.get('book_label', '')); v['desks'].add(d); v['classes'].add(st.get(r['path'], '?'))
SRC = re.compile(r'\b(massive|polygon|benzinga|mind|quantum-data|quantum-lab|quantum-feed|qd-|alpaca|apis|bellwether|vendor|massive-loop|registry|refdata builder|sec\.gov|edgar|fred|cboe|finra|kalshi|polymarket)\b', re.I)
STATE = re.compile(r'the book itself|book state|\bthe book\b|book_[a-z0-9_]*\.py|its own state|position|ledger|fills|order', re.I)
COPY = re.compile(r'\bcopy of\b|\bcopied\b|mirror of|desk copy|snapshot of refdata', re.I)
PROD = re.compile(r'\b(model|fit|refit|train|training|score|scores|label|labels|signal|signals|candidate|weights|lgb|xgb|gpusearch|calibrat|ensemble|regime)\b', re.I)
TAKE = re.compile(r'\b(universe|calendar|borrow|liquidity|spread|holiday|sector|classification|constituents|dividend|split|earnings dates|fundamentals|panel|as-?filed|short interest|ftd|map)\b', re.I)
def rule(w, v):
    if w in ov: return ov[w]
    cl = v['classes']
    if COPY.search(w): return 'RETIRE', 'desk copy of a central file'
    if SRC.search(w) and not re.search(r'desk|thread-tradedesk|CronJob td-', w): return 'SOURCE', ''
    if cl <= {'BOOK-STATE'} or STATE.search(w): return 'BOOK-STATE', ''
    if TAKE.search(w + ' ' + ' '.join(v['paths'])): return 'TAKEOVER', ''
    if PROD.search(w + ' ' + ' '.join(v['paths'])): return 'PRODUCER', ''
    return 'REVIEW', ''
rows = []
for w, v in W.items():
    c, n = rule(w, v)
    rows.append((c, len(v['books']), w, ','.join(sorted(v['desks'])), ','.join(sorted(v['classes'])), ' ; '.join(sorted(v['paths'])[:4]), n))
rows.sort(key=lambda r: (['TAKEOVER', 'RETIRE', 'REVIEW', 'STATIC', 'PRODUCER', 'BOOK-STATE', 'SOURCE'].index(r[0]), -r[1]))
with open(H + 'writers_triage.tsv', 'w') as f:
    f.write('class\tn_books\twriter\tdesks\tintake_classes\toutputs\tnote\n')
    for r in rows: f.write('\t'.join(map(str, r)) + '\n')
from collections import Counter
print(dict(Counter(r[0] for r in rows)))
