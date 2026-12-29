#!/usr/bin/env python3
"""Write sources/massive.params.json: {path regex: [parameter names]} from Massive's own REST docs (llms.txt lists the pages).
The store (qfdata/asof/store_source.py, "Params:") names or refuses any other parameter, because Massive ignores one it does not
know and still answers 200 (quantum-navigator 3aeb909c, 12-28). plan:P20
Usage: massive_params.py <out.json>    then look at the diff before installing it; an edit under sources/ is live within 5 s."""
import json, os, re, sys, time, urllib.error, urllib.request as u


def get(x):   # one page at a time: the docs site answered 429 to four at once
    for wait in (30, 60, 120, 0):
        time.sleep(0.8)
        try:
            return u.urlopen(u.Request(x, headers={'User-Agent': 'docs-reader/1.0'}), timeout=30).read().decode()
        except urllib.error.HTTPError as e:
            if e.code != 429 or not wait:
                raise
            time.sleep(max(wait, int(e.headers.get('Retry-After') or 0)))


pages = sorted(set(re.findall(r'\((https://massive\.com/docs/rest/[^)]+\.md)\)', get('https://massive.com/docs/llms.txt'))))
# one vendor path, several docs: tickers carry their market as a prefix (same shapes as massive.types.json)
MARKET = {'options': 'O:[^/]+', 'indices': 'I:[^/]+', 'forex': 'C:[^/]+', 'crypto': 'X:[^/]+', 'stocks': '[^/:]+'}


def one(url):
    t = get(url)
    m = re.search(r'\*\*Endpoint:\*\* `GET (/[^`]+)`', t)
    if not m:
        return url, None, None
    market = url.split('/rest/')[1].split('/')[0]
    path = re.sub(r'\{[^}]*[Tt]icker[^}]*\}', MARKET.get(market, '[^/]+'), m[1])
    path = re.sub(r'\{[^}]+\}', '[^/]+', path)
    q = t.split('## Query Parameters')[1].split('\n## ')[0] if '## Query Parameters' in t else ''
    inpath = set(re.findall(r'\{([^}]+)\}', m[1]))   # the docs list a path's own parts in the same table
    return url, path, [n for n in re.findall(r'^\| `([^`]+)` \|', q, re.M) if n not in inpath]


out, none = {}, []
for url, path, names in map(one, pages):
    if path is None:
        none.append(url)
    else:
        out[path] = sorted({*out.get(path, ()), *names})
# NOT documented by Massive, let through as ignored (written as a ^pattern so it stands apart from the documented names):
# quantum-navigator's evo/loop/calc/bars*.py send data_types; quantum-reviewer passed those files by hash, so they stay as they are
# and drop the extra quote rows themselves (quantum-navigator 72a64602, 12-29). New files write data_type.
ALLOWED = {'/v3/reference/conditions': ['^data_types$']}
for path, names in ALLOWED.items():
    out[path] = sorted({*out[path], *names})
json.dump(dict(sorted(out.items())), open(sys.argv[1] + '.tmp', 'w'), indent=1)
os.replace(sys.argv[1] + '.tmp', sys.argv[1])
print(len(pages), 'pages', len(out), 'paths; no GET endpoint line:', none)
