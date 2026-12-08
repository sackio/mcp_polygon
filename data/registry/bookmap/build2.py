import json,collections as C,html,os
D=json.load(open('canon.json'))
N=D['nodes']; B=D['books']; I=D['inputs']
MA=json.load(open('massive.json')) if os.path.exists('massive.json') else {}
e=html.escape
use=C.Counter(nd for b in B for nd in b['need'])
KIND={'stream':'Streams — live and replay play the same stream','store':'Massive stores — read as-of the sim clock','surface':'Surfaces — computed by qf-library, never stored or fetched by a book','venue':'Venue — execution only'}
STC={'ready':'ok','stream':'ok','qf-library':'ok','venue':'ok','massive-fix':'warn','massive-add':'bad'}
def hist(h,kind):
    if kind!='store' and kind!='stream': return '—'
    if not h: return '<span class=bad>none indexed</span>'
    rr=[x for x in h if x[1]=='row_rule']; cap=[x for x in h if x[1]=='capture']
    s=[]
    if rr: s.append('rows from '+min(x[0] for x in rr))
    if cap: s.append(f'<span class=warn>{len(cap)} capture-only from {min(x[0] for x in cap)}</span>')
    return '<br>'.join(s)
rows=''
for kind in ['stream','store','surface','venue']:
    rows+=f'<tr class=sec><td colspan=7>{e(KIND[kind])}</td></tr>'
    for k,(kd,title,src,backing,status,h) in N.items():
        if kd!=kind: continue
        ma=MA.get(k,'')
        rows+=f'<tr><td><code>{e(k)}</code></td><td>{e(title)}</td><td>{e(src)}</td><td>{"<br>".join("<code>"+e(x)+"</code>" for x in backing) or "—"}</td><td class="{STC[status]}">{e(status)}</td><td>{hist(h,kind)}</td><td class=n>{use[k]}</td></tr>'
        if ma: rows+=f'<tr><td></td><td colspan=6 class=ma>massive: {e(ma)}</td></tr>'
# replacement map
rc=C.Counter(); rinfo={}
for b in B:
    for nd,lst in b['need'].items():
        for x in lst:
            if x['act']!='keep': rc[(x['raw'],nd,x['act'])]+=1; rinfo[(x['raw'],nd,x['act'])]=x['flag']
ACT={'replace':'replace with canonical','massive-fix':'massive fixes as-of rule, else replace'}
rep=''.join(f'<tr><td>{e(r)}</td><td><code>{e(nd)}</code></td><td>{e(ACT.get(a,a))}</td><td class=sub>{e(rinfo[(r,nd,a)])}</td><td class=n>{n}</td></tr>' for (r,nd,a),n in rc.most_common())
tot=len(B); clean=sum(1 for b in B if not b['replace'] and not b['blockers'])
nrep=sum(1 for b in B if b['replace']); nbl=sum(1 for b in B if b['blockers'])
caponly=sum(1 for b in B if any(N[nd][0]=='store' and N[nd][5] and all(x[1]=='capture' for x in N[nd][5]) for nd in b['need']))
data=json.dumps([{'b':b['book'],'o':b['owner'],'m':b['mode'],'n':{k:[[x['raw'],x['act']] for x in v] for k,v in b['need'].items()},'x':b['blockers'],'r':b['replace']} for b in B],separators=(',',':'))
kinds=json.dumps({k:[v[0],v[4]] for k,v in N.items()})
page=f'''<!DOCTYPE html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>Tradedesk books — canonical streams and stores</title><style>
body{{font:14px/1.45 system-ui,sans-serif;margin:0;padding:16px;color:#1b1f24;background:#fafafa}}
h1{{font-size:20px;margin:0 0 4px}} h2{{font-size:16px;margin:24px 0 8px}}
.sub{{color:#666}} .note{{color:#333;max-width:920px}} code{{font-size:12px}}
.cards{{display:flex;gap:10px;flex-wrap:wrap;margin:10px 0}} .card{{background:#fff;border:1px solid #ddd;border-radius:8px;padding:8px 12px;min-width:150px}}
.card b{{font-size:22px;display:block}}
table{{border-collapse:collapse;width:100%;background:#fff}} td,th{{padding:4px 6px;border-bottom:1px solid #eee;vertical-align:top;text-align:left;font-size:13px}}
th{{background:#f0f0f0}} .n{{text-align:right;width:3.5em}} tr.sec td{{background:#e8eaf6;font-weight:600}}
.ok{{color:#1b5e20}} .warn{{color:#a15c00}} .bad{{color:#b71c1c;font-weight:600}} .ma{{background:#fffde7;font-size:12px}}
.pill{{display:inline-block;border-radius:10px;padding:1px 7px;margin:1px;font-size:11px}}
.k-stream{{background:#e3f2fd}} .k-store{{background:#e8f5e9}} .k-surface{{background:#f3e5f5}} .k-venue{{background:#fff3e0}}
.p-warn{{outline:1px solid #ef9a00}} .p-bad{{outline:2px solid #e53935}}
#ctl{{position:sticky;top:0;background:#fafafa;padding:8px 0;display:flex;gap:8px;flex-wrap:wrap}} input,select{{font-size:14px;padding:5px}} #q{{flex:1;min-width:200px}}
details{{margin:4px 0}} .raw{{font-size:11px;color:#555}}
</style></head><body>
<h1>Tradedesk books — one taxonomy of streams and massive stores</h1>
<div class=note>Each book's declared inputs (massive consumer registry, {tot} trading books) mapped onto <b>{len(N)} canonical nodes</b>, following the data model (memo 4cc21a8b). Data comes from <b>streams</b> (market data, plus events that mind and bellwether publish) and from <b>the massive seat</b> (every dataset, read as of the sim clock). <b>qf-library</b> computes every surface. A book only consumes these; it never fetches or builds data. Every input that fits none of these is mapped to the node that replaces it.<br>
Status and history dates come from massive's own as-of index (<code>_asof_index/_ids.tsv</code>, read 2026-12-08). The mapping rules are navigator's, applied mechanically. The declarations are the desks' own and mostly unconfirmed against their code, so treat counts as a lower bound.</div>
<div class=cards>
<div class=card><b>{tot}</b>trading books</div>
<div class=card><b class=ok>{clean}</b>already canonical, backing indexed</div>
<div class=card><b class=warn>{nrep}</b>need ≥1 input replaced</div>
<div class=card><b class=bad>{nbl}</b>need massive to fix or add a store</div>
<div class=card><b class=warn>{caponly}</b>use a store indexed only from capture (mid-Nov 2026 on)</div>
</div>
<div class=note><b>The biggest gap is history, not coverage.</b> Most massive stores are captures first seen 2026-11-13 to 12-07, so an honest replay before then sees nothing in them. The exceptions, with row-level known_at back to 2003, are daily bars, splits and dividends, short interest, and SEC insider data. Massive's answer (15:29Z, yellow rows below): VIX, treasury, SEC filings, and earnings/ratings (if p1b6 is released) can get row-level history. Sessions can too, if Ben accepts a schedule-known-one-year-ahead rule. Reference, constituents, the tradable list, and FF5 stay capture-only because no history exists.</div>
<h2>Canonical taxonomy</h2>
<table><tr><th>node</th><th>what</th><th>source</th><th>backing massive ids</th><th>status</th><th>replay history</th><th>books</th></tr>{rows}</table>
<h2>Replacement map — ad hoc input → canonical node</h2>
<table><tr><th>input as declared</th><th>canonical node</th><th>action</th><th>why flagged</th><th>books</th></tr>{rep}</table>
<h2>Every book</h2>
<div id=ctl><input id=q placeholder="filter: book, owner, node, input…"><select id=f><option value="">all books</option><option value=c>already canonical</option><option value=r>needs replacement</option><option value=x>blocked on massive</option></select><span id=cnt></span></div>
<table><thead><tr><th>book</th><th>owner</th><th>canonical needs (outline = replacement / blocked)</th></tr></thead><tbody id=tb></tbody></table>
<script>
const R={data},K={kinds};
const esc=s=>String(s).replace(/[&<>"]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}})[c]);
function pill(nd,l){{const k=(K[nd]||['?'])[0],st=(K[nd]||[0,''])[1];const rep=l.some(x=>x[1]!='keep');const cls=(st=='massive-fix'||st=='massive-add')?'p-bad':rep?'p-warn':'';
return `<span class="pill k-${{k}} ${{cls}}" title="${{esc(l.map(x=>x[0]+' ['+x[1]+']').join('\\n'))}}">${{esc(nd)}}</span>`}}
function draw(){{const q=document.getElementById('q').value.toLowerCase(),f=document.getElementById('f').value;let h='',n=0;
for(const b of R){{if(f=='c'&&(b.r||b.x.length))continue;if(f=='r'&&!b.r)continue;if(f=='x'&&!b.x.length)continue;
const t=(b.b+' '+b.o+' '+JSON.stringify(b.n)).toLowerCase();if(q&&!q.split(/\\s+/).every(w=>t.includes(w)))continue;n++;
const nodes=Object.entries(b.n).sort();
h+=`<tr><td><b>${{esc(b.b)}}</b><br><span class=sub>${{esc(b.m||'')}}</span></td><td>${{esc(b.o)}}</td><td>${{nodes.map(([k,l])=>pill(k,l)).join('')}}<details><summary class=raw>${{b.r}} replacement(s) · inputs as declared</summary><div class=raw>${{nodes.map(([k,l])=>esc(k)+': '+l.map(x=>esc(x[0])+(x[1]!='keep'?' → '+esc(x[1]):'')).join(', ')).join('<br>')}}</div></details></td></tr>`}}
document.getElementById('tb').innerHTML=h;document.getElementById('cnt').textContent=n+' books'}}
for(const id of ['q','f'])document.getElementById(id).addEventListener('input',draw);draw();
</script></body></html>'''
open('index2.html','w').write(page);print(len(page),tot,clean,nrep,nbl,caponly)
