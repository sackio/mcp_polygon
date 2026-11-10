#!/usr/bin/env python3
"""Nightly: fetch every global_forex/minute_aggs_v1 flatfile the vendor lists (current + prior year) that is not yet in
.cache/flatfiles (read in place by tradedesk/tradingview-ideas). Goes through the shared MCP's download_flatfile over HTTP.
Last line 'FXSYNC OK ...' or 'FXSYNC FAIL ...'.  usage: forex_minute_flatfile_sync.py
"""
import json, os, datetime as dt, urllib.request as u
C = '/mnt/nas/data/code/forks/mcp_polygon/.cache/flatfiles/'
U = 'http://192.168.1.168:24400/mcp/v1'; H = {'Content-Type': 'application/json', 'Accept': 'application/json, text/event-stream'}


def post(b, sid=None):
    h = dict(H, **({'mcp-session-id': sid} if sid else {}))
    r = u.urlopen(u.Request(U, json.dumps(b).encode(), h), timeout=600)
    return r.headers.get('mcp-session-id'), r.read().decode()


def call(t, a):
    try:
        sid, _ = post({'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {
            'protocolVersion': '2025-03-26', 'capabilities': {}, 'clientInfo': {'name': 'fxsync', 'version': '1'}}})
        post({'jsonrpc': '2.0', 'method': 'notifications/initialized'}, sid)
        _, b = post({'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call', 'params': {'name': t, 'arguments': a}}, sid)
        d = json.loads([l[5:] for l in b.splitlines() if l.startswith('data:')][-1])
        return json.loads(d['result']['content'][0]['text'])
    except Exception as e:
        return {'error': repr(e)[:200]}


have = {f.split('_')[-1][:10] for f in os.listdir(C) if f.startswith('global_forex_minute_aggs_v1_')}
y = dt.date.today().year; dates, errs = set(), []
for yr in (y - 1, y):
    j = call('list_flatfile_dates', {'asset_class': 'global_forex', 'data_type': 'minute_aggs_v1', 'year': str(yr)})
    if 'available_dates' not in j: errs.append(f'list {yr}: {j}')
    dates |= set(j.get('available_dates', []))
miss = sorted(dates - have)
for d in miss:
    j = call('download_flatfile', {'s3_key': f'global_forex/minute_aggs_v1/{d[:4]}/{d[5:7]}/{d}.csv.gz'})
    if j.get('error'): errs.append(f'{d}: {j["error"]}')
left = sorted(d for d in miss if not any(f.endswith(d + '.csv.gz') for f in os.listdir(C)))
print(('FXSYNC FAIL' if errs or left or not dates else 'FXSYNC OK'), 'listed', len(dates), 'fetched', len(miss) - len(left),
      'uncached', left[:10], 'errors', errs[:5], flush=True)
