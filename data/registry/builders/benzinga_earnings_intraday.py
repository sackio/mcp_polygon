#!/usr/bin/env python3
"""benzinga_earnings_intraday: weekday intraday capture for benzinga_earnings_vintages_v1 (thread-quantum-lab-12 11-14, approved by
quantum-navigator). The MCP's refdata_refresh upserts benzinga_earnings_full only at 06:30/17:10 ET, so a release accepted 06:30-09:30
had no vintage row before the open. This runs the SAME upsert step (imported from src/mcp_massive/refdata_refresh.py, not re-implemented)
and then benzinga_vintages.py. Rides the earnings_calendar_pit-2 CronJob (09:15/12:15/15:15 ET weekdays).
The builder image has no httpx: a urllib shim stands in for the one client method the step uses (get -> status_code/json/raise_for_status)."""
import os, sys, json, types, subprocess, importlib.util, urllib.request, urllib.parse, urllib.error
ROOT = '/mnt/nas/data/code/forks/mcp_polygon/'
os.environ['REFDATA_DIR'] = ROOT + 'data/refdata'
key = [l.split('=', 1)[1].strip().strip('"\'') for l in open(ROOT + '.env') if l.split('=', 1)[0] in ('MASSIVE_API_KEY', 'POLYGON_API_KEY')][0]

class _R:
    def __init__(s, code, body): s.status_code, s._b = code, body
    def json(s): return json.loads(s._b)
    def raise_for_status(s):
        if s.status_code >= 400: raise RuntimeError(f'HTTP {s.status_code}: {s._b[:200]!r}')
class _C:
    def __enter__(s): return s
    def __exit__(s, *a): pass
    def get(s, url, params=None):
        if params: url += ('&' if '?' in url else '?') + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={'Authorization': f'Bearer {key}'})
        try:
            with urllib.request.urlopen(req, timeout=180) as r: return _R(r.status, r.read())
        except urllib.error.HTTPError as e: return _R(e.code, e.read())
if 'httpx' not in sys.modules:
    try: import httpx  # noqa
    except ImportError: sys.modules['httpx'] = types.SimpleNamespace(Client=_C)

spec = importlib.util.spec_from_file_location('refdata_refresh', ROOT + 'src/mcp_massive/refdata_refresh.py')
rr = importlib.util.module_from_spec(spec); spec.loader.exec_module(rr)
print('earnings:', rr._benzinga(_C(), 'earnings', 'benzinga_earnings_full.parquet', ['benzinga_id'], 45), flush=True)
sys.exit(subprocess.run([sys.executable, ROOT + 'data/registry/builders/benzinga_vintages.py']).returncode)
