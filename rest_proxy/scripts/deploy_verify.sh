#!/bin/bash
# Restart rest_proxy on server4 (never the shared MCP) and verify by effect: the live door answers, and inside the container
# the replay contract classifies the reference paths and ref_pit serves them as of a past clock. Refuses inside 09:25-16:05 ET
# on weekdays (no proxy restart in market hours). Usage: rest_proxy/scripts/deploy_verify.sh
set -uo pipefail
hm=$(TZ=America/New_York date +%H%M); dow=$(TZ=America/New_York date +%u)
if [ "$dow" -le 5 ] && [ "$hm" -ge 0925 ] && [ "$hm" -lt 1605 ]; then echo "REFUSED: inside 09:25-16:05 ET restart gate"; exit 2; fi
ssh -p 4999 ben@server4 'cd /home/ben/code/forks/mcp_polygon && docker compose up -d --force-recreate --no-deps rest_proxy 2>&1 | tail -2'
for i in $(seq 1 30); do curl -sf -m5 -o /dev/null "http://192.168.1.168:24402/v1/marketstatus/now" && break; sleep 5; done
echo "live 24402: $(curl -s -m10 -o /dev/null -w '%{http_code}' http://192.168.1.168:24402/v1/marketstatus/now)"
ssh -p 4999 ben@server4 'docker exec -i massive_rest_proxy python3 -' <<'PY'
import sys, datetime as dt; sys.path[:0] = ['/qf', '/proxy']
from types import SimpleNamespace as NS
from qfdata.asof import replay_door as D
import ref_pit as P
ok = True
for p in ('/v3/reference/splits', '/v3/reference/dividends', '/vX/reference/financials'):
    c = D.classify(p); good = c and c[1] == D.HISTORY; ok &= bool(good); print('classify', p, c[:2] if c else None, 'OK' if good else 'FAIL')
clk = int(dt.datetime(2025, 6, 2, 14, tzinfo=dt.timezone.utc).timestamp()) * 10 ** 9
for p, q in (('/v3/reference/splits', 'ticker=NVDA&limit=5'), ('/v3/reference/dividends', 'ticker=AAPL&limit=3&order=desc'), ('/vX/reference/financials', 'ticker=AAPL&limit=2&order=desc')):
    st, b, h = P.serve(NS(path=p, clock_ns=clk, run='deploy-verify'), q); n = len(b.get('results', []))
    good = st == 200 and n > 0; ok &= good; print('serve', p, st, n, 'OK' if good else 'FAIL')
print('RESULT', 'PASS' if ok else 'FAIL')
PY
