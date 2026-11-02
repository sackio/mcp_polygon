"""Apify SDK stand-in for running an actor locally: INP env = input JSON.
FULL=1 writes every row as a JSON line to stdout (logs go to stderr); otherwise prints a 2-row preview (smoke tests)."""
import json, os, sys
from types import SimpleNamespace

FULL = bool(os.environ.get("FULL"))
_log = (lambda *a: print(*a, file=sys.stderr)) if FULL else print


class A:
    log = SimpleNamespace(info=_log, warning=_log)
    async def __aenter__(self): return self
    async def __aexit__(self, *a): pass
    async def get_input(self): return json.loads(os.environ["INP"])
    async def push_data(self, rows, charged_event_name=None):
        if FULL:
            for r in rows:
                print(json.dumps(r, default=str))
            return
        for r in rows[:2]: print(json.dumps({k: v for k, v in r.items() if v not in (None, False)})[:300])
        print(len(rows), "pushed")


Actor = A()
