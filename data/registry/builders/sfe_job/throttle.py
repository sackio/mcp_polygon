"""Global SEC throttle for the fevactor backfill: serialises ALL httpx requests in the process (1 in flight) at <=RPS (default 3/s) and sets a declared UA.
Run instead of `python -m fevactor.main`: python throttle.py  (same env). Added 2026-10-16 after sec.gov rate-limited the shared WAN IP."""
import asyncio,os,runpy,time,httpx
RPS=float(os.environ.get('SEC_RPS','3'));UA=os.environ.get('SEC_UA','ben@sack.io research')
_orig=httpx.AsyncClient.send;_lock=None;_next=[0.0]
async def send(self,request,*a,**k):
    global _lock
    if _lock is None:_lock=asyncio.Lock()
    request.headers['User-Agent']=UA
    async with _lock:
        w=_next[0]-time.monotonic()
        if w>0:await asyncio.sleep(w)
        _next[0]=time.monotonic()+1.0/RPS
        return await _orig(self,request,*a,**k)
httpx.AsyncClient.send=send
if __name__=='__main__':runpy.run_module('fevactor.main',run_name='__main__')
