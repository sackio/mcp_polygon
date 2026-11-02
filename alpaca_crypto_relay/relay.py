#!/usr/bin/env python3
"""Alpaca crypto quotes + order books -> quantum-engine NATS (core, msgpack). Requested by thread-alpaca-1 for the paper engine;
Ben 2026-10-23 21:48 #alpaca-paper-engine ("you can get massive to add it").

Source: wss://stream.data.alpaca.markets/v1beta3/crypto/us, channel orderbooks (first book message per symbol is a full snapshot
flagged r=true, then deltas; a delta level with s=0 removes it). Symbols: every tradable Alpaca crypto pair quoted in USD, split across
RELAY_SHARDS processes by index RELAY_SHARD: the free data plan rejects >~10 orderbook symbols per connection ('symbol limit exceeded',
measured 2026-10-23: 10 ok, 12 refused) and allows one stream per account, so each shard runs on its own pool account.
The quote subject is DERIVED from the top of Alpaca's book (best bid/ask level and size) on every book update, not from Alpaca's quotes channel.
Publishes:
  alpaca.crypto.quote.<SYM-USD>  {bid_price, ask_price, bid_size, ask_size, timestamp_ns}
  alpaca.crypto.book.<SYM-USD>   {b: [[p,s]..] best first, a: [[p,s]..] best first, timestamp_ns, levels}  FULL top-N after every update
  Both are also REPUBLISHED every RELAY_REPUBLISH_S (default 5 s) with their original timestamp_ns, so a late subscriber to a quiet
  pair has state within 5 s; dedupe on timestamp_ns if you count updates.
Keys: ALPACA_API_KEY / ALPACA_SECRET_KEY of pool accounts agents226-c, agents227-a, agents228-b, agents229-a (one per shard, each on a DIFFERENT login: the stream limit is per login, and a login holds three -a/-b/-c accounts; reserved by massive, read-only,
never trade). No other process may stream on them."""
import asyncio,json,logging,os,time,datetime as dt
import msgpack,nats,requests,websockets
log=logging.getLogger('relay');logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s')
KEY,SEC=os.environ['ALPACA_API_KEY'],os.environ['ALPACA_SECRET_KEY']
NATS_URL=os.environ.get('RELAY_NATS_URL','nats://10.152.183.166:4222');N=int(os.environ.get('RELAY_BOOK_LEVELS','20'))
REPUB=float(os.environ.get('RELAY_REPUBLISH_S','5'));LAST={}
SHARD,SHARDS=int(os.environ.get('RELAY_SHARD','0')),int(os.environ.get('RELAY_SHARDS','1'))
WS='wss://stream.data.alpaca.markets/v1beta3/crypto/us'
def symbols():
    r=requests.get('https://paper-api.alpaca.markets/v2/assets',params={'asset_class':'crypto','status':'active'},
                   headers={'APCA-API-KEY-ID':KEY,'APCA-API-SECRET-KEY':SEC},timeout=60);r.raise_for_status()
    return sorted(a['symbol'] for a in r.json() if a.get('tradable') and a['symbol'].endswith('/USD'))[SHARD::SHARDS]
def ns(t):  # RFC3339 with nanoseconds -> int ns
    d,_,f=t.rstrip('Z').partition('.');return int(dt.datetime.fromisoformat(d).replace(tzinfo=dt.timezone.utc).timestamp())*10**9+int((f+'000000000')[:9])
async def run(nc,syms):
    books={}
    async with websockets.connect(WS,max_size=2**24,ping_interval=20) as ws:
        await ws.send(json.dumps({'action':'auth','key':KEY,'secret':SEC}))
        await ws.send(json.dumps({'action':'subscribe','orderbooks':syms}))
        async for raw in ws:
            for m in json.loads(raw):
                T=m.get('T')
                if T in ('success','subscription'):log.info('%s %s',T,{k:(len(v) if isinstance(v,list) else v) for k,v in m.items()});continue
                if T=='error':raise RuntimeError(f'alpaca stream error {m}')
                sub=m.get('S','').replace('/','-')
                if T=='o':
                    bk=books.setdefault(sub,{'b':{},'a':{}})
                    if m.get('r'):bk['b'].clear();bk['a'].clear()
                    for side in ('b','a'):
                        for lv in m.get(side) or []:
                            if lv['s']==0:bk[side].pop(lv['p'],None)
                            else:bk[side][lv['p']]=lv['s']
                    b=sorted(bk['b'].items(),reverse=True)[:N];a=sorted(bk['a'].items())[:N]
                    t=ns(m['t']);k=f'alpaca.crypto.book.{sub}';LAST[k]=msgpack.packb({'b':[list(x) for x in b],'a':[list(x) for x in a],'timestamp_ns':t,'levels':N});await nc.publish(k,LAST[k])
                    if b and a:k=f'alpaca.crypto.quote.{sub}';LAST[k]=msgpack.packb({'bid_price':b[0][0],'ask_price':a[0][0],'bid_size':b[0][1],'ask_size':a[0][1],'timestamp_ns':t});await nc.publish(k,LAST[k])
async def main():
    nc=await nats.connect(NATS_URL,max_reconnect_attempts=-1,name='alpaca-crypto-relay')
    async def repub():
        while True:
            await asyncio.sleep(REPUB)
            for k,v in list(LAST.items()):await nc.publish(k,v)
    asyncio.create_task(repub())
    while True:
        try:
            syms=symbols();log.info('subscribing %d symbols',len(syms));await run(nc,syms)
        except Exception as e:
            log.warning('stream ended: %s; reconnect in 5s',e);await asyncio.sleep(5)
asyncio.run(main())
