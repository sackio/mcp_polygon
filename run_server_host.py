#!/usr/bin/env python3
"""Run the MCP Massive server with streamable-http transport on 0.0.0.0:24400."""
import asyncio
import os
import sys
import uvicorn

# Add src to path - works for both Docker and host
current_dir = os.path.dirname(os.path.abspath(__file__))
src_path = os.path.join(current_dir, 'src')
# Also try /app/src for Docker compatibility
if os.path.exists('/app/src'):
    sys.path.insert(0, '/app/src')
elif os.path.exists(src_path):
    sys.path.insert(0, src_path)
else:
    # Fallback to current directory
    sys.path.insert(0, current_dir)

from mcp_massive import server, live_ingest, mind_ingest, earnings_today, refdata_refresh


def _start_loop_watchdog(loop) -> None:
    """Diagnostic: if the event loop stops answering a 0.5s heartbeat for >1.5s, log the main
    thread's current stack (what is blocking it). One dump per 5s at most."""
    import logging
    import threading
    import time
    import traceback
    beat = [time.monotonic()]
    log = logging.getLogger("loop_watchdog")

    lags = []

    async def _hb():
        while True:
            t = time.monotonic()
            await asyncio.sleep(0.1)
            lags.append(time.monotonic() - t - 0.1)

    loop.create_task(_hb())
    main_id = threading.main_thread().ident

    def _watch():
        """Every 60s: log loop lag stats and a 2s main-thread stack sample (20ms), collapsed."""
        import collections
        while True:
            time.sleep(58)
            cnt = collections.Counter()
            tcnt = collections.Counter()
            for _ in range(100):
                for tid, fr in sys._current_frames().items():
                    st = traceback.extract_stack(fr)[-4:]
                    key = " <- ".join(f"{os.path.basename(f.filename)}:{f.name}:{f.lineno}" for f in reversed(st))
                    (cnt if tid == main_id else tcnt)[key] += 1
                time.sleep(0.02)
            l = sorted(lags)
            lags.clear()
            n = len(l)
            log.warning("LOOPSTAT lag p50=%.3f p99=%.3f max=%.3f n=%d | MAIN %s | THREADS %s",
                        l[n // 2] if n else -1, l[int(n * .99)] if n else -1, l[-1] if n else -1, n,
                        cnt.most_common(6), tcnt.most_common(6))

    threading.Thread(target=_watch, daemon=True, name="loop-watchdog").start()


def _patch_sync_tools_to_threads() -> None:
    """FastMCP calls SYNC tool functions inline on the event loop, so every blocking REST call
    (the polygon client, httpx, flatfile S3) stalls ALL requests: measured 2026-10-07, 10 tool
    calls/s from live desks turned every request into 10-25 s. Run sync tools in worker threads
    instead. Tools from live_ingest/mind_ingest stay inline: they touch loop-owned state."""
    import functools

    import anyio.to_thread
    from mcp.server.fastmcp.utilities import func_metadata as fm
    from mcp_massive import archive_pool

    orig = fm.FuncMetadata.call_fn_with_arg_validation

    import inspect

    blocking_async = {}

    def _is_blocking_async(fn) -> bool:
        """An `async def` tool whose body never awaits is just sync code (97 tools call the sync
        polygon client inline): safe to run in a thread with its own loop."""
        k = id(fn)
        if k not in blocking_async:
            try:
                blocking_async[k] = "await " not in inspect.getsource(fn)
            except Exception:
                blocking_async[k] = False
        return blocking_async[k]

    async def patched(self, fn, fn_is_async, arguments_to_validate, arguments_to_pass_directly):
        if fn_is_async and fn.__name__ not in archive_pool.TOOLS and not _is_blocking_async(fn):
            return await orig(self, fn, fn_is_async, arguments_to_validate, arguments_to_pass_directly)

        async def awrap(**kw):
            if fn.__name__ in archive_pool.TOOLS:   # files on the NAS: own bounded, timed pool
                call = (lambda: asyncio.run(fn(**kw))) if fn_is_async else functools.partial(fn, **kw)
                return await archive_pool.run(fn.__name__, call)
            if fn_is_async:
                return await anyio.to_thread.run_sync(lambda: asyncio.run(fn(**kw)))
            return await anyio.to_thread.run_sync(functools.partial(fn, **kw))

        return await orig(self, awrap, True, arguments_to_validate, arguments_to_pass_directly)

    fm.FuncMetadata.call_fn_with_arg_validation = patched


def _with_session_header(app):
    """Stateless server, but some clients (python mcp ClientSession streams) insist on an
    mcp-session-id response header after initialize. Emit a throwaway random one; incoming ids are
    ignored by the stateless manager, so nothing is retained."""
    import uuid

    async def wrapped(scope, receive, send):
        if scope.get("type") != "http" or scope.get("method") != "POST":
            return await app(scope, receive, send)

        async def send2(msg):
            if msg.get("type") == "http.response.start":
                hdrs = list(msg.get("headers", []))
                if not any(k.lower() == b"mcp-session-id" for k, _ in hdrs):
                    hdrs.append((b"mcp-session-id", uuid.uuid4().hex.encode()))
                msg = {**msg, "headers": hdrs}
            await send(msg)

        await app(scope, receive, send2)

    return wrapped


async def _main() -> None:
    # live_ingest's NATS subscriber and mind_ingest's SSE/jsonl consumers are
    # started here (once, for the process's life) rather than via FastMCP's
    # own lifespan hook — that hook is per-MCP-session, and these are
    # fleet-shared feeds with exactly one subscriber each, not one per
    # connecting client. The two are independent background tasks (separate
    # reconnect/backoff loops) sharing only the trigger-evaluation layer in
    # live_ingest.py.
    import anyio.to_thread
    anyio.to_thread.current_default_thread_limiter().total_tokens = 128
    _patch_sync_tools_to_threads()
    _start_loop_watchdog(asyncio.get_running_loop())
    asyncio.create_task(live_ingest.run_forever())
    asyncio.create_task(mind_ingest.run_forever())
    asyncio.create_task(earnings_today.run_forever())
    asyncio.create_task(refdata_refresh.run_forever())

    app = _with_session_header(server.get_asgi_app("streamable-http"))
    config = uvicorn.Config(app, host="0.0.0.0", port=24400)
    uvicorn_server = uvicorn.Server(config)
    await uvicorn_server.serve()


if __name__ == "__main__":
    api_key = os.environ.get("MASSIVE_API_KEY", "") or os.environ.get("POLYGON_API_KEY", "")
    if not api_key:
        print("Warning: MASSIVE_API_KEY (or legacy POLYGON_API_KEY) environment variable not set.")
    else:
        print("Starting Massive MCP server with API key configured on 0.0.0.0:24400")

    asyncio.run(_main())
