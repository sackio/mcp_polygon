"""Archive tools (files on the NAS / server NFS mounts) run here, never in the shared pool of live tools
(system 12-19 54f3d391, massive/px2: 128 stuck NAS reads would stop every live tool).

At most SLOTS archive calls run at once, and each caller waits at most its limit. A thread stuck in a dead mount keeps its
slot until the read returns, so stuck threads never exceed SLOTS; callers past that are refused by name."""
import asyncio
import os
import threading

TOOLS = frozenset("""
list_flatfiles get_flatfile_info download_flatfile list_flatfile_dates clear_flatfile_cache
resolve_dataset_asof read_dataset_asof read_dataset_visible
list_corpus_lanes resolve_corpus_path get_corpus_file_info read_corpus_rows resolve_pivot_path get_pivot_file_info
read_pivot_rows resolve_raw_path get_raw_file_info read_raw_rows
list_feature_corpus list_feature_specs resolve_feature_file read_feature_rows
""".split())
SLOTS = int(os.environ.get("MCP_ARCHIVE_SLOTS", "16"))
LIMIT_S = float(os.environ.get("MCP_ARCHIVE_LIMIT_S", "60"))
DOWNLOAD_LIMIT_S = float(os.environ.get("MCP_ARCHIVE_DOWNLOAD_LIMIT_S", "600"))
_slots = threading.BoundedSemaphore(SLOTS)


async def run(name, fn, limit_s=None):
    """fn() in its own daemon thread; TimeoutError when no slot or no answer comes within the limit."""
    limit = limit_s if limit_s is not None else DOWNLOAD_LIMIT_S if name == "download_flatfile" else LIMIT_S
    loop = asyncio.get_running_loop()
    end = loop.time() + limit
    while not _slots.acquire(blocking=False):
        if loop.time() >= end:
            raise TimeoutError(f"{name}: all {SLOTS} archive read slots busy for {limit:g} s (archive storage slow or away); "
                               "live tools are not affected")
        await asyncio.sleep(0.05)
    fut = loop.create_future()

    def done(val, err):
        if not fut.done():
            fut.set_exception(err) if err is not None else fut.set_result(val)

    def go():
        val = err = None
        try:
            val = fn()
        except BaseException as e:   # noqa: BLE001 -- raised again in the caller
            err = e
        finally:
            _slots.release()
        try:
            loop.call_soon_threadsafe(done, val, err)
        except RuntimeError:   # loop closed
            pass
    try:
        threading.Thread(target=go, daemon=True, name=f"archive-{name}").start()
    except BaseException:
        _slots.release()
        raise
    try:
        return await asyncio.wait_for(fut, max(0.01, end - loop.time()))
    except asyncio.TimeoutError:
        raise TimeoutError(f"{name}: archive read gave no answer in {limit:g} s (archive storage slow or away); "
                           "live tools are not affected") from None
