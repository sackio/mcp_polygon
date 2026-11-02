# Polygon MCP Server - Connection Fix

## Problem
Claude Code could not connect to the Polygon MCP server, showing "Failed to connect" error despite the server running correctly.

## Root Cause
**Transport type mismatch** between server and client:
- **Server** was using SSE (Server-Sent Events) transport
- **Claude Code client** expected HTTP with streaming transport
- **Endpoint** was `/sse` instead of `/mcp/v1/messages`

## Solution

### 1. Changed Server Transport (run_server_host.py:30)
```python
# Before:
app = server.get_asgi_app("sse")

# After:
app = server.get_asgi_app("streamable-http")
```

### 2. Updated Claude Code Configuration (~/.claude/mcp.json:28)
```json
# Before:
"url": "http://localhost:24400/sse"

# After:
"url": "http://localhost:24400/mcp/v1"
```

## Changes Made

1. **run_server_host.py** (line 30)
   - Changed transport from `"sse"` to `"streamable-http"`
   - Added comment explaining the transport choice

2. **~/.claude/mcp.json** (line 28)
   - Changed URL from `http://localhost:24400/sse` to `http://localhost:24400/mcp/v1`

3. **README_SETUP.md**
   - Updated integration instructions
   - Documented transport configuration
   - Updated expected connection status

## Verification

Server is running correctly:
```bash
# Check server status
ps aux | grep run_server_host

# Check logs
tail -f /tmp/polygon_mcp.log

# Should show:
# INFO     StreamableHTTP session manager started
# INFO     Uvicorn running on http://0.0.0.0:24400
```

## Next Steps

**IMPORTANT**: You must restart Claude Code to pick up the configuration change:

1. Exit this Claude Code session (Ctrl+D or type `exit`)
2. Restart: `claude`
3. Verify connection: The polygon MCP should now show "✓ Connected"

Test command after restart:
```bash
claude mcp list | grep polygon
```

Expected result:
```
polygon: http://localhost:24400/mcp/v1 (HTTP) - ✓ Connected
```

## Technical Details

The FastMCP library supports two HTTP-based transports:
- **SSE** (`poly_mcp.sse_app()`): Uses Server-Sent Events for streaming
- **Streamable HTTP** (`poly_mcp.streamable_http_app()`): Uses HTTP with text/event-stream for session-based streaming

Claude Code's HTTP MCP client expects the streamable-http transport with the `/mcp/v1` base URL and `/mcp/v1/messages` endpoint.

## Files Modified
- `/mnt/nas/data/code/forks/mcp_polygon/run_server_host.py`
- `/home/ben/.claude/mcp.json`
- `/mnt/nas/data/code/forks/mcp_polygon/README_SETUP.md`
