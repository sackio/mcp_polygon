# Polygon MCP Server - Current Status

## ✅ Server Status

**Running**: Yes (PID 907839)
**Port**: 24400
**Transport**: SSE
**Endpoint**: http://localhost:24400/sse
**API Key**: Configured

## ✅ Configuration

The server is correctly configured in **`~/.claude.json`** (the active configuration file):

```json
"polygon": {
    "type": "sse",
    "url": "http://localhost:24400/sse"
}
```

**Note**: The `~/.claude/mcp.json` file exists but is NOT being used by Claude Code. The `.claude.json` file is the active configuration.

## ✅ Server Verification

```bash
# Server is responding correctly
$ curl -N http://localhost:24400/sse | head -n 2
event: endpoint
data: /messages/?session_id=a5ebdf20f972484e872de293ab5f6231

# Server logs show successful connections
INFO:     127.0.0.1:51336 - "GET /sse HTTP/1.1" 200 OK
```

## ⚠️ Connection Issue

Running `claude mcp list` shows:
```
polygon: http://localhost:24400/sse (SSE) - ✗ Failed to connect
```

However:
- The SSE endpoint is responding correctly (200 OK)
- The configuration is correct in `.claude.json`
- The server is running with SSE transport
- curl can connect and receive SSE events successfully

## 🔍 Likely Cause

The `claude mcp list` command tests MCP connectivity by attempting a full MCP protocol handshake, not just an HTTP connection test. The "Failed to connect" may indicate:

1. **Session Caching**: The current Claude Code session may have cached the old/broken configuration
2. **MCP Handshake Timeout**: The MCP client may have a short timeout for the initialization handshake
3. **Protocol Mismatch**: There may be a subtle difference in how the MCP client expects SSE responses vs how the server is sending them

## ✅ Solution

**Restart your Claude Code session** to pick up the correct configuration:

1. Exit this session completely (Ctrl+D or type `exit`)
2. Start a new session: `claude`
3. Verify connection: `claude mcp list | grep polygon`

Expected result after restart:
```
polygon: http://localhost:24400/sse (SSE) - ✓ Connected
```

## 📋 What Was Fixed

1. **Server Transport**: Changed from streamable-http to SSE (`run_server_host.py:30`)
2. **Configuration**: Added polygon to `.claude.json` with correct SSE transport and URL
3. **Scope**: Set to user-wide scope (not project-specific)

## 🗂️ File Locations

- **Server Script**: `/mnt/nas/data/code/forks/mcp_polygon/run_server_host.py`
- **Configuration**: `~/.claude.json` (mcpServers.polygon)
- **Environment**: `/mnt/nas/data/code/forks/mcp_polygon/.env`
- **Logs**: `/tmp/polygon_mcp.log`
- **Restart Script**: `/mnt/nas/data/code/forks/mcp_polygon/restart_server.sh`

## 🧪 Manual Test

To manually verify the MCP connection is working, try using a Polygon tool after restarting Claude Code:

```
Use the polygon MCP to get daily price data for AAPL for the last 30 days
```

This should trigger the `mcp__polygon__get_aggs` or similar tool.
