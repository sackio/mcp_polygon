# Polygon MCP Server - Setup Complete

## ✅ What Was Fixed

1. **Updated `run_server_host.py`** (/mnt/nas/data/code/forks/mcp_polygon/run_server_host.py:7)
   - Now automatically detects correct paths for both Docker and host environments
   - Works with `/app/src` (Docker) and `./src` (host) paths

2. **Environment Configuration**
   - Created `.env.example` template
   - API key configured in `.env` file (already exists)

3. **Server Management Scripts**
   - `restart_server.sh` - Cleanly restart the server

## 🚀 Server Status

**Currently Running**: ✓
**Port**: 24400 (SSE transport)
**Endpoint**: http://localhost:24400/sse
**Process**: Managed by `uv` (PID 785356)

## 📝 Quick Commands

### Check Server Status
```bash
# Check if server is running
ps aux | grep "run_server_host" | grep -v grep

# Test connection
curl -N http://localhost:24400/sse

# Check port
ss -tlnp | grep :24400
```

### Restart Server
```bash
# Use the restart script
./restart_server.sh

# Or manually:
pkill -f "run_server_host"
nohup .venv/bin/python3 run_server_host.py > /tmp/polygon_mcp.log 2>&1 &
```

### View Logs
```bash
# Current session logs
tail -f /tmp/polygon_mcp.log

# Or if using systemd (disabled by default):
tail -f /var/log/polygon-mcp/server.log
```

## 🔄 Claude Code Integration

The Polygon MCP server is configured in Claude Code at `http://localhost:24400/mcp/v1` using streamable-http transport.

**To reconnect**:
1. Exit Claude Code (Ctrl+D)
2. Restart with `claude`
3. The Polygon MCP should automatically reconnect

**Verify connection**:
```bash
claude mcp list | grep polygon
```

Should show:
```
polygon: http://localhost:24400/mcp/v1 (HTTP) - ✓ Connected
```

### Transport Configuration

The server uses **streamable-http** transport (not SSE), which is compatible with Claude Code's HTTP MCP client. This is configured in:
- **Server**: `run_server_host.py` line 30 - `server.get_asgi_app("streamable-http")`
- **Client**: `~/.claude/mcp.json` - `"url": "http://localhost:24400/mcp/v1"`

## 📁 File Locations

- **Server Script**: `run_server_host.py`
- **Environment**: `.env` (contains API keys)
- **Virtual Env**: `.venv/`
- **Logs**: `/tmp/polygon_mcp.log`
- **Restart Script**: `restart_server.sh`

## 🛠️ Systemd Service (Optional)

A systemd service was created but is **currently disabled** because the server runs fine under `uv`.

**To use systemd instead**:
```bash
# Stop the current uv-managed server
pkill -f "run_server_host"

# Enable and start systemd service
sudo systemctl enable polygon-mcp.service
sudo systemctl start polygon-mcp.service
sudo systemctl status polygon-mcp.service
```

Service file: `/etc/systemd/system/polygon-mcp.service`

## ⚠️ Troubleshooting

### Server won't start ("port already in use")
```bash
# Kill all server processes
pkill -9 -f "run_server_host"

# Verify port is free
ss -tlnp | grep :24400

# Start fresh
./restart_server.sh
```

### Claude Code shows "Failed to connect"
```bash
# Check if server is running
ps aux | grep "run_server_host"

# Test endpoint
curl -N http://localhost:24400/sse

# Restart Claude Code
# (Exit and run 'claude' again)
```

### Check API Key
```bash
# View configured key
grep POLYGON_API_KEY .env
```

## 🎯 Next Steps

1. **Restart Claude Code** to pick up the working Polygon MCP connection
2. Test the connection with a simple query
3. The server will stay running until manually stopped

## 📚 Additional Documentation

- Original README: `README.md`
- Systemd docs: `README_SYSTEMD.md` (if using systemd)
- Upstream docs: https://github.com/polygon-io/mcp_polygon
