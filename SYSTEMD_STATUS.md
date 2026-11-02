# Polygon MCP Server - Systemd Service Setup

## ✅ Status

**Service**: `polygon-mcp.service`
**Status**: ✓ Active and running
**Auto-start**: ✓ Enabled (starts on boot)
**Auto-restart**: ✓ Configured (RestartSec=10)

## Configuration

- **Service File**: `/etc/systemd/system/polygon-mcp.service`
- **Server Script**: `/mnt/nas/data/code/forks/mcp_polygon/run_server_host.py`
- **Transport**: Streamable-HTTP (line 31 in run_server_host.py)
- **Port**: 24400
- **Environment**: Loaded from `/mnt/nas/data/code/forks/mcp_polygon/.env`

## Service Details

```bash
# Check status
sudo systemctl status polygon-mcp

# Start/stop/restart
sudo systemctl start polygon-mcp
sudo systemctl stop polygon-mcp
sudo systemctl restart polygon-mcp

# Enable/disable auto-start
sudo systemctl enable polygon-mcp
sudo systemctl disable polygon-mcp

# View logs
sudo journalctl -u polygon-mcp -f

# Or view dedicated log files
tail -f /var/log/polygon-mcp/server.log
tail -f /var/log/polygon-mcp/error.log
```

## Auto-Restart Configuration

The service is configured to automatically restart in the following scenarios:
- Process crashes or exits unexpectedly
- Process is killed (SIGTERM, SIGKILL)
- Server encounters fatal errors

**Restart Settings**:
- `Restart=always`: Always restart on failure
- `RestartSec=10`: Wait 10 seconds before restarting
- `StartLimitBurst=5`: Allow up to 5 restart attempts
- `StartLimitInterval=200`: Within 200 seconds window

## Verification

Test the MCP connection:
```bash
claude mcp list | grep polygon
```

Expected output:
```
polygon: http://localhost:24400/mcp/v1 (HTTP) - ✓ Connected
```

## Important Notes

1. **CRITICAL: Duplicate Service Conflict**
   There were TWO services trying to run the Polygon MCP server:
   - `polygon-mcp.service` (correct one - uses direct python)
   - `mcp-polygon.service` (duplicate - uses `uv run`, now disabled)

   The duplicate service was causing continuous port conflicts. **Always ensure only `polygon-mcp.service` is enabled:**
   ```bash
   # Check for duplicate services
   systemctl list-units | grep polygon

   # Should show only:
   # polygon-mcp.service  loaded active running
   # mcp-polygon.service  loaded failed failed (disabled)
   ```

2. **Do NOT run the server manually** with `./restart_server.sh` or `uv run` while the systemd service is enabled. This will cause port conflicts.

3. **If port 24400 is in use**: Stop all manual instances first:
   ```bash
   sudo pkill -9 -f "run_server_host"
   sudo pkill -9 -f "uv.*run_server_host"
   sudo systemctl restart polygon-mcp
   ```

4. **To switch back to manual execution**: Disable the systemd service first:
   ```bash
   sudo systemctl stop polygon-mcp
   sudo systemctl disable polygon-mcp
   ```

## Log Locations

- **Server Log**: `/var/log/polygon-mcp/server.log` (stdout)
- **Error Log**: `/var/log/polygon-mcp/error.log` (stderr)
- **Systemd Journal**: `journalctl -u polygon-mcp`

## Comparison with VectorBT Pro MCP

The Polygon MCP service follows the same pattern as `vectorbt-mcp.service`:
- ✓ Systemd managed
- ✓ Auto-restart enabled
- ✓ Runs as user `ben`
- ✓ Loads environment from `.env` file
- ✓ Logs to dedicated files

## Troubleshooting

### Service won't start
```bash
# Check logs for errors
sudo journalctl -u polygon-mcp -n 50

# Check if port is free
ss -tlnp | grep :24400

# Reset failed state
sudo systemctl reset-failed polygon-mcp
sudo systemctl start polygon-mcp
```

### Claude Code shows "Failed to connect"
1. Check service is running: `systemctl status polygon-mcp`
2. Test endpoint: `curl -X POST http://localhost:24400/mcp/v1`
3. Restart Claude Code session

## Files Modified

1. `/mnt/nas/data/code/forks/mcp_polygon/run_server_host.py` (line 31)
   - Changed from SSE to streamable-http transport
2. `~/.claude.json`
   - Added polygon MCP with HTTP type
3. `/etc/systemd/system/polygon-mcp.service`
   - Already existed, now enabled and running

## Setup Date

- **Created**: Previous setup (exact date unknown)
- **Configured**: 2025-10-15
- **Last Verified**: 2025-10-15 16:58:50 EDT
