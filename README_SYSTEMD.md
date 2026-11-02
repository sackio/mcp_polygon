# Polygon MCP Server - Systemd Service Setup

## Overview

The Polygon MCP server is configured to run as a systemd service with automatic restart on failure.

## Service Files

### Systemd Service
- **Location**: `/etc/systemd/system/polygon-mcp.service`
- **User**: ben
- **Working Directory**: `/mnt/nas/data/code/forks/mcp_polygon`
- **Port**: 24400 (SSE transport)

### Configuration
- **Environment File**: `/mnt/nas/data/code/forks/mcp_polygon/.env`
- **Logs**:
  - Server: `/var/log/polygon-mcp/server.log`
  - Errors: `/var/log/polygon-mcp/error.log`

## Management Commands

```bash
# Start the service
sudo systemctl start polygon-mcp.service

# Stop the service
sudo systemctl stop polygon-mcp.service

# Restart the service
sudo systemctl restart polygon-mcp.service

# Check status
sudo systemctl status polygon-mcp.service

# View logs
tail -f /var/log/polygon-mcp/server.log
tail -f /var/log/polygon-mcp/error.log

# View systemd journal
sudo journalctl -u polygon-mcp.service -f
```

## Automatic Restart Configuration

The service is configured with the following restart behavior:
- **Restart**: Always (on any failure)
- **RestartSec**: 10 seconds between restart attempts
- **StartLimitBurst**: 5 restart attempts
- **StartLimitInterval**: 200 seconds window

## Testing Connection

```bash
# Test SSE endpoint
curl -N http://localhost:24400/sse

# Test from Claude Code
claude mcp list
```

## API Key Configuration

The API key is loaded from `/mnt/nas/data/code/forks/mcp_polygon/.env`:

```env
POLYGON_API_KEY=your_api_key_here
```

## Service Features

- ✓ Automatic startup on boot
- ✓ Automatic restart on failure
- ✓ Process group management (kills all child processes)
- ✓ Structured logging to files
- ✓ Works with both Docker and host environments

## Troubleshooting

### Service won't start
```bash
# Check logs
sudo journalctl -u polygon-mcp.service -n 50

# Check if port 24400 is in use
sudo ss -tlnp | grep :24400

# Kill any orphaned processes
sudo pkill -9 -f run_server_host
```

### Service keeps restarting
```bash
# Check error log
tail -50 /var/log/polygon-mcp/error.log

# Reset failed state
sudo systemctl reset-failed polygon-mcp.service
```

## Updated Files

1. **run_server_host.py**: Updated to work on both host and Docker (auto-detects path)
2. **.env.example**: Template for environment variables
3. **systemd service**: Installed at `/etc/systemd/system/polygon-mcp.service`
