#!/bin/bash
# Restart the Polygon MCP server
# This script kills any existing server processes and starts a fresh one

set -e

echo "Stopping any existing Polygon MCP server processes..."
pkill -9 -f "uv run python run_server_host.py" 2>/dev/null || true
pkill -9 -f "run_server_host.py" 2>/dev/null || true
sleep 2

# Verify port is free
if ss -tlnp | grep -q :24400; then
    echo "ERROR: Port 24400 is still in use!"
    ss -tlnp | grep :24400
    exit 1
fi

echo "Starting Polygon MCP server..."
cd /mnt/nas/data/code/forks/mcp_polygon
nohup .venv/bin/python3 run_server_host.py > /tmp/polygon_mcp.log 2>&1 &

sleep 3

# Check if server started successfully
if ss -tlnp | grep -q :24400; then
    echo "✓ Polygon MCP server started successfully on port 24400"
    echo "Logs: /tmp/polygon_mcp.log"
else
    echo "✗ Failed to start server"
    cat /tmp/polygon_mcp.log
    exit 1
fi
