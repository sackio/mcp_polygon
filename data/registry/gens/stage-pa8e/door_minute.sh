#!/bin/bash
# Ship the door minute-lane change (mcp_polygon@46c41c9, thread-alpaca-1 q6x) by restarting rest_proxy. Only after quantum-reviewer signed 46c41c9; 11:30Z window.
set -euo pipefail
cd /mnt/nas/data/code/forks/mcp_polygon
git merge-base --is-ancestor 46c41c9 HEAD && grep -q "null on all dates" rest_proxy/stock_aggs.py
ssh -p 4999 ben@server4 'cd /home/ben/code/forks/mcp_polygon && timeout 180 docker compose restart rest_proxy' 2>&1 | tail -2
sleep 8; curl -s -o /dev/null -w 'door http %{http_code}\n' http://192.168.1.168:24403/_replay/v0/ || true
