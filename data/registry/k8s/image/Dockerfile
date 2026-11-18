# massive-builders: runtime for data/registry builders on k8s (Ben #system 11-09: all massive compute on k8s).
# 2026-11-14 tag adds lightgbm + libgomp1 (borrow_proxy build); earlier tags lack them.
# 2026-11-18 tag adds exchange_calendars, lxml, duckdb (regen 11-18: stock_spread_daily_flags + two misc builders failed on missing modules).
# Pinned to the server5 host versions the builders were written against (pandas 2.3.3, not 3.x: string dtype/CoW changes).
FROM python:3.12-slim
RUN pip install --no-cache-dir pandas==2.3.3 pyarrow==22.0.0 numpy==2.2.6 requests==2.32.5 boto3==1.40.21 lightgbm==4.6.0 exchange_calendars==4.13.2 lxml==6.0.2 duckdb==1.5.3 && \
    apt-get update && apt-get install -y --no-install-recommends curl ca-certificates tzdata libgomp1 && rm -rf /var/lib/apt/lists/*
ENV TZ=America/New_York PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp
