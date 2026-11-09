# massive-builders: runtime for data/registry builders on k8s (Ben #system 11-09: all massive compute on k8s).
# Pinned to the server5 host versions the builders were written against (pandas 2.3.3, not 3.x: string dtype/CoW changes).
FROM python:3.12-slim
RUN pip install --no-cache-dir pandas==2.3.3 pyarrow==22.0.0 numpy==2.2.6 requests==2.32.5 boto3==1.40.21 && \
    apt-get update && apt-get install -y --no-install-recommends curl ca-certificates tzdata && rm -rf /var/lib/apt/lists/*
ENV TZ=America/New_York PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp
