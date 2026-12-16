FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
COPY requirements.lock.txt /tmp/requirements.lock.txt
RUN pip install --no-cache-dir -r /tmp/requirements.lock.txt
ENV DBT_PROFILES_DIR=/app/dbt DBT_SEND_ANONYMOUS_USAGE_STATS=false PYTHONUNBUFFERED=1
WORKDIR /app/dbt
CMD ["dbt", "--version"]
