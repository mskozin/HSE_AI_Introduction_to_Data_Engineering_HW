FROM apache/airflow:2.11.0-python3.11

USER root
# Отдельная среда dbt, чтобы его зависимости не конфликтовали с Airflow.
COPY requirements.lock.txt /tmp/dbt-requirements.lock.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/python -m pip install --no-cache-dir --timeout 120 --retries 10 -r /tmp/dbt-requirements.lock.txt

COPY --chown=airflow:root dbt /app/dbt
COPY --chown=airflow:root scripts /app/scripts
COPY --chown=airflow:root sql /app/sql
RUN mkdir -p /var/dbt/target /var/dbt/logs && chown -R airflow:root /app /var/dbt

ENV DBT_PROFILES_DIR=/app/dbt \
    DBT_TARGET_PATH=/var/dbt/target \
    DBT_LOG_PATH=/var/dbt/logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    PYTHONUNBUFFERED=1

USER airflow
