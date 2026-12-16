"""HW2: STG → ODS инкрементально → dbt (SCD2 + модели) → проверки качества."""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="proteins_p450_etl",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    # Пакеты запускаются вручную: сначала batch_001, затем batch_002 и batch_003.
    schedule=None,
    catchup=False,
    # Не допускаем параллельную обработку разных пакетов.
    max_active_runs=1,
    default_args={
        "owner": "student",
        "retries": 0,
        "execution_timeout": timedelta(minutes=10),
    },
    params={
        "batch_id": Param(
            "batch_001",
            type="string",
            enum=["batch_001", "batch_002", "batch_003"],
            description="Фиксированный полный снимок P450 для загрузки",
        ),
    },
    tags=["hw2", "proteins", "incremental", "dbt", "scd2"],
    doc_md="""
### Пайплайн P450: STG → ODS → DDS (SCD2)

1. `extract_to_stg` — проверяет manifest/SHA-256 и сохраняет сырой снимок.
2. `refresh_ods` — применяет инкрементальный diff по `accession` и `row_hash`.
3. `dbt_build` — dbt snapshot (SCD2) + модели + dbt-тесты.
4. `quality_checks` — дополнительные SQL/Python-проверки; ошибка валит задачу.

Запуск: Trigger DAG с выбранным `batch_id`. Повтор того же `batch_id` безопасен.
""",
) as dag:
    task_env = {
        "BATCH_ID": "{{ params.batch_id }}",
        "RUN_ID": "{{ run_id }}",
    }

    extract_to_stg = BashOperator(
        task_id="extract_to_stg",
        bash_command=(
            '/opt/dbt-venv/bin/python /app/scripts/extract_stg.py '
            '"$BATCH_ID" --run-id "$RUN_ID"'
        ),
        env=task_env,
        append_env=True,
    )

    refresh_ods = BashOperator(
        task_id="refresh_ods",
        bash_command=(
            '/opt/dbt-venv/bin/python /app/scripts/refresh_ods.py '
            '"$BATCH_ID" --run-id "$RUN_ID"'
        ),
        env=task_env,
        append_env=True,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "/opt/dbt-venv/bin/dbt build "
            "--project-dir /app/dbt --profiles-dir /app/dbt"
        ),
        env=task_env,
        append_env=True,
    )

    quality_checks = BashOperator(
        task_id="quality_checks",
        bash_command=(
            '/opt/dbt-venv/bin/python /app/scripts/quality_checks.py "$BATCH_ID"'
        ),
        env=task_env,
        append_env=True,
    )

    extract_to_stg >> refresh_ods >> dbt_build >> quality_checks
