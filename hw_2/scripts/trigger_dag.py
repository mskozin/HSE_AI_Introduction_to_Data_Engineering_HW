"""Запуск DAG proteins_p450_etl с нужным batch_id без ручного JSON в shell.

Запускать Python-интерпретатором Airflow внутри контейнера scheduler:
    docker compose exec airflow-scheduler python /app/scripts/trigger_dag.py batch_001 run_001
"""
import argparse
import sys

from airflow.api.common.trigger_dag import trigger_dag


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id", choices=["batch_001", "batch_002", "batch_003"])
    parser.add_argument("run_id")
    args = parser.parse_args()
    trigger_dag(
        dag_id="proteins_p450_etl",
        run_id=args.run_id,
        conf={"batch_id": args.batch_id},
    )
    print(f"triggered proteins_p450_etl run_id={args.run_id} batch_id={args.batch_id}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"trigger_dag FAILED: {exc}", file=sys.stderr)
        raise
