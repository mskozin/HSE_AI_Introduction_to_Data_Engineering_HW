"""Сверка показателей Superset с SQL: KPI и разрез по EC-классам.

Запуск внутри контейнера Superset:
    docker compose exec superset python /app/course_scripts/check_bi.py
Datasets находятся по именам таблиц, поэтому скрипт не зависит от их id.
"""
import os

import requests

BASE = os.environ.get("SUPERSET_URL", "http://localhost:8088")
USER = os.environ.get("SUPERSET_ADMIN_USERNAME", "teacher")
PASSWORD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "Course_demo_2026!")


def login():
    response = requests.post(
        f"{BASE}/api/v1/security/login",
        json={"username": USER, "password": PASSWORD, "provider": "db", "refresh": True},
        timeout=30,
    )
    response.raise_for_status()
    return response.json()["access_token"]


def find_dataset(token, table_name):
    query = f"(filters:!((col:table_name,opr:eq,value:{table_name})))"
    response = requests.get(
        f"{BASE}/api/v1/dataset/",
        headers={"Authorization": f"Bearer {token}"},
        params={"q": query, "page_size": 100},
        timeout=30,
    )
    response.raise_for_status()
    for item in response.json().get("result", []):
        if item.get("table_name") == table_name:
            return item["id"]
    raise RuntimeError(f"dataset {table_name} не найден в Superset")


def chart_data(token, dataset_id, metrics, filters=None, columns=None):
    query = {"metrics": metrics, "row_limit": 100}
    if columns:
        query["columns"] = columns
    if filters:
        query["filters"] = filters
    payload = {
        "datasource": {"id": dataset_id, "type": "table"},
        "queries": [query],
        "result_format": "json",
        "result_type": "full",
    }
    response = requests.post(
        f"{BASE}/api/v1/chart/data",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
        timeout=60,
    )
    response.raise_for_status()
    return response.json()["result"][0]["data"]


def main():
    token = login()
    snapshot_ds = find_dataset(token, "ec_snapshot_stats")
    latest_ds = find_dataset(token, "ec_latest_stats")
    print(f"Superset: {BASE}; datasets: ec_snapshot_stats={snapshot_ds}, ec_latest_stats={latest_ds}")
    print("KPI — актуальный срез, все EC:",
          chart_data(token, latest_ds, ["proteins", "isoforms"]))
    print("KPI — актуальный срез, EC-класс 1:", chart_data(
        token, latest_ds, ["proteins", "isoforms"],
        [{"col": "ec_class", "op": "==", "val": "1"}]))
    print("Динамика по срезам:", chart_data(
        token, snapshot_ds, ["proteins"], columns=["as_of_date"]))


if __name__ == "__main__":
    main()
