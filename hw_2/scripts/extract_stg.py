"""Extract→STG: валидирует фиксированный снимок и сохраняет сырой пакет в PostgreSQL."""
import argparse
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

from psycopg2.extras import Json, execute_values

from common import connect, normalize_record


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


def load_snapshot(batch_id, data_dir):
    folder = Path(data_dir) / batch_id
    manifest_path = folder / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Нет manifest.json для {batch_id}: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("batch_id") != batch_id:
        raise ValueError(f"batch_id в манифесте не совпадает: {manifest.get('batch_id')} != {batch_id}")
    if manifest.get("mode") != "full" or manifest.get("complete") is not True:
        raise ValueError("Нужен полный снимок: mode=full и complete=true")
    as_of = datetime.fromisoformat(manifest["as_of"].replace("Z", "+00:00"))
    if manifest.get("records_count") != manifest.get("records_count"):
        raise ValueError("Некорректный records_count")

    file_name = manifest.get("file", "proteins.json")
    data_path = folder / file_name
    if not data_path.exists():
        raise FileNotFoundError(f"Нет файла данных: {data_path}")
    raw_bytes = data_path.read_bytes()
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha != manifest.get("sha256"):
        raise ValueError(
            f"SHA-256 не совпадает: {actual_sha} != {manifest.get('sha256')}"
        )
    records = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(records, list):
        raise ValueError("proteins.json должен содержать JSON-массив")
    if len(records) != manifest.get("records_count"):
        raise ValueError(
            f"Количество записей не совпадает с манифестом: {len(records)} != {manifest.get('records_count')}"
        )

    seen = set()
    for record in records:
        normalized = normalize_record(record)
        accession = normalized["accession"]
        if accession != record.get("accession"):
            raise ValueError("accession изменён при нормализации")
        if accession in seen:
            raise ValueError(f"Дублирующийся accession в пакете: {accession}")
        seen.add(accession)

    return manifest, as_of, records, actual_sha


def main():
    args = parse_args()
    data_dir = "/app/data"
    manifest, as_of, records, sha = load_snapshot(args.batch_id, data_dir)

    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                # Сериализуем приём пакетов на уровне транзакции.
                cur.execute("SELECT pg_advisory_xact_lock(42001)")
                cur.execute(
                    "SELECT sha256, as_of, records_count FROM stg.snapshots WHERE batch_id=%s",
                    (args.batch_id,),
                )
                existing = cur.fetchone()
                if existing:
                    if existing[0] != sha or existing[1] != as_of or existing[2] != len(records):
                        raise ValueError(
                            f"Пакет {args.batch_id} уже загружен с другим содержимым/манифестом"
                        )
                    print(
                        f"STG: {args.batch_id} уже загружен (sha={sha[:12]}…), "
                        f"повтор не меняет сырой слой"
                    )
                    return

                cur.execute("SELECT max(as_of) FROM stg.snapshots")
                latest_as_of = cur.fetchone()[0]
                if latest_as_of is not None and as_of <= latest_as_of:
                    raise ValueError(
                        f"Нарушен порядок пакетов: as_of {as_of.isoformat()} "
                        f"не больше последнего {latest_as_of.isoformat()}"
                    )

                cur.execute(
                    """
                    INSERT INTO stg.snapshots (batch_id, as_of, mode, complete, records_count, sha256)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        args.batch_id,
                        as_of,
                        manifest["mode"],
                        manifest["complete"],
                        len(records),
                        sha,
                    ),
                )
                execute_values(
                    cur,
                    "INSERT INTO stg.proteins_raw (batch_id, accession, payload) VALUES %s",
                    [(args.batch_id, r["accession"], Json(r)) for r in records],
                    page_size=100,
                )
        print(
            f"STG: {args.batch_id} загружен | as_of={as_of.isoformat()} | "
            f"records={len(records)} | sha={sha[:12]}…"
        )
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001 - сообщение и ненулевой код для Airflow
        print(f"extract_stg FAILED: {exc}", file=sys.stderr)
        raise
