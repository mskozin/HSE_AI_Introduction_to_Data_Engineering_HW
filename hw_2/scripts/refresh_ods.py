"""STG→ODS: инкрементальный diff полного снимка с текущим ODS."""
import argparse
import sys
from collections import Counter

from psycopg2.extras import execute_values

from common import (
    BUSINESS_FIELDS,
    PIPELINE_NAME,
    compute_row_hash,
    connect,
    normalize_record,
)

INSERT_COLUMNS = BUSINESS_FIELDS + ["source_updated_at", "row_hash", "source_batch_id"]

INSERT_SQL = f"""
INSERT INTO ods.proteins ({", ".join(INSERT_COLUMNS)})
VALUES %s
"""

UPDATE_SQL = f"""
UPDATE ods.proteins SET
    {", ".join(f"{field} = %s" for field in BUSINESS_FIELDS[1:])},
    source_updated_at = %s,
    row_hash = %s,
    source_batch_id = %s,
    updated_at = clock_timestamp()
WHERE accession = %s
"""


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


def main():
    args = parse_args()
    conn = connect()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(42002)")
                cur.execute(
                    """
                    SELECT last_batch_id, last_as_of
                    FROM ods.etl_state
                    WHERE pipeline_name = %s
                    FOR UPDATE
                    """,
                    (PIPELINE_NAME,),
                )
                state = cur.fetchone()
                if state is None:
                    raise RuntimeError(f"Нет строки ods.etl_state для {PIPELINE_NAME}")
                last_batch_id, last_as_of = state

                cur.execute(
                    "SELECT as_of, records_count FROM stg.snapshots WHERE batch_id=%s",
                    (args.batch_id,),
                )
                snapshot = cur.fetchone()
                if snapshot is None:
                    raise ValueError(f"Пакет {args.batch_id} не найден в stg.snapshots")
                as_of, records_count = snapshot

                if last_batch_id == args.batch_id:
                    print(
                        f"ODS: {args.batch_id} уже применён (last_batch_id={last_batch_id}); "
                        f"изменений нет"
                    )
                    return

                if last_as_of is not None and as_of <= last_as_of:
                    raise ValueError(
                        f"Устаревший пакет {args.batch_id}: as_of {as_of.isoformat()} "
                        f"<= последнего применённого {last_as_of.isoformat()}"
                    )

                cur.execute(
                    """
                    SELECT accession, payload
                    FROM stg.proteins_raw
                    WHERE batch_id = %s
                    ORDER BY accession
                    """,
                    (args.batch_id,),
                )
                raw_rows = cur.fetchall()
                if len(raw_rows) != records_count:
                    raise ValueError(
                        f"В STG {len(raw_rows)} строк, в манифесте {records_count}"
                    )

                incoming = {}
                for raw_accession, payload in raw_rows:
                    normalized = normalize_record(payload)
                    if payload.get("accession") != raw_accession:
                        raise ValueError(
                            f"accession в payload ({payload.get('accession')}) "
                            f"не совпадает с колонкой ({raw_accession})"
                        )
                    if normalized["accession"] in incoming:
                        raise ValueError(f"Дублирующийся accession в пакете: {normalized['accession']}")
                    normalized["row_hash"] = compute_row_hash(normalized)
                    incoming[normalized["accession"]] = normalized

                cur.execute("SELECT accession, row_hash FROM ods.proteins")
                current = {accession: row_hash for accession, row_hash in cur.fetchall()}

                insert_keys = sorted(set(incoming) - set(current))
                update_keys = sorted(
                    key for key in set(incoming) & set(current)
                    if incoming[key]["row_hash"] != current[key]
                )
                delete_keys = sorted(set(current) - set(incoming))
                unchanged = len(set(incoming) & set(current)) - len(update_keys)

                if insert_keys:
                    insert_rows = [
                        tuple(
                            [incoming[key][field] for field in BUSINESS_FIELDS]
                            + [
                                incoming[key]["source_updated_at"],
                                incoming[key]["row_hash"],
                                args.batch_id,
                            ]
                        )
                        for key in insert_keys
                    ]
                    execute_values(cur, INSERT_SQL, insert_rows, page_size=100)

                for key in update_keys:
                    record = incoming[key]
                    values = [record[field] for field in BUSINESS_FIELDS[1:]] + [
                        record["source_updated_at"],
                        record["row_hash"],
                        args.batch_id,
                        key,
                    ]
                    cur.execute(UPDATE_SQL, values)

                if delete_keys:
                    cur.execute(
                        "DELETE FROM ods.proteins WHERE accession = ANY(%s)",
                        (delete_keys,),
                    )

                change_rows = []
                for key in insert_keys:
                    change_rows.append(
                        (args.batch_id, key, "INSERT", None, incoming[key]["row_hash"])
                    )
                for key in update_keys:
                    change_rows.append(
                        (args.batch_id, key, "UPDATE", current[key], incoming[key]["row_hash"])
                    )
                for key in delete_keys:
                    change_rows.append(
                        (args.batch_id, key, "DELETE", current[key], None)
                    )
                if change_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO ods.change_log
                            (batch_id, accession, operation, old_row_hash, new_row_hash)
                        VALUES %s
                        """,
                        change_rows,
                        page_size=100,
                    )

                cur.execute(
                    """
                    UPDATE ods.etl_state
                    SET last_batch_id = %s,
                        last_as_of = %s,
                        last_run_id = %s,
                        updated_at = clock_timestamp()
                    WHERE pipeline_name = %s
                    """,
                    (args.batch_id, as_of, args.run_id, PIPELINE_NAME),
                )

        counts = Counter({
            "inserted": len(insert_keys),
            "updated": len(update_keys),
            "deleted": len(delete_keys),
            "unchanged": unchanged,
        })
        print(
            f"ODS: {args.batch_id} применён | inserted={counts['inserted']} "
            f"updated={counts['updated']} deleted={counts['deleted']} "
            f"unchanged={counts['unchanged']}"
        )
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"refresh_ods FAILED: {exc}", file=sys.stderr)
        raise
