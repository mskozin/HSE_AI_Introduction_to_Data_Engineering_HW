"""Контролируемая демонстрация срабатывания quality checks.

inject  — добавляет в dbt snapshot ещё одну «актуальную» версию существующего белка;
cleanup — удаляет только созданные демо-строки.
"""
import argparse
import sys
import uuid

from common import connect

SOURCE_COLUMNS = [
    "accession",
    "entry_name",
    "protein_name",
    "gene_names",
    "organism",
    "taxon_id",
    "sequence_length",
    "mass",
    "sequence",
    "reviewed",
    "is_isoform",
    "ec_numbers",
    "keywords",
    "source_batch_id",
    "source_updated_at",
]


def inject(conn):
    demo_id = f"qa_demo_{uuid.uuid4().hex}"
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT accession FROM dds.protein_history
            WHERE dbt_valid_to IS NULL
            ORDER BY accession
            LIMIT 1
            """
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("В dds.protein_history нет актуальных версий")
        accession = row[0]
        columns = ", ".join(["dbt_scd_id"] + SOURCE_COLUMNS + [
            "dbt_updated_at", "dbt_valid_from", "dbt_valid_to",
        ])
        source_values = ", ".join(SOURCE_COLUMNS)
        cur.execute(
            f"""
            INSERT INTO dds.protein_history ({columns})
            SELECT %s, {source_values}, clock_timestamp(), clock_timestamp(), NULL
            FROM dds.protein_history
            WHERE accession = %s AND dbt_valid_to IS NULL
            ORDER BY dbt_valid_from DESC
            LIMIT 1
            """,
            (demo_id, accession),
        )
        if cur.rowcount != 1:
            raise RuntimeError(f"Не удалось вставить дубль для {accession}")
    print(f"QA DEMO: injected duplicate current version {demo_id} for {accession}")
    return accession


def cleanup(conn):
    with conn, conn.cursor() as cur:
        cur.execute("DELETE FROM dds.protein_history WHERE dbt_scd_id LIKE 'qa_demo_%'")
        deleted = cur.rowcount
    print(f"QA DEMO: removed {deleted} qa_demo row(s)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["inject", "cleanup"])
    args = parser.parse_args()
    conn = connect()
    try:
        if args.action == "inject":
            inject(conn)
        else:
            cleanup(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
