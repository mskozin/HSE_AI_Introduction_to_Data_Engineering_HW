"""Контроль качества данных HW2: ODS, STG и SCD2-инварианты."""
import argparse
import sys

from psycopg2.extras import RealDictCursor

from common import BUSINESS_FIELDS, PIPELINE_NAME, compute_row_hash, connect


def scalar(cur, query, params=()):
    cur.execute(query, params)
    return cur.fetchone()[0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    args = parser.parse_args()

    failures = []

    def report(name, violations, detail=""):
        status = "PASS" if not violations else "FAIL"
        suffix = f" — {detail}" if detail else ""
        print(f"[{status}] {name}: violations={violations}{suffix}")
        if violations:
            failures.append(name)

    conn = connect()
    try:
        with conn.cursor() as cur:
            report(
                "ods_accession_unique_not_null",
                scalar(
                    cur,
                    """
                    SELECT
                      (SELECT count(*) FROM (
                           SELECT accession FROM ods.proteins
                           GROUP BY accession HAVING count(*) > 1
                       ) d)
                      + (SELECT count(*) FROM ods.proteins WHERE accession IS NULL)
                    """,
                ),
            )
            report(
                "ods_required_fields_not_empty",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM ods.proteins
                    WHERE entry_name IS NULL OR btrim(entry_name) = ''
                       OR protein_name IS NULL OR btrim(protein_name) = ''
                       OR organism IS NULL OR btrim(organism) = ''
                       OR sequence IS NULL OR btrim(sequence) = ''
                       OR taxon_id IS NULL
                    """,
                ),
            )
            report(
                "ods_sequence_length_and_alphabet",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM ods.proteins
                    WHERE sequence_length <> length(sequence)
                       OR sequence !~ '^[ACDEFGHIKLMNPQRSTVWYXBZUO]+$'
                    """,
                ),
            )
            report(
                "ods_taxon_is_human",
                scalar(cur, "SELECT count(*) FROM ods.proteins WHERE taxon_id <> 9606"),
            )

            # Пересчитываем row_hash по бизнес-полям в Python.
            with conn.cursor(cursor_factory=RealDictCursor) as dict_cur:
                dict_cur.execute(
                    f"SELECT {', '.join(BUSINESS_FIELDS)}, row_hash FROM ods.proteins"
                )
                rows = dict_cur.fetchall()
            hash_errors = []
            for row in rows:
                expected = compute_row_hash(dict(row))
                if expected != row["row_hash"]:
                    hash_errors.append(row["accession"])
            report(
                "ods_row_hash_matches",
                len(hash_errors),
                f"примеры: {hash_errors[:5]}" if hash_errors else "",
            )

            report(
                "stg_raw_count_matches_manifests",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM (
                        SELECT s.batch_id
                        FROM stg.snapshots s
                        LEFT JOIN stg.proteins_raw r ON r.batch_id = s.batch_id
                        GROUP BY s.batch_id, s.records_count
                        HAVING count(r.accession) <> s.records_count
                    ) t
                    """,
                ),
            )

            cur.execute(
                "SELECT last_batch_id, last_as_of FROM ods.etl_state WHERE pipeline_name=%s",
                (PIPELINE_NAME,),
            )
            state = cur.fetchone()
            cur.execute("SELECT as_of FROM stg.snapshots WHERE batch_id=%s", (args.batch_id,))
            snapshot = cur.fetchone()
            state_ok = (
                state is not None
                and snapshot is not None
                and state[0] == args.batch_id
                and state[1] == snapshot[0]
            )
            report(
                "ods_state_points_to_current_batch",
                0 if state_ok else 1,
                f"state={state}, expected_batch={args.batch_id}",
            )

            report(
                "dds_current_version_unique",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM (
                        SELECT accession FROM dds.current_protein_versions
                        GROUP BY accession HAVING count(*) > 1
                    ) t
                    """,
                ),
            )
            report(
                "dds_history_intervals_valid",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM dds.protein_versions
                    WHERE valid_from IS NULL
                       OR (valid_to IS NOT NULL AND valid_to <= valid_from)
                    """,
                ),
            )
            report(
                "dds_history_no_overlap",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM dds.protein_versions a
                    JOIN dds.protein_versions b
                      ON a.accession = b.accession
                     AND a.version_key < b.version_key
                    WHERE a.valid_from < COALESCE(b.valid_to, 'infinity'::timestamptz)
                      AND b.valid_from < COALESCE(a.valid_to, 'infinity'::timestamptz)
                    """,
                ),
            )
            report(
                "dds_current_versions_match_ods",
                scalar(
                    cur,
                    """
                    SELECT count(*) FROM (
                        SELECT o.accession, o.row_hash AS ods_hash, h.row_hash AS hist_hash
                        FROM ods.proteins o
                        FULL OUTER JOIN (
                            SELECT accession, row_hash
                            FROM dds.protein_versions
                            WHERE is_current
                        ) h ON h.accession = o.accession
                        WHERE o.row_hash IS DISTINCT FROM h.row_hash
                    ) t
                    """,
                ),
            )

        if failures:
            print(f"\nQUALITY CHECKS FAILED: {', '.join(failures)}", file=sys.stderr)
            raise SystemExit(1)
        print(f"\nQUALITY CHECKS PASSED for {args.batch_id}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
