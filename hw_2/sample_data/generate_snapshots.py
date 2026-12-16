"""Генератор трёх фиксированных полных снимков P450 для hw_2.

Снимки детерминированы: одинаковый base_p450.json всегда даёт одинаковые
proteins.json и manifest.json. Изменения атрибутов/удаления — учебный сценарий
для демонстрации инкрементальной загрузки.
"""
import copy
import hashlib
import json
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
BASE_FILE = BASE_DIR / "base_p450.json"
SCENARIO_FILE = BASE_DIR / "scenario.json"

BATCHES = [
    ("batch_001", "2026-12-01T00:00:00+00:00"),
    ("batch_002", "2026-12-08T00:00:00+00:00"),
    ("batch_003", "2026-12-15T00:00:00+00:00"),
]


def add_keyword(record, keyword):
    current = [part.strip() for part in (record.get("keywords") or "").split(",") if part.strip()]
    if keyword in current:
        for fallback in ("Heme", "Iron", "Monooxygenase", "Membrane", "Mitochondrion"):
            if fallback not in current:
                keyword = fallback
                break
        else:
            keyword = "Incremental demo"
    current.append(keyword)
    record["keywords"] = ", ".join(current)
    return keyword


def by_accession(records):
    return {r["accession"]: r for r in records}


def sorted_records(records):
    return sorted(records, key=lambda r: r["accession"])


def write_batch(batch_id, as_of, records):
    folder = BASE_DIR / batch_id
    folder.mkdir(parents=True, exist_ok=True)
    records = sorted_records(records)
    proteins_bytes = (json.dumps(records, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    (folder / "proteins.json").write_bytes(proteins_bytes)
    manifest = {
        "batch_id": batch_id,
        "as_of": as_of,
        "mode": "full",
        "complete": True,
        "records_count": len(records),
        "file": "proteins.json",
        "sha256": hashlib.sha256(proteins_bytes).hexdigest(),
        "scope": "human cytochrome P450 — fixed training snapshot (derived from HW1 EBI Proteins data)",
    }
    (folder / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return manifest


def main():
    base = json.loads(BASE_FILE.read_text(encoding="utf-8"))
    base = sorted_records(base)
    assert len(base) == 104, len(base)

    held_out = base[-14:]
    late_b2 = held_out[:8]
    late_b3 = held_out[8:]
    initial = base[:-14]

    assert len(initial) == 90 and len(late_b2) == 8 and len(late_b3) == 6

    # Выбираем конкретные записи для демонстрации изменений и удалений.
    delete_b2 = initial[5]["accession"]
    delete_b3 = [initial[20]["accession"], initial[40]["accession"]]
    update_b2_targets = [initial[0]["accession"], initial[15]["accession"], initial[30]["accession"]]
    update_b3_targets = [initial[1]["accession"], initial[16]["accession"]]

    keywords_b2 = ["Drug metabolism", "Steroid metabolism", "Aldosterone biosynthesis"]
    keywords_b3 = ["Vitamin D metabolism", "Drug metabolism"]

    def apply_updates(records, targets, keywords, as_of):
        changes = []
        index = by_accession(records)
        for accession, keyword in zip(targets, keywords):
            record = index[accession]
            old_keywords = record["keywords"]
            added = add_keyword(record, keyword)
            record["source_updated_at"] = as_of
            changes.append({
                "accession": accession,
                "field": "keywords",
                "added": added,
                "old": old_keywords,
                "new": record["keywords"],
            })
        return changes

    # batch_001
    batch_001 = copy.deepcopy(initial)
    manifest_001 = write_batch("batch_001", BATCHES[0][1], batch_001)

    # batch_002: -1 удалённая, +8 новых, 3 обновления
    batch_002 = [copy.deepcopy(r) for r in initial if r["accession"] != delete_b2]
    batch_002.extend(copy.deepcopy(r) for r in late_b2)
    changes_b2 = apply_updates(batch_002, update_b2_targets, keywords_b2, BATCHES[1][1])
    manifest_002 = write_batch("batch_002", BATCHES[1][1], batch_002)

    # batch_003: -2 удалённые, +6 новых, возврат удалённой из batch_002, 2 обновления
    batch_003 = [copy.deepcopy(r) for r in batch_002 if r["accession"] not in delete_b3]
    batch_003.extend(copy.deepcopy(r) for r in late_b3)
    reappear = next(r for r in initial if r["accession"] == delete_b2)
    batch_003.append(copy.deepcopy(reappear))
    changes_b3 = apply_updates(batch_003, update_b3_targets, keywords_b3, BATCHES[2][1])
    manifest_003 = write_batch("batch_003", BATCHES[2][1], batch_003)

    scenario = {
        "base_records": len(base),
        "batches": {
            "batch_001": {
                "as_of": BATCHES[0][1],
                "records": manifest_001["records_count"],
                "new": [r["accession"] for r in late_b2] + [r["accession"] for r in late_b3],
                "note": "Стартовый срез: 90 реальных записей P450; остальные 14 появятся позже",
            },
            "batch_002": {
                "as_of": BATCHES[1][1],
                "records": manifest_002["records_count"],
                "new": [r["accession"] for r in late_b2],
                "updated": changes_b2,
                "deleted": [delete_b2],
            },
            "batch_003": {
                "as_of": BATCHES[2][1],
                "records": manifest_003["records_count"],
                "new": [r["accession"] for r in late_b3],
                "updated": changes_b3,
                "deleted": delete_b3,
                "reappeared": [delete_b2],
            },
        },
        "expected": {
            "ods_current_after_batch_001": 90,
            "ods_current_after_batch_002": 97,
            "ods_current_after_batch_003": 102,
        },
    }
    SCENARIO_FILE.write_text(json.dumps(scenario, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print("batch_001:", manifest_001["records_count"], "records")
    print("batch_002:", manifest_002["records_count"], "records")
    print("batch_003:", manifest_003["records_count"], "records")
    print("updated batch_002:", [(c["accession"], c["added"]) for c in changes_b2])
    print("updated batch_003:", [(c["accession"], c["added"]) for c in changes_b3])
    print("deleted batch_002:", delete_b2)
    print("deleted batch_003:", delete_b3)
    print("scenario written to", SCENARIO_FILE)


if __name__ == "__main__":
    main()
