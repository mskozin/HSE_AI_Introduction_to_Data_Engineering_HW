"""Общие функции ETL HW2: подключение, нормализация записи и row_hash."""
import hashlib
import json
import os
from datetime import datetime

import psycopg2

PIPELINE_NAME = "proteins_p450"

# Поля, которые входят в бизнес-содержимое версии и в row_hash.
BUSINESS_FIELDS = [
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
]

REQUIRED_TEXT_FIELDS = [
    "accession",
    "entry_name",
    "protein_name",
    "organism",
    "sequence",
]

OPTIONAL_TEXT_FIELDS = ["gene_names", "ec_numbers", "keywords"]

ALLOWED_AA = set("ACDEFGHIKLMNPQRSTVWYXBZUO")


def connect():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ["POSTGRES_PORT"]),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def _optional_text(value):
    if value is None:
        return None
    value = str(value).strip()
    return value or None


def _parse_timestamp(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).strip()
    if not text:
        return None
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def normalize_record(record: dict) -> dict:
    """Приводит запись источника к типам ODS и проверяет обязательные поля."""
    if not isinstance(record, dict):
        raise ValueError("Запись должна быть JSON-объектом")

    result = {}
    for field in REQUIRED_TEXT_FIELDS:
        value = _optional_text(record.get(field))
        if value is None:
            raise ValueError(f"Пустое обязательное поле: {field}")
        result[field] = value

    for field in OPTIONAL_TEXT_FIELDS:
        result[field] = _optional_text(record.get(field))

    sequence = result["sequence"].upper()
    result["sequence"] = sequence

    try:
        taxon_id = record["taxon_id"]
        if isinstance(taxon_id, bool) or taxon_id is None:
            raise ValueError
        result["taxon_id"] = int(taxon_id)

        sequence_length = record["sequence_length"]
        if isinstance(sequence_length, bool) or sequence_length is None:
            raise ValueError
        result["sequence_length"] = int(sequence_length)

        mass = record.get("mass")
        if mass is None:
            result["mass"] = None
        else:
            if isinstance(mass, bool):
                raise ValueError
            result["mass"] = int(mass)
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"Некорректный числовой тип в записи {result.get('accession')}") from exc

    for field in ("reviewed", "is_isoform"):
        value = record.get(field)
        if not isinstance(value, bool):
            raise ValueError(f"Поле {field} должно быть boolean")
        result[field] = value

    result["source_updated_at"] = _parse_timestamp(record.get("source_updated_at"))

    # Бизнес-валидация, которую выполняет загрузчик до записи в ODS.
    if result["sequence_length"] <= 0:
        raise ValueError(f"sequence_length <= 0 у {result['accession']}")
    if result["sequence_length"] != len(sequence):
        raise ValueError(
            f"sequence_length={result['sequence_length']} не совпадает с длиной "
            f"последовательности {len(sequence)} у {result['accession']}"
        )
    bad_letters = set(sequence) - ALLOWED_AA
    if bad_letters:
        raise ValueError(
            f"Недопустимые символы последовательности у {result['accession']}: {sorted(bad_letters)}"
        )
    if result["mass"] is not None and result["mass"] <= 0:
        raise ValueError(f"mass <= 0 у {result['accession']}")

    return result


def compute_row_hash(values: dict) -> str:
    """Стабильный SHA-256 по бизнес-полям; технические поля не участвуют."""
    payload = {field: values.get(field) for field in BUSINESS_FIELDS}
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
