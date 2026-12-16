-- Слои HW2: STG (сырые пакеты), ODS (текущие очищенные белки), DDS (история через dbt).

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;

-- ============================= STG =============================

CREATE TABLE IF NOT EXISTS stg.snapshots (
    batch_id      text PRIMARY KEY,
    as_of         timestamptz NOT NULL UNIQUE,
    mode          text NOT NULL CHECK (mode = 'full'),
    complete      boolean NOT NULL CHECK (complete),
    records_count integer NOT NULL CHECK (records_count > 0),
    sha256        char(64) NOT NULL,
    loaded_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS stg.proteins_raw (
    batch_id  text NOT NULL REFERENCES stg.snapshots(batch_id) ON DELETE CASCADE,
    accession varchar(20) NOT NULL,
    payload   jsonb NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (batch_id, accession)
);

CREATE INDEX IF NOT EXISTS ix_stg_proteins_raw_accession
    ON stg.proteins_raw(accession);

-- ============================= ODS =============================

-- Текущее состояние предметной области (только активные записи).
CREATE TABLE IF NOT EXISTS ods.proteins (
    accession         varchar(20) PRIMARY KEY,
    entry_name        varchar(20) NOT NULL,
    protein_name      text NOT NULL,
    gene_names        text,
    organism          text NOT NULL,
    taxon_id          integer NOT NULL,
    sequence_length   integer NOT NULL CHECK (sequence_length > 0),
    mass              integer CHECK (mass > 0),
    sequence          text NOT NULL,
    reviewed          boolean NOT NULL,
    is_isoform        boolean NOT NULL,
    ec_numbers        text,
    keywords          text,
    source_updated_at timestamptz,
    row_hash          char(64) NOT NULL,
    source_batch_id   text NOT NULL REFERENCES stg.snapshots(batch_id),
    first_seen_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at        timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS ix_ods_proteins_batch
    ON ods.proteins(source_batch_id);
CREATE INDEX IF NOT EXISTS ix_ods_proteins_hash
    ON ods.proteins(row_hash);

-- Журнал инкрементальных изменений: одна строка = одно изменение accession в пакете.
CREATE TABLE IF NOT EXISTS ods.change_log (
    change_id   bigserial PRIMARY KEY,
    batch_id    text NOT NULL REFERENCES stg.snapshots(batch_id),
    accession   varchar(20) NOT NULL,
    operation   varchar(10) NOT NULL CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE')),
    old_row_hash char(64),
    new_row_hash char(64),
    changed_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (batch_id, accession)
);

CREATE INDEX IF NOT EXISTS ix_ods_change_log_batch
    ON ods.change_log(batch_id);

-- Прогресс обработки: последний успешно применённый пакет.
CREATE TABLE IF NOT EXISTS ods.etl_state (
    pipeline_name text PRIMARY KEY,
    last_batch_id text REFERENCES stg.snapshots(batch_id),
    last_as_of    timestamptz,
    last_run_id   text,
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO ods.etl_state(pipeline_name)
VALUES ('proteins_p450')
ON CONFLICT (pipeline_name) DO NOTHING;
