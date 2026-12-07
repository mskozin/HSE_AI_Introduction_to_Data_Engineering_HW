-- Схема для загруженных (staging) данных.
CREATE SCHEMA IF NOT EXISTS stg;

-- Целевая таблица ДЗ-1: белки семейства цитохромов P450 человека.
-- accession — естественный ключ UniProtKB, по нему реализована идемпотентность.
CREATE TABLE IF NOT EXISTS stg.proteins (
    accession       VARCHAR(20) PRIMARY KEY,
    entry_name      VARCHAR(20) NOT NULL,
    protein_name    TEXT NOT NULL,
    gene_names      TEXT,
    organism        TEXT NOT NULL,
    taxon_id        INTEGER NOT NULL,
    sequence_length INTEGER NOT NULL CHECK (sequence_length > 0),
    mass            INTEGER CHECK (mass > 0),
    sequence        TEXT NOT NULL,
    reviewed        BOOLEAN NOT NULL,
    is_isoform      BOOLEAN NOT NULL,
    ec_numbers      TEXT,
    keywords        TEXT,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE stg.proteins IS 'Цитохромы P450 человека из UniProtKB (EBI Proteins API)';
COMMENT ON COLUMN stg.proteins.accession IS 'UniProtKB accession; у изоформ суффикс -N';
COMMENT ON COLUMN stg.proteins.is_isoform IS 'TRUE, если запись является изоформой';
COMMENT ON COLUMN stg.proteins.loaded_at IS 'Время последней загрузки строки (техническое поле)';
