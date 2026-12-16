-- Детальный срез: одна строка = активный белок в текущем ODS.
{{ config(materialized='view') }}

select
    accession,
    entry_name,
    protein_name,
    gene_names,
    organism,
    taxon_id,
    sequence_length,
    mass,
    reviewed,
    is_isoform,
    ec_numbers,
    coalesce(nullif(trim(split_part(ec_numbers, ',', 1)), ''), '(без EC)') as ec_number_first,
    split_part(coalesce(nullif(trim(split_part(ec_numbers, ',', 1)), ''), '(без EC)'), '.', 1) as ec_class,
    keywords,
    row_hash,
    source_batch_id,
    source_updated_at
from {{ source('ods', 'proteins') }}
