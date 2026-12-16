{{ config(materialized='view') }}

select
    dbt_scd_id                as version_key,
    accession,
    entry_name,
    protein_name,
    gene_names,
    organism,
    taxon_id,
    sequence_length,
    mass,
    sequence,
    reviewed,
    is_isoform,
    ec_numbers,
    keywords,
    row_hash,
    source_batch_id,
    source_updated_at,
    dbt_valid_from            as valid_from,
    dbt_valid_to              as valid_to,
    (dbt_valid_to is null)    as is_current
from {{ ref('protein_history') }}
