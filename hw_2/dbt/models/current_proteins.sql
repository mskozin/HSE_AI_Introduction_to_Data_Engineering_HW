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
    sequence,
    reviewed,
    is_isoform,
    ec_numbers,
    keywords,
    row_hash,
    source_batch_id,
    source_updated_at
from {{ source('ods', 'proteins') }}
