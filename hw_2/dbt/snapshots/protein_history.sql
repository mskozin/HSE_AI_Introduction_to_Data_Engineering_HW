{% snapshot protein_history %}

{{ config(
    target_schema='dds',
    unique_key='accession',
    strategy='check',
    check_cols=['row_hash'],
    invalidate_hard_deletes=true
) }}

-- SCD2 по белку (accession): изменение row_hash создаёт версию,
-- исчезновение из ODS (удаление в полном снимке) закрывает текущую версию.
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

{% endsnapshot %}
