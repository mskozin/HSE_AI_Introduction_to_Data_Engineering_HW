-- Состояние каталога на каждый срез as_of: одна строка = белок, активный в этом срезе.
{{ config(materialized='view') }}

with snapshot_dates as (

    select distinct as_of::date as as_of_date
    from {{ source('stg', 'snapshots') }}

)

select
    d.as_of_date,
    v.version_key,
    v.accession,
    v.entry_name,
    v.protein_name,
    v.gene_names,
    v.organism,
    v.taxon_id,
    v.sequence_length,
    v.mass,
    v.sequence,
    v.reviewed,
    v.is_isoform,
    v.ec_numbers,
    v.keywords,
    v.row_hash,
    v.source_batch_id,
    v.open_as_of,
    v.close_as_of
from snapshot_dates d
join {{ ref('as_of_versions') }} v
    on v.open_as_of <= d.as_of_date
   and (v.close_as_of is null or d.as_of_date < v.close_as_of)
