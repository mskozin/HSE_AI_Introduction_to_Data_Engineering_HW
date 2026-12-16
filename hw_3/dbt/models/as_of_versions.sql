-- Сопоставляем SCD2-версии ДЗ2 со срезами as_of без сравнения времени:
--  * версия открывается пакетом source_batch_id;
--  * версия закрывается либо следующей версией того же белка, либо ближайшим
--    удалением accession из журнала ods.change_log (после открытия версии).
-- Такой способ устойчив к тому, что dbt хранит valid_from без часового пояса.
{{ config(materialized='view') }}

with snaps as (

    select
        batch_id,
        as_of::date as as_of_date
    from {{ source('stg', 'snapshots') }}

),

hist as (

    select * from {{ source('dds', 'protein_history') }}

),

deletes as (

    select
        cl.accession,
        min(s.as_of_date) as delete_as_of
    from {{ source('ods', 'change_log') }} cl
    join snaps s on s.batch_id = cl.batch_id
    where cl.operation = 'DELETE'
    group by cl.accession

),

ordered as (

    select
        h.dbt_scd_id        as version_key,
        h.accession,
        h.entry_name,
        h.protein_name,
        h.gene_names,
        h.organism,
        h.taxon_id,
        h.sequence_length,
        h.mass,
        h.sequence,
        h.reviewed,
        h.is_isoform,
        h.ec_numbers,
        h.keywords,
        h.row_hash,
        h.source_batch_id,
        h.dbt_valid_from,
        h.dbt_valid_to,
        open_snap.as_of_date as open_as_of,
        lead(open_snap.as_of_date) over (
            partition by h.accession
            order by h.dbt_valid_from
        ) as next_open_as_of
    from hist h
    left join snaps open_snap
        on open_snap.batch_id = h.source_batch_id

)

select
    o.version_key,
    o.accession,
    o.entry_name,
    o.protein_name,
    o.gene_names,
    o.organism,
    o.taxon_id,
    o.sequence_length,
    o.mass,
    o.sequence,
    o.reviewed,
    o.is_isoform,
    o.ec_numbers,
    o.keywords,
    o.row_hash,
    o.source_batch_id,
    o.dbt_valid_from,
    o.dbt_valid_to,
    o.open_as_of,
    case
        -- текущая версия: нет следующей и нет удаления после открытия
        when o.next_open_as_of is null
             and (d.delete_as_of is null or d.delete_as_of < o.open_as_of)
            then null
        -- удаление не относится к этой версии: закрываем следующей версией
        when d.delete_as_of is null or d.delete_as_of < o.open_as_of
            then o.next_open_as_of
        -- следующей версии нет: закрываем удалением
        when o.next_open_as_of is null
            then d.delete_as_of
        -- закрываем тем, что случилось раньше: удаление или новая версия
        else least(d.delete_as_of, o.next_open_as_of)
    end as close_as_of
from ordered o
left join deletes d on d.accession = o.accession
