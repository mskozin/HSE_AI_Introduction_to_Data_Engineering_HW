-- Сводка по срезам: размер каталога и состав изменений каждого пакета.
{{ config(materialized='view') }}

with snaps as (

    select
        as_of::date as as_of_date,
        batch_id,
        records_count
    from {{ source('stg', 'snapshots') }}

),

changes as (

    select
        batch_id,
        count(*) filter (where operation = 'INSERT') as inserts,
        count(*) filter (where operation = 'UPDATE') as updates,
        count(*) filter (where operation = 'DELETE') as deletes
    from {{ source('ods', 'change_log') }}
    group by batch_id

),

totals as (

    select
        as_of_date,
        sum(proteins) as proteins,
        sum(isoforms) as isoforms
    from {{ ref('ec_snapshot_stats') }}
    group by as_of_date

)

select
    s.as_of_date,
    s.batch_id,
    s.records_count as source_records,
    t.proteins,
    t.isoforms,
    coalesce(c.inserts, 0) as inserts,
    coalesce(c.updates, 0) as updates,
    coalesce(c.deletes, 0) as deletes
from snaps s
left join changes c on c.batch_id = s.batch_id
left join totals t on t.as_of_date = s.as_of_date
