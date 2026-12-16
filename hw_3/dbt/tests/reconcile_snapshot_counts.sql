-- Содержательная сверка: сумма белков по EC-классам равна числу записей пакета.
with expected as (

    select
        as_of::date as as_of_date,
        records_count
    from {{ source('stg', 'snapshots') }}

),

actual as (

    select
        as_of_date,
        sum(proteins) as proteins
    from {{ ref('ec_snapshot_stats') }}
    group by as_of_date

)

select
    coalesce(e.as_of_date, a.as_of_date) as as_of_date,
    e.records_count as expected_proteins,
    a.proteins as actual_proteins
from expected e
full outer join actual a on a.as_of_date = e.as_of_date
where coalesce(e.records_count, -1) <> coalesce(a.proteins, -1)
