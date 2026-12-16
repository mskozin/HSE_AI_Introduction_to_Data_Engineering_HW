-- Сверка агрегата с деталями: сумма по EC-классам равна числу строк детального среза.
with stats as (

    select
        as_of_date,
        sum(proteins) as proteins
    from {{ ref('ec_snapshot_stats') }}
    group by as_of_date

),

detail as (

    select
        as_of_date,
        count(*) as proteins
    from {{ ref('as_of_proteins') }}
    group by as_of_date

)

select
    coalesce(s.as_of_date, d.as_of_date) as as_of_date,
    s.proteins as stats_proteins,
    d.proteins as detail_proteins
from stats s
full outer join detail d on d.as_of_date = s.as_of_date
where coalesce(s.proteins, -1) <> coalesce(d.proteins, -1)
