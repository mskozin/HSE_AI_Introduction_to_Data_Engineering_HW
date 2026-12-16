-- Ключ витрины EC-классов уникален: (as_of_date, ec_class).
select
    as_of_date,
    ec_class,
    count(*) as rows_count
from {{ ref('ec_snapshot_stats') }}
group by 1, 2
having count(*) > 1
