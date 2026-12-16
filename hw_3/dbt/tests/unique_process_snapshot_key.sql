-- Ключ витрины процессов уникален: (as_of_date, keyword).
select
    as_of_date,
    keyword,
    count(*) as rows_count
from {{ ref('process_snapshot_stats') }}
group by 1, 2
having count(*) > 1
