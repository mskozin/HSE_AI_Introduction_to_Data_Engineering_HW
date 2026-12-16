-- Значения для сверки с дашбордом Superset при тех же фильтрах.
select 'KPI актуальный срез' as check_name,
       sum(proteins) as proteins,
       sum(isoforms) as isoforms
from dm.ec_latest_stats
union all
select 'KPI актуальный срез, EC-класс 1',
       sum(proteins),
       sum(isoforms)
from dm.ec_latest_stats
where ec_class = '1'
union all
select 'Динамика ' || as_of_date::text,
       sum(proteins),
       sum(isoforms)
from dm.ec_snapshot_stats
group by as_of_date
order by 1
