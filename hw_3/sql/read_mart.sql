-- Запросы для чтения витрин ДЗ3. Запускать в DBeaver (localhost:35432, p450_dm)
-- или через tools: docker compose run --rm tools python /app/scripts/sql.py --file /app/sql/read_mart.sql

-- 1. Ключи и строки витрины EC-классов
select as_of_date, ec_class, proteins, isoforms, share_isoforms,
       avg_sequence_length, avg_mass
from dm.ec_snapshot_stats
order by as_of_date, ec_class;

-- 2. Сводка по срезам
select * from dm.snapshot_summary order by as_of_date;

-- 3. Динамика общего числа белков
select as_of_date, sum(proteins) as proteins, sum(isoforms) as isoforms
from dm.ec_snapshot_stats
group by as_of_date
order by as_of_date;

-- 4. KPI актуального среза
select sum(proteins) as proteins, sum(isoforms) as isoforms,
       round(sum(isoforms)::numeric / nullif(sum(proteins), 0), 4) as share_isoforms
from dm.ec_latest_stats;

-- 5. Топ биологических процессов
select as_of_date, keyword, proteins, isoforms, avg_sequence_length
from dm.process_snapshot_stats
where as_of_date = (select max(as_of_date) from dm.process_snapshot_stats)
order by proteins desc, keyword
limit 10;

-- 6. Сверка BI и SQL: EC-класс 1, актуальный срез
select sum(proteins) as proteins, sum(isoforms) as isoforms
from dm.ec_latest_stats
where ec_class = '1';
