-- Запросы для чтения результата каждого слоя HW2.
-- Запускать в DBeaver/psql к базе hw2_data (localhost:25432, de_user/de_password).

-- STG: принятые пакеты и число сырых строк
select s.batch_id, s.as_of, s.records_count, count(r.accession) as raw_rows
from stg.snapshots s
left join stg.proteins_raw r on r.batch_id = s.batch_id
group by s.batch_id, s.as_of, s.records_count
order by s.as_of;

-- ODS: текущее состояние
select count(*) as ods_rows from ods.proteins;
select accession, protein_name, sequence_length, ec_numbers, source_batch_id
from ods.proteins
order by accession
limit 10;

-- Инкремент: что изменилось в каждом пакете
select batch_id, operation, count(*) as changes
from ods.change_log
group by batch_id, operation
order by batch_id, operation;

-- Прогресс обработки
select pipeline_name, last_batch_id, last_as_of, last_run_id from ods.etl_state;

-- DDS: SCD2-история
select count(*) as versions,
       count(*) filter (where dbt_valid_to is null) as current_versions
from dds.protein_history;

-- Пример истории одного белка
select version_key, valid_from, valid_to, is_current, keywords
from dds.protein_versions
where accession = 'A0A087X1C5'
order by valid_from;

-- dbt-модель агрегата
select * from dds.ec_protein_counts order by proteins desc limit 10;

-- Опоздавшая запись: впервые появилась в batch_003, хотя её source_updated_at старее
-- as_of пакета batch_002. Проверяем, что она принята как INSERT по границе as_of пакета.
select accession, source_batch_id, source_updated_at
from ods.proteins
where accession = 'Q9Y6A2';
