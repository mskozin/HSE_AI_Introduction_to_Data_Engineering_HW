-- Витрина для KPI: только актуальный срез as_of.
{{ config(materialized='view') }}

select *
from {{ ref('ec_snapshot_stats') }}
where as_of_date = (select max(as_of_date) from {{ ref('ec_snapshot_stats') }})
