{{ config(materialized='view') }}

select *
from {{ ref('protein_versions') }}
where is_current
