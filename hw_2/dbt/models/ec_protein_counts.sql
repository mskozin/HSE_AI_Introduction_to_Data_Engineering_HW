{{ config(materialized='table') }}

select
    coalesce(ec_numbers, '(без EC)') as ec_numbers,
    count(*)                          as proteins,
    round(avg(sequence_length), 1)    as avg_length,
    min(sequence_length)              as min_length,
    max(sequence_length)              as max_length
from {{ ref('current_proteins') }}
group by 1
