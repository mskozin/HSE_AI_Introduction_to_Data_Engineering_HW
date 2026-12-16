-- Витрина 2: as_of_date × биологический процесс (keyword).
{{ config(materialized='table') }}

with exploded as (

    select
        as_of_date,
        accession,
        is_isoform,
        sequence_length,
        mass,
        nullif(trim(keyword), '') as keyword
    from {{ ref('as_of_proteins') }}
    cross join lateral regexp_split_to_table(coalesce(keywords, ''), ',\s*') as keyword

)

select
    as_of_date,
    keyword,
    count(distinct accession) as proteins,
    count(distinct accession) filter (where is_isoform) as isoforms,
    sum(sequence_length) as total_sequence_length,
    case when count(distinct accession) > 0
         then round(sum(sequence_length)::numeric / count(distinct accession), 1)
         else 0
    end as avg_sequence_length
from exploded
where keyword is not null
group by 1, 2
