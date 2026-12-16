-- Витрина 1: as_of_date × EC-класс.
-- Полный пересчёт при первом запуске, затем инкрементально: delete+insert по ключу,
-- пересчитываются только последний и новые срезы as_of.
{{ config(
    materialized='incremental',
    unique_key=['as_of_date', 'ec_class'],
    incremental_strategy='delete+insert',
    on_schema_change='sync_all_columns',
    post_hook="create index if not exists ix_dm_ec_snapshot_stats_as_of_ec on {{ this }} (as_of_date, ec_class)"
) }}

with base as (

    select
        as_of_date,
        accession,
        is_isoform,
        sequence_length,
        mass,
        coalesce(
            nullif(trim(split_part(ec_numbers, ',', 1)), ''),
            '(без EC)'
        ) as ec_number_first
    from {{ ref('as_of_proteins') }}
    {% if is_incremental() %}
    where as_of_date >= (select coalesce(max(as_of_date), date '1900-01-01') from {{ this }})
    {% endif %}

),

grouped as (

    select
        as_of_date,
        split_part(ec_number_first, '.', 1) as ec_class,
        count(distinct accession) as proteins,
        count(distinct accession) filter (where is_isoform) as isoforms,
        count(distinct accession) filter (where mass is not null) as proteins_with_mass,
        sum(sequence_length) as total_sequence_length,
        sum(mass) filter (where mass is not null) as total_mass
    from base
    group by 1, 2

)

select
    as_of_date,
    ec_class,
    proteins,
    isoforms,
    case when proteins > 0
         then round(isoforms::numeric / proteins, 4)
         else 0
    end as share_isoforms,
    total_sequence_length,
    case when proteins > 0
         then round(total_sequence_length::numeric / proteins, 1)
         else 0
    end as avg_sequence_length,
    proteins_with_mass,
    total_mass,
    case when proteins_with_mass > 0
         then round(total_mass::numeric / proteins_with_mass, 1)
         else 0
    end as avg_mass
from grouped
