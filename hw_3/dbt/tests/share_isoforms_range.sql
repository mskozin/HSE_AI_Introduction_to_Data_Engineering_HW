-- Доля изоформ лежит в диапазоне 0..1 и не превышает число белков.
select
    as_of_date,
    ec_class,
    proteins,
    isoforms,
    share_isoforms
from {{ ref('ec_snapshot_stats') }}
where share_isoforms < 0
   or share_isoforms > 1
   or isoforms > proteins
