-- Текущий детальный срез совпадает с ODS по составу и значениям row_hash.
with ods as (

    select
        accession,
        row_hash
    from {{ source('ods', 'proteins') }}

),

mart as (

    select
        accession,
        row_hash
    from {{ ref('protein_current') }}

)

select
    coalesce(o.accession, m.accession) as accession,
    o.row_hash as ods_row_hash,
    m.row_hash as mart_row_hash
from ods o
full outer join mart m on m.accession = o.accession
where coalesce(o.row_hash, '') <> coalesce(m.row_hash, '')
