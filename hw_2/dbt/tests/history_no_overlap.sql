with versions as (
    select accession, version_key, valid_from, valid_to
    from {{ ref('protein_versions') }}
)
select
    a.accession,
    a.version_key as version_a,
    b.version_key as version_b
from versions a
join versions b
  on a.accession = b.accession
 and a.version_key < b.version_key
where a.valid_from < coalesce(b.valid_to, 'infinity'::timestamptz)
  and b.valid_from < coalesce(a.valid_to, 'infinity'::timestamptz)
