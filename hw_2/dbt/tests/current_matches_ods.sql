select coalesce(c.accession, o.accession) as accession
from {{ ref('current_protein_versions') }} c
full outer join {{ source('ods', 'proteins') }} o
  on c.accession = o.accession
where c.row_hash is distinct from o.row_hash
