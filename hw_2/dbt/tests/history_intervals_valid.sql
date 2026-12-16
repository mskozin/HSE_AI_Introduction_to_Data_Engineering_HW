select accession, version_key
from {{ ref('protein_versions') }}
where valid_from is null
   or (valid_to is not null and valid_to <= valid_from)
