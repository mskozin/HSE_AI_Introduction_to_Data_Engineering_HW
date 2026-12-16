select accession
from {{ ref('protein_versions') }}
where is_current
group by accession
having count(*) > 1
