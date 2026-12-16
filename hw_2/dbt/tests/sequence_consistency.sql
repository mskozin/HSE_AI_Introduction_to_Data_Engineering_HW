select accession
from {{ ref('current_proteins') }}
where sequence_length <> length(sequence)
   or sequence !~ '^[ACDEFGHIKLMNPQRSTVWYXBZUO]+$'
