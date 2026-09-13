-- Dimension identities (dimension, key, revision) that the run holds with more than one payload.
-- Every payload of such an identity is recorded here and left out of the history: a conflicting
-- identity is never resolved by picking one of its payloads (KTD53). An identical re-delivery is
-- not a conflict; the loader stores it once.
with conflicting as (
  select dimension_name, natural_key, revision
  from {{ this_run(ref('stg_dimension_revision')) }} as d
  group by dimension_name, natural_key, revision
  having count(*) > 1
)
select d.run_id, d.load_seq, d.dimension_name, d.natural_key, d.revision, d.content_hash,
       'dimension_conflict' as reason
from {{ this_run(ref('stg_dimension_revision')) }} as d
join conflicting using (dimension_name, natural_key, revision)
