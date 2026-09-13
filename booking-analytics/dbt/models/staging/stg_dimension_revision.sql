-- Raw dimension revisions of this run, with load_seq (source commit order).
select
  {{ run_id() }} as run_id,
  d.load_seq, d.dimension_name, d.natural_key, d.revision, d.valid_from, d.recorded_at, d.attributes,
  d.content_hash
from {{ source('ops', 'manifest_dimension') }} as m
join {{ source('source', 'dimension_revision') }} as d
  on d.load_seq = m.load_seq and d.content_hash = m.content_hash
where m.run_id = {{ run_id() }}
