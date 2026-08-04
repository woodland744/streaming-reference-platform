-- Raw fee entries of this run, with load_seq (source commit order).
select
  {{ run_id() }} as run_id,
  f.load_seq, f.fee_entry_id, f.booking_id, f.property_id, f.entry_type, f.fee_minor, f.currency,
  f.effective_at, f.reversed_entry_id, f.content_hash
from {{ source('ops', 'manifest_fee') }} as m
join {{ source('source', 'fee_entry') }} as f
  on f.load_seq = m.load_seq and f.content_hash = m.content_hash
where m.run_id = {{ run_id() }}
