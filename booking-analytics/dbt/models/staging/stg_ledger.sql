-- Accepted booking events of this run: the ledger rows its manifest names, matched on event_id
-- and envelope hash.
select
  {{ run_id() }} as run_id,
  l.event_id, l.booking_id, l.booking_version, l.event_type, l.event_time, l.booked_at,
  l.customer_id, l.property_id, l.status, l.amount_minor, l.currency
from {{ source('ops', 'manifest_ledger') }} as m
join {{ source('ingest', 'ledger') }} as l
  on l.event_id = m.event_id and l.envelope_hash = m.envelope_hash
where m.run_id = {{ run_id() }}
