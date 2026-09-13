-- Rejected fee entries with their reason (R20).
select run_id, load_seq, fee_entry_id, content_hash, reason
from {{ this_run(ref('fee_decision')) }} as d
where decision = 'rejected'
