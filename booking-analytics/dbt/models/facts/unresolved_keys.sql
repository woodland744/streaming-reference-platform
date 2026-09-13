-- Every reference the run could not resolve (R18): dimension versions of bookings at booked_at
-- and of fees at effective_at, fee bookings, and parents of staged reversals.
select run_id, 'customer' as kind, customer_id as key, booked_at as as_of, booking_id as referenced_by
from {{ this_run(ref('fct_booking')) }} as b where not customer_resolved
union all
select run_id, 'property', property_id, booked_at, booking_id
from {{ this_run(ref('fct_booking')) }} as b where not property_resolved
union all
select run_id, 'property', property_id, effective_at, fee_entry_id
from {{ this_run(ref('fct_booking_fee')) }} as f where not property_resolved
union all
select run_id, 'fee_booking', booking_id, null, fee_entry_id
from {{ this_run(ref('fct_booking_fee')) }} as f where not booking_resolved
union all
select run_id, 'reversal_parent', reversed_entry_id, null, fee_entry_id
from {{ this_run(ref('fee_decision')) }} as d where decision = 'staged'
