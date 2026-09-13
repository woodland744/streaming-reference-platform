-- R20 for this run: every staged or applied fee entry is decided once, accepted reversals never
-- exceed their earned parent, and only accepted entries reach the fee fact.
select 'reversals exceed parent' as problem, p.fee_entry_id
from {{ this_run(ref('fct_booking_fee')) }} as p
join {{ this_run(ref('fct_booking_fee')) }} as r on r.reversed_entry_id = p.fee_entry_id
group by p.fee_entry_id, p.fee_minor
having sum(-r.fee_minor) > p.fee_minor
union all
select 'decision count differs from staged entries', null
having (select count(*) from {{ this_run(ref('fee_decision')) }} as d)
    <> (select count(*) from {{ this_run(ref('stg_fee_entry')) }} as s)
union all
select 'fee fact differs from accepted decisions', null
having (select count(*) from {{ this_run(ref('fct_booking_fee')) }} as f)
    <> (select count(*) from {{ this_run(ref('fee_decision')) }} as d where decision = 'accepted')
