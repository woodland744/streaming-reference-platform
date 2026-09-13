-- R23 for this run: marts add up to their facts, so fees never multiply bookings or the reverse.
select 'booking mart differs from fct_booking' as problem
having (select coalesce(sum(bookings), 0) from {{ this_run(ref('mart_booking_daily')) }} as m)
    <> (select count(*) from {{ this_run(ref('fct_booking')) }} as b where status <> 'deleted')
    or (select coalesce(sum(active_booking_value_minor), 0) from {{ this_run(ref('mart_booking_daily')) }} as m)
    <> (select coalesce(sum(amount_minor), 0) from {{ this_run(ref('fct_booking')) }} as b where status = 'confirmed')
union all
select 'fee mart differs from fct_booking_fee'
having (select coalesce(sum(net_fee_minor), 0) from {{ this_run(ref('mart_fee_daily')) }} as m)
    <> (select coalesce(sum(fee_minor), 0) from {{ this_run(ref('fct_booking_fee')) }} as f)
