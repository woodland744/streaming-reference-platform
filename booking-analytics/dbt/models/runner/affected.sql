-- The keys an incremental or backfill run recomputes (KTD9, KTD61); empty in full mode. Every
-- other row of the carried models is copied from the base run. Kinds:
--   event (event_id), customer and property (natural_key), booking (booking_id), fee (load_seq of
--   fee_decision) and fee_fact (load_seq of fct_booking_fee).
-- Incremental: what the manifest added over the base manifest, and what depends on it: bookings
-- with new events or whose customer or property changed; every entry of a fee group (an earned
-- entry and its reversals) that gained an entry, every entry sharing a fee_entry_id with a new
-- one, and every reversal of a new entry; fee facts of those entries and of fees whose booking
-- or property changed.
-- Backfill [interval_from, interval_to): bookings booked in the interval (in this run or in the
-- base), their events, fee groups with an entry effective in the interval, and their fee facts.
{% set mode = build_mode() %}
with latest as (
  select distinct on (booking_id) booking_id, customer_id, property_id, booked_at
  from {{ this_run(ref('stg_ledger')) }} as l
  order by booking_id, booking_version desc
), fees as (
  select f.*, coalesce(f.reversed_entry_id, f.fee_entry_id) as fee_group
  from {{ this_run(ref('stg_fee_entry')) }} as f
)
{% if mode == 'incremental' %}
, new_events as (
  select l.event_id, l.booking_id from {{ this_run(ref('stg_ledger')) }} as l
  where not exists (select 1 from {{ source('ops', 'manifest_ledger') }} as m
                    where m.run_id = {{ base_run_id() }} and m.event_id = l.event_id)
), changed_dims as (
  select distinct d.dimension_name, d.natural_key from {{ this_run(ref('stg_dimension_revision')) }} as d
  where not exists (select 1 from {{ source('ops', 'manifest_dimension') }} as m
                    where m.run_id = {{ base_run_id() }} and m.load_seq = d.load_seq)
), new_fees as (
  select f.* from fees as f
  where not exists (select 1 from {{ source('ops', 'manifest_fee') }} as m
                    where m.run_id = {{ base_run_id() }} and m.load_seq = f.load_seq)
), bookings as (
  select booking_id from new_events
  union
  select l.booking_id from latest as l
  join changed_dims as d on (d.dimension_name = 'customer' and d.natural_key = l.customer_id)
                         or (d.dimension_name = 'property' and d.natural_key = l.property_id)
), fee_keys as (
  select f.load_seq from fees as f
  where f.fee_group in (select fee_group from new_fees) or f.fee_entry_id in (select fee_entry_id from new_fees)
     -- a reversal of a new entry (Z of a newly arrived reversal Y): its decision depends on its parent
     or f.reversed_entry_id in (select fee_entry_id from new_fees)
), fee_facts as (
  select load_seq from fee_keys
  union
  select f.load_seq from fees as f
  where f.booking_id in (select booking_id from bookings)
     or f.property_id in (select natural_key from changed_dims where dimension_name = 'property')
)
select {{ run_id() }} as run_id, 'event' as kind, event_id as key from new_events
union all select {{ run_id() }}, dimension_name, natural_key from changed_dims
union all select {{ run_id() }}, 'booking', booking_id from bookings
union all select {{ run_id() }}, 'fee', load_seq::text from fee_keys
union all select {{ run_id() }}, 'fee_fact', load_seq::text from fee_facts
{% elif mode == 'backfill' %}
, bookings as (
  select l.booking_id from latest as l
  where (l.booked_at at time zone 'UTC')::date >= {{ interval_bound('interval_from') }}
    and (l.booked_at at time zone 'UTC')::date < {{ interval_bound('interval_to') }}
  union
  -- the base run's facts, read without ref(): fct_booking itself depends on this model
  select b.booking_id from {{ target.schema }}.fct_booking as b
  where b.run_id = {{ base_run_id() }}
    and (b.booked_at at time zone 'UTC')::date >= {{ interval_bound('interval_from') }}
    and (b.booked_at at time zone 'UTC')::date < {{ interval_bound('interval_to') }}
), fee_keys as (
  select f.load_seq from fees as f
  where f.fee_group in (select fee_group from fees
                        where (effective_at at time zone 'UTC')::date >= {{ interval_bound('interval_from') }}
                          and (effective_at at time zone 'UTC')::date < {{ interval_bound('interval_to') }})
), fee_facts as (
  select load_seq from fee_keys
  union
  select f.load_seq from fees as f where f.booking_id in (select booking_id from bookings)
)
select {{ run_id() }} as run_id, 'event' as kind, l.event_id as key
from {{ this_run(ref('stg_ledger')) }} as l where l.booking_id in (select booking_id from bookings)
union all select {{ run_id() }}, 'booking', booking_id from bookings
union all select {{ run_id() }}, 'fee', load_seq::text from fee_keys
union all select {{ run_id() }}, 'fee_fact', load_seq::text from fee_facts
{% else %}
select {{ run_id() }} as run_id, null::text as kind, null::text as key where false
{% endif %}
