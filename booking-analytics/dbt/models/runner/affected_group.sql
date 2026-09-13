-- The mart groups (UTC date, region, currency) an incremental or backfill run recomputes
-- (KTD9, KTD61): both the old and the new group of every affected booking and fee fact, and in a
-- backfill every group dated in the interval. Kinds booking_group and fee_group; the key is
-- 'date|region|currency'. Empty in full mode.
{% set mode = build_mode() %}
{% if mode == 'full' %}
select {{ run_id() }} as run_id, null::text as kind, null::text as key where false
{% else %}
with booking_keys as (
  select a.key from {{ ref('affected') }} as a where a.run_id = {{ run_id() }} and a.kind = 'booking'
), fee_keys as (
  select a.key from {{ ref('affected') }} as a where a.run_id = {{ run_id() }} and a.kind = 'fee_fact'
), bookings as (
  select b.booked_at, b.property_region, b.currency from {{ ref('fct_booking') }} as b
  where b.run_id in ({{ run_id() }}, {{ base_run_id() }}) and b.booking_id in (select key from booking_keys)
), fees as (
  select f.effective_at, f.property_region, f.currency from {{ ref('fct_booking_fee') }} as f
  where f.run_id in ({{ run_id() }}, {{ base_run_id() }}) and f.load_seq::text in (select key from fee_keys)
)
select distinct {{ run_id() }} as run_id, 'booking_group' as kind,
       (booked_at at time zone 'UTC')::date::text || '|' || property_region || '|' || currency as key
from bookings
union
select distinct {{ run_id() }}, 'fee_group',
       (effective_at at time zone 'UTC')::date::text || '|' || property_region || '|' || currency
from fees
{% if mode == 'backfill' %}
union
select distinct {{ run_id() }}, 'booking_group', m.date::text || '|' || m.region || '|' || m.currency
from {{ target.schema }}.mart_booking_daily as m
where m.run_id = {{ base_run_id() }} and m.date >= {{ interval_bound('interval_from') }} and m.date < {{ interval_bound('interval_to') }}
union
select distinct {{ run_id() }}, 'fee_group', m.date::text || '|' || m.region || '|' || m.currency
from {{ target.schema }}.mart_fee_daily as m
where m.run_id = {{ base_run_id() }} and m.date >= {{ interval_bound('interval_from') }} and m.date < {{ interval_bound('interval_to') }}
{% endif %}
{% endif %}
