-- Each model's grain is unique within this run.
{% set grains = {
  'fct_booking_event': 'event_id',
  'fct_booking': 'booking_id',
  'dim_customer_history': 'natural_key, valid_from',
  'dim_property_history': 'natural_key, valid_from',
  'dimension_conflict': 'load_seq',
  'fee_decision': 'load_seq',
  'fct_booking_fee': 'fee_entry_id',
  'mart_booking_daily': 'date, region, currency',
  'mart_fee_daily': 'date, region, currency'} %}
{% for model, grain in grains.items() %}
select '{{ model }}' as model, count(*) as copies
from {{ this_run(ref(model)) }} as m
group by {{ grain }}
having count(*) > 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
