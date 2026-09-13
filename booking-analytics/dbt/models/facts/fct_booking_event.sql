-- One row per accepted booking event in the run's manifest.
{% set computed %}
select * from {{ this_run(ref('stg_ledger')) }} as l
{% endset %}
{{ carry_forward(computed, 'event', "event_id") }}
