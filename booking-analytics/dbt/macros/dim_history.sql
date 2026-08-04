{# SCD2 history of one dimension (R16, R19): per (key, valid_from) the highest revision wins
   (ties: the first committed), and each interval ends at the key's next valid_from or the
   open-end sentinel. recorded_at never becomes a boundary. #}
{% macro dim_history(dimension, attribute) %}
with chosen as (
  select distinct on (natural_key, valid_from)
    natural_key, revision, valid_from, recorded_at, attributes ->> '{{ attribute }}' as {{ attribute }}
  from {{ this_run(ref('stg_dimension_revision')) }} as d
  where dimension_name = '{{ dimension }}'
  order by natural_key, valid_from, revision desc, load_seq
), bounded as (
  select *, lead(valid_from) over (partition by natural_key order by valid_from) as next_from
  from chosen
)
select
  {{ run_id() }} as run_id,
  natural_key, revision, valid_from,
  coalesce(next_from, {{ open_end() }}) as valid_to,
  next_from is null as is_current,
  recorded_at, {{ attribute }}
from bounded
{% endmacro %}
