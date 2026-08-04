-- R16 for this run: per key, intervals do not overlap and are non-empty, exactly the last one is
-- current and ends at the sentinel, and every interval start (a sampled as-of time) matches
-- exactly one interval.
{% for dim in ['dim_customer_history', 'dim_property_history'] %}
select '{{ dim }}' as model, natural_key, 'overlap or empty' as problem
from {{ this_run(ref(dim)) }} as a
where valid_from >= valid_to
   or exists (select 1 from {{ this_run(ref(dim)) }} as b
              where b.natural_key = a.natural_key and b.valid_from <> a.valid_from
                and b.valid_from < a.valid_to and a.valid_from < b.valid_to)
union all
select '{{ dim }}', natural_key, 'not exactly one current row ending at the sentinel'
from {{ this_run(ref(dim)) }} as a
group by natural_key
having count(*) filter (where is_current) <> 1
    or count(*) filter (where is_current and valid_to = {{ open_end() }}) <> 1
    or count(*) filter (where valid_to = {{ open_end() }}) <> 1
union all
select '{{ dim }}', a.natural_key, 'as-of match count is not one'
from {{ this_run(ref(dim)) }} as a
join {{ this_run(ref(dim)) }} as b
  on b.natural_key = a.natural_key and b.valid_from <= a.valid_from and a.valid_from < b.valid_to
group by a.natural_key, a.valid_from
having count(*) <> 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
