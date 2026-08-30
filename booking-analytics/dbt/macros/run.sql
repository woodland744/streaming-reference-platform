{# The run being built, as a SQL literal. The id must match [A-Za-z0-9_-]{1,64} (as ops.run
   enforces), so it can never break out of the literal. #}
{% macro run_id() -%}
  {%- set r = var('run_id') -%}
  {%- if not modules.re.fullmatch('[A-Za-z0-9_-]{1,64}', r) -%}
    {{ exceptions.raise_compiler_error("var run_id must match [A-Za-z0-9_-]{1,64}") }}
  {%- endif -%}
  '{{ r }}'::text
{%- endmacro %}

{# Rows of a run-scoped model that belong to this run. #}
{% macro this_run(relation) -%}
  (select * from {{ relation }} where run_id = {{ run_id() }})
{%- endmacro %}

{# The open end of a dimension interval (KTD: sentinel, never NULL). #}
{% macro open_end() -%}
  '9999-12-31T00:00:00Z'::timestamptz
{%- endmacro %}

{# The unknown member for an unresolved dimension (R18). #}
{% macro unknown() -%}
  'unknown'::text
{%- endmacro %}

{# Pre-hook of every model: a run is built only once ops.seal_manifest has sealed it, so a typo,
   an unsealed or a rolled-back run fails instead of building empty outputs (KTD51); and never
   again once it is published, so a published generation cannot change under its readers (KTD59). #}
{% macro assert_sealed() -%}
  do $assert_sealed$
  begin
    if not exists (select 1 from ops.run where run_id = {{ run_id() }}) then
      raise exception 'this run is not sealed: no ops.run row; seal it with ops.seal_manifest first'
        using errcode = 'invalid_parameter_value';
    end if;
    if exists (select 1 from ops.publication where run_id = {{ run_id() }}) then
      raise exception 'this run is published and cannot be rebuilt; seal a new run instead'
        using errcode = 'invalid_parameter_value';
    end if;
  end
  $assert_sealed$
{%- endmacro %}

{# The run this one builds on (KTD9, KTD61), as a SQL literal; required unless build_mode is full. #}
{% macro base_run_id() -%}
  {%- set r = var('base_run_id', '') -%}
  {%- if not modules.re.fullmatch('[A-Za-z0-9_-]{1,64}', r) -%}
    {{ exceptions.raise_compiler_error("var base_run_id must match [A-Za-z0-9_-]{1,64} when build_mode is not full") }}
  {%- endif -%}
  '{{ r }}'::text
{%- endmacro %}

{# full (every row from the manifest), incremental (affected keys recomputed, the rest copied from
   the base run) or backfill (the interval's keys recomputed over the published manifest). #}
{% macro build_mode() -%}
  {%- set m = var('build_mode', 'full') -%}
  {%- if m not in ('full', 'incremental', 'backfill') -%}
    {{ exceptions.raise_compiler_error("var build_mode must be full, incremental or backfill") }}
  {%- endif -%}
  {{ return(m) }}
{%- endmacro %}

{# A backfill bound (half-open UTC dates), as a SQL literal. #}
{% macro interval_bound(name) -%}
  {%- set d = var(name, '') -%}
  {%- if not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', d) -%}
    {{ exceptions.raise_compiler_error("var " ~ name ~ " must be a YYYY-MM-DD date for a backfill") }}
  {%- endif -%}
  '{{ d }}'::date
{%- endmacro %}

{# KTD9 incremental and backfill builds (KTD61): the rows of `computed` whose key is affected,
   plus every other row of the base run copied unchanged under this run. In full mode, all of
   `computed`. `key` is an SQL expression over the model's columns, compared as text and
   null-safely (a mart group whose region is NULL has a NULL key, which IN and NOT IN would drop
   from both sides). #}
{% macro carry_forward(computed, kind, key, affected='affected') %}
  {%- if build_mode() == 'full' -%}
    {{ computed }}
  {%- else -%}
    {%- set cols = [] -%}
    {%- if execute -%}
      {%- for c in adapter.get_columns_in_relation(this) if c.name != 'run_id' -%}
        {%- do cols.append(adapter.quote(c.name)) -%}
      {%- endfor -%}
    {%- endif -%}
    with computed as ({{ computed }}),
    keys as (select a.key as affected_key from {{ ref(affected) }} as a
             where a.run_id = {{ run_id() }} and a.kind = '{{ kind }}')
    select c.* from computed as c
    where exists (select 1 from keys as k where k.affected_key is not distinct from ({{ key }})::text)
    union all
    select {{ run_id() }} as run_id{% for c in cols %}, b.{{ c }}{% endfor %}
    from {{ this }} as b
    where b.run_id = {{ base_run_id() }}
      and not exists (select 1 from keys as k where k.affected_key is not distinct from ({{ key }})::text)
  {%- endif -%}
{% endmacro %}
