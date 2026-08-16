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
