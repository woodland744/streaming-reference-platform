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
