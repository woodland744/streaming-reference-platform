{# KTD9's incremental delete+insert on run_id (KTD52): the first build creates the table; later
   builds delete this run's rows and insert them again, in the model's one transaction. dbt's own
   incremental materialization stages through a temporary table, which no login role may create
   (KTD44), so this one does without. Before replacing rows it compares the model's columns, names
   and types in order, with the table's, through a throwaway view of the model, and fails on any
   difference: an INSERT would otherwise cast a changed type silently. Every table gets an index on
   run_id once (KTD67): the delete, this_run() and the carried rows of the base run all select by
   run, and a table holds every retained generation. #}
{% materialization run_scoped, adapter='postgres' %}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set existing = load_cached_relation(this) -%}
  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {%- if existing is none -%}
    {%- set build_sql = get_create_table_as_sql(False, target_relation, sql) -%}
  {%- else -%}
    {%- set probe = api.Relation.create(database=this.database, schema=this.schema,
                                        identifier=this.identifier ~ '__columns', type='view') -%}
    {% call statement('column_probe') -%}
      drop view if exists {{ probe }};
      create view {{ probe }} as {{ sql }}
    {%- endcall %}
    {%- set model_columns = column_signature(probe) -%}
    {%- set table_columns = column_signature(target_relation) -%}
    {% call statement('drop_column_probe') -%}
      drop view {{ probe }}
    {%- endcall %}
    {%- if model_columns != table_columns -%}
      {{ exceptions.raise_compiler_error("columns of " ~ this ~ " changed (names or types); drop the table to rebuild it") }}
    {%- endif -%}
    {%- set quoted = [] -%}
    {%- for c in model_columns -%}{%- do quoted.append(adapter.quote(c[0])) -%}{%- endfor -%}
    {%- set columns = quoted | join(', ') -%}
    {%- set build_sql -%}
      delete from {{ target_relation }} where run_id = {{ run_id() }};
      insert into {{ target_relation }} ({{ columns }}) select {{ columns }} from ({{ sql }}) as model
    {%- endset -%}
  {%- endif -%}
  {% call statement('main') -%}
    {{ build_sql }}
  {%- endcall %}
  {%- set index_name = this.identifier ~ '_run_id' -%}
  {%- set indexed = run_query("select 1 from pg_catalog.pg_indexes where schemaname = '" ~ this.schema
                              ~ "' and indexname = '" ~ index_name ~ "'") -%}
  {%- if indexed.rows | length == 0 %}
  {% call statement('run_id_index') -%}
    create index {{ adapter.quote(index_name) }} on {{ target_relation }} (run_id)
  {%- endcall %}
  {%- endif %}
  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit() %}
  {{ run_hooks(post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}

{# [(name, type)] of a relation's columns in order, types as format_type prints them. #}
{% macro column_signature(relation) %}
  {%- set rows = run_query(
        "select attname::text, format_type(atttypid, atttypmod) from pg_catalog.pg_attribute"
        ~ " where attrelid = '" ~ relation.include(database=False) ~ "'::regclass and attnum > 0 and not attisdropped order by attnum") -%}
  {{ return(rows.rows | map('list') | list) }}
{% endmacro %}
