{# KTD9's incremental delete+insert on run_id (KTD51): the first build creates the table; later
   builds delete this run's rows and insert them again, in the model's one transaction. dbt's own
   incremental materialization stages through a temporary table, which no login role may create
   (KTD44), so this one does without. A model whose columns differ from its table fails. #}
{% materialization run_scoped, adapter='postgres' %}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set existing = load_cached_relation(this) -%}
  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {%- if existing is none -%}
    {%- set build_sql = get_create_table_as_sql(False, target_relation, sql) -%}
  {%- else -%}
    {%- set model_columns = get_columns_in_query(sql) -%}
    {%- set table_columns = adapter.get_columns_in_relation(existing) | map(attribute='name') | list -%}
    {%- if model_columns != table_columns -%}
      {{ exceptions.raise_compiler_error("columns of " ~ this ~ " changed; drop the table to rebuild it") }}
    {%- endif -%}
    {%- set quoted = [] -%}
    {%- for c in model_columns -%}{%- do quoted.append(adapter.quote(c)) -%}{%- endfor -%}
    {%- set columns = quoted | join(', ') -%}
    {%- set build_sql -%}
      delete from {{ target_relation }} where run_id = {{ run_id() }};
      insert into {{ target_relation }} ({{ columns }}) select {{ columns }} from ({{ sql }}) as model
    {%- endset -%}
  {%- endif -%}
  {% call statement('main') -%}
    {{ build_sql }}
  {%- endcall %}
  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit() %}
  {{ run_hooks(post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
