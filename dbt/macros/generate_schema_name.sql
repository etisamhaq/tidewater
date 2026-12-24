{# Use the configured schema name as-is (silver, gold) instead of dbt's
   default "<target>_<custom>" prefixing. The dev target is the exception:
   each developer builds into dev_<DBT_DEV_NAME>_<schema>, so experiments never touch
   the shared silver and gold tables. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- set name = custom_schema_name | trim if custom_schema_name else target.schema -%}
  {%- if target.name == 'dev' -%}
    dev_{{ env_var('DBT_DEV_NAME') | lower | replace('-', '_') | replace('.', '_') }}_{{ name }}
  {%- else -%}
    {{ name }}
  {%- endif -%}
{%- endmacro %}
