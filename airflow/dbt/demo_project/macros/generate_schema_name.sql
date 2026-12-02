{#
    Override dbt default (<target.schema>_<custom>) -> use custom schema as-is.
    +schema: staging  =>  schema "staging" (not "analytics_staging")
    +schema: marts    =>  schema "marts"   (not "analytics_marts")
    Models/seeds without +schema fall back to target.schema (profile "schema").
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
