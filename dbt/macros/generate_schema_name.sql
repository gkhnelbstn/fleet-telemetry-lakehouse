{#- Use a model's custom schema as-is (gold, not gold_gold), the way the layers are named. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
