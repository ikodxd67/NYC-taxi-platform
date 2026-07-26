{#
  Переопределяем стандартное поведение dbt: по умолчанию dbt-postgres склеивает
  имя как <target_schema>_<custom_schema> (то есть public_staging / public_analytics).
  Нам же нужны чистые medallion-схемы, заранее созданные в init-databases.sh:
  staging и analytics. Если +schema у модели не задан — используем схему из профиля.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema | trim }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
