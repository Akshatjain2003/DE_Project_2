{#- A silver table at the Iceberg snapshot named in the newest publication.
    `source()` keeps the lineage; VERSION AS OF keeps all tables at the same point in time. -#}
{% macro published(table) -%}
  {%- set source_relation = source('silver', table) -%}
  {%- if execute and var('snapshots', {}).get(table) is none -%}
    {{ exceptions.raise_compiler_error("No published snapshot for " ~ table ~ ". Run dbt with `ledger-cdc gold`.") }}
  {%- endif -%}
  {{ source_relation }} VERSION AS OF {{ var('snapshots', {}).get(table, 0) }}
{%- endmacro %}
