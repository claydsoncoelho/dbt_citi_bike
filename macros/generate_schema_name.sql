{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- set target_name_lower = target.name | lower -%}

    {%- if target_name_lower|trim == 'prod' -%}
        {%- if custom_schema_name is none or custom_schema_name | trim == '' -%}
            {{ default_schema | trim }}
        {%- else -%}
            {{ custom_schema_name | trim }}
        {%- endif -%}

    {%- else -%}
        {%- if custom_schema_name is none or custom_schema_name | trim == '' -%}
            {{ default_schema | trim }}
        {%- else -%}
            {{ default_schema | trim }}_{{ custom_schema_name | trim }}
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}