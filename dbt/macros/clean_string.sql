{% macro clean_string(column_name, max_length=255) %}
    CAST(
        CASE 
            WHEN {{ column_name }} IS NULL THEN NULL
            WHEN TRIM({{ column_name }}) = '' THEN NULL
            WHEN TRIM(UPPER({{ column_name }})) IN ('N/A', 'NA', 'NULL') THEN NULL
            ELSE TRIM({{ column_name }})
        END AS VARCHAR({{ max_length }})
    )
{% endmacro %}
