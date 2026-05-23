{% macro clean_boolean(column_name) %}
    CAST(
        CASE
            WHEN {{ column_name }} IS NULL THEN FALSE
            -- Evaluate all possible true variations from the source alphanumeric strings
            WHEN UPPER(TRIM(CAST({{ column_name }} AS VARCHAR))) IN ('1', 'Y', 'YES', 'T', 'TRUE', 'SI', 'S', 'ACTIVO') THEN TRUE
            -- Fallback defaults to FALSE for zeros, negative matches, and corrupt data frames
            ELSE FALSE 
        END AS BOOLEAN
    )
{% endmacro %}
