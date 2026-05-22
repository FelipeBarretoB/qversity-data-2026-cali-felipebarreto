{% macro clean_numeric(column_name, data_type='DOUBLE PRECISION') %}
    CAST(
        CASE 
            WHEN {{ column_name }} IS NULL THEN NULL
            WHEN TRIM(CAST({{ column_name }} AS VARCHAR)) = '' THEN NULL
            WHEN TRIM(UPPER(CAST({{ column_name }} AS VARCHAR))) IN ('N/A', 'NA', 'NULL', 'NONE') THEN NULL
            ELSE 
                -- Step 3: Replace regional comma separators with standard dots for final casting
                REPLACE(
                    -- Step 2: Strip any character that is NOT a digit, dot, comma, minus sign, or scientific notation 'E/e'
                    REGEXP_REPLACE(
                        -- Step 1: Clean basic whitespace pads
                        TRIM(CAST({{ column_name }} AS VARCHAR)),
                        '[^0-9.,eE-]', 
                        '', 
                        'g'
                    ),
                    ',',
                    '.'
                )
        END AS {{ data_type }}
    )
{% endmacro %}
