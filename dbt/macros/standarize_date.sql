{% macro standardize_date(column_name, allow_future=False) %}
    CAST(
        CASE 
            WHEN {{ column_name }} IS NULL THEN NULL
            WHEN TRIM({{ column_name }}) = '' THEN NULL
            
            -- 1. Matches YYYY-MM-DD or YYYY/MM/DD variations (Starts with 4 digits)
            WHEN TRIM({{ column_name }}) ~ '^[0-9]{4}[-/][0-9]{2}[-/][0-9]{2}' 
                THEN 
                    CASE 
                        -- If the middle block split is greater than 12, it is physically inverted (YYYY-DD-MM)
                        WHEN CAST(SPLIT_PART(TRIM(REPLACE({{ column_name }}, '/', '-')), '-', 2) AS INTEGER) > 12
                        THEN TO_DATE(
                            SPLIT_PART(TRIM(REPLACE({{ column_name }}, '/', '-')), '-', 1) || '-' || 
                            SPLIT_PART(TRIM(REPLACE({{ column_name }}, '/', '-')), '-', 3) || '-' || 
                            SPLIT_PART(TRIM(REPLACE({{ column_name }}, '/', '-')), '-', 2), 
                            'YYYY-MM-DD'
                        )
                        ELSE 
                            {% if allow_future == True or allow_future == 'True' %}
                                TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'YYYY-MM-DD')
                            {% else %}
                                CASE 
                                    WHEN TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'YYYY-MM-DD') > CURRENT_DATE
                                    THEN 
                                        CASE
                                            WHEN CAST(SPLIT_PART(TRIM(REPLACE({{ column_name }}, '/', '-')), '-', 3) AS INTEGER) <= 12
                                            THEN TO_DATE(
                                                SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 1 FOR 4) || '-' || 
                                                SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 9 FOR 2) || '-' || 
                                                SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 6 FOR 2), 
                                                'YYYY-MM-DD'
                                            )
                                            ELSE CURRENT_DATE
                                        END
                                    ELSE TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'YYYY-MM-DD')
                                END
                            {% endif %}
                    END

            -- 2. Explicitly handles 'DD-MM-YYYY' or 'DD/MM/YYYY' when day > 12 (e.g., 25-07-2025)
            WHEN TRIM({{ column_name }}) ~ '^(1[3-9]|[23][0-9])[-/][0-9]{2}[-/][0-9]{4}' 
                THEN 
                    {% if allow_future == True or allow_future == 'True' %}
                        TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'DD-MM-YYYY')
                    {% else %}
                        CASE 
                            WHEN TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'DD-MM-YYYY') > CURRENT_DATE
                            THEN 
                                CASE
                                    WHEN CAST(SPLIT_PART(TRIM(REPLACE({{ column_name }}, '/', '-')), '-', 2) AS INTEGER) <= 12
                                    THEN TO_DATE(
                                        SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 4 FOR 2) || '-' || 
                                        SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 1 FOR 2) || '-' || 
                                        SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 7 FOR 4), 
                                        'DD-MM-YYYY'
                                    )
                                    ELSE CURRENT_DATE
                                END
                            ELSE TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'DD-MM-YYYY')
                        END
                    {% endif %}
                
            -- 3. Safely parses 'MM-DD-YYYY' or 'MM/DD/YYYY' as fallback for remaining 2-digit starts
            WHEN TRIM({{ column_name }}) ~ '^[0-9]{2}[-/][0-9]{2}[-/][0-9]{4}' 
                THEN 
                    {% if allow_future == True or allow_future == 'True' %}
                        TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'MM-DD-YYYY')
                    {% else %}
                        CASE 
                            WHEN TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'MM-DD-YYYY') > CURRENT_DATE
                            THEN TO_DATE(
                                SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 4 FOR 2) || '-' || 
                                SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 1 FOR 2) || '-' || 
                                SUBSTRING(TRIM(REPLACE({{ column_name }}, '/', '-')) FROM 7 FOR 4), 
                                'DD-MM-YYYY'
                            )
                            ELSE TO_DATE(TRIM(REPLACE({{ column_name }}, '/', '-')), 'MM-DD-YYYY')
                        END
                    {% endif %}
                
            -- 4. Matches 'YYYYMMDD' compact string format (e.g., 19900114)
            WHEN TRIM({{ column_name }}) ~ '^[0-9]{8}$' 
                THEN 
                    {% if allow_future == True or allow_future == 'True' %}
                        TO_DATE(TRIM({{ column_name }}), 'YYYYMMDD')
                    {% else %}
                        CASE 
                            WHEN TO_DATE(TRIM({{ column_name }}), 'YYYYMMDD') > CURRENT_DATE THEN CURRENT_DATE 
                            ELSE TO_DATE(TRIM({{ column_name }}), 'YYYYMMDD')
                        END
                    {% endif %}
                
            ELSE NULL
        END AS DATE
    )
{% endmacro %}
