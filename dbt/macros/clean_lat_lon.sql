{% macro fix_coordinates(lat_column, lon_column, return_coord) %}
    CASE 
        -- Checks if lat and lon are in their correct ranges. If so, returns the requested coordinate.
        WHEN ({{ lat_column }} BETWEEN -90 AND 90) AND ({{ lon_column }} BETWEEN -180 AND 180)
            THEN 
                {% if return_coord == 'lat' %} CAST({{ lat_column }} AS DOUBLE PRECISION)
                {% else %} CAST({{ lon_column }} AS DOUBLE PRECISION) {% endif %}

        -- If not, checks if they are swapped (lat in lon range and lon in lat range). If so, returns the requested coordinate flipped.
        WHEN ({{ lon_column }} BETWEEN -90 AND 90) AND ({{ lat_column }} BETWEEN -180 AND 180)
            THEN 
                {% if return_coord == 'lat' %} CAST({{ lon_column }} AS DOUBLE PRECISION)  
                {% else %} CAST({{ lat_column }} AS DOUBLE PRECISION) {% endif %}                 

        -- If neither condition is met, returns NULL for the coordinate, indicating unfixable data.
        ELSE NULL
    END
{% endmacro %}